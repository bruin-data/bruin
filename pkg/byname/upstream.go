package byname

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableSQL returns the SQL a platform's materializer creates an asset's table with on a full refresh.
type TableSQL func(a *pipeline.Asset, query string) (string, error)

var tableSQL = map[pipeline.AssetType]TableSQL{}

// RegisterTableSQL gives the platform's full-refresh SQL for its asset type, read for an SCD2 upstream's columns.
func RegisterTableSQL(t pipeline.AssetType, f TableSQL) { tableSQL[t] = f }

// NeedsTablesError says a `*` reads tables with no SQL in the pipeline (ingestr, Python, external, the asset's
// own table); their columns come from the database.
type NeedsTablesError struct {
	Tables []string
}

func (e *NeedsTablesError) Error() string {
	return "query column names unknown: a * reads tables with no SQL in the pipeline: " + strings.Join(e.Tables, ", ")
}

// Upstreams expands a `*` from SQL: the query's own CTEs and subqueries, and the pipeline SQL assets it reads,
// each from its own query (as zz_starcols, analysis step 3d).
type Upstreams struct {
	Pipeline *pipeline.Pipeline
	// Render returns the asset's query rendered the way bruin run renders it.
	Render func(ctx context.Context, a *pipeline.Asset) (string, error)
}

// Columns returns the names of the query the asset runs: its final SELECT's names, with a `*` expanded from SQL.
func (u Upstreams) Columns(ctx context.Context, self *pipeline.Asset, query, dialect string) ([]string, error) {
	w := &walk{u: u, memo: map[*pipeline.Asset]result{}, onPath: map[*pipeline.Asset]bool{}}
	if self != nil {
		w.onPath[self] = true
	}
	return w.columns(ctx, query, dialect)
}

type result struct {
	names []string
	err   error
}

// walk remembers each upstream asset's names for one asset's check and guards against loops.
type walk struct {
	u      Upstreams
	memo   map[*pipeline.Asset]result
	onPath map[*pipeline.Asset]bool
}

func (w *walk) columns(ctx context.Context, query, dialect string) ([]string, error) {
	names, err := QueryColumns(query, dialect)
	var nn *NoNamesError
	if err == nil || !errors.As(err, &nn) || !nn.Star {
		return names, err
	}

	var known []sqlparser.TableColumns
	var missing []string
	var upstreamErr error
	tables, _ := sqlparser.QueryTables(query, dialect)
	for _, table := range tables {
		if table == "" {
			continue // a table function such as range(3): nothing to read
		}
		a := w.asset(table)
		if a == nil || w.onPath[a] || !isSQL(a) {
			missing = append(missing, table)
			continue
		}
		cols, err := w.assetColumns(ctx, a)
		if err != nil {
			if upstreamErr == nil {
				upstreamErr = fmt.Errorf("upstream asset '%s': %w", a.Name, err)
			}
			continue
		}
		known = append(known, sqlparser.TableColumns{Name: table, Columns: cols})
	}

	names, err = sqlparser.ExpandColumnNames(query, dialect, known)
	if err == nil {
		err = unknownUnderList(nn.listed, known)
	}
	switch {
	case err == nil:
		if err := duplicateName(names); err != nil {
			return nil, err
		}
		return names, nil
	case upstreamErr != nil:
		return nil, upstreamErr
	case len(missing) > 0:
		return nil, &NeedsTablesError{Tables: missing}
	default:
		return nil, &NoNamesError{Reason: "a * that cannot be expanded", Err: err}
	}
}

// unknownUnderList fails when a column list sits over a `*` whose table's columns are unknown: qualify then
// names the result from the list alone, without the table's other columns.
func unknownUnderList(listed []string, known []sqlparser.TableColumns) error {
	for _, t := range listed {
		switch {
		case t == "":
			return errors.New("a column list over a * that reads a table function, whose columns are unknown")
		case !slices.ContainsFunc(known, func(k sqlparser.TableColumns) bool { return k.Name == t }):
			return fmt.Errorf("a column list over a * that reads '%s', whose columns are unknown", t)
		}
	}
	return nil
}

// assetColumns is 4a / 4b on an upstream asset's own query, once per asset.
func (w *walk) assetColumns(ctx context.Context, a *pipeline.Asset) ([]string, error) {
	if r, ok := w.memo[a]; ok {
		return r.names, r.err
	}
	w.onPath[a] = true
	defer delete(w.onPath, a)
	var r result
	if s := a.Materialization.Strategy; s == pipeline.MaterializationStrategyDDL || s.IsDataVault() {
		// ddl and Data Vault tables are created from the declared columns, in that order, not from the SELECT.
		for _, c := range a.Columns {
			r.names = append(r.names, c.Name)
		}
		if len(r.names) == 0 {
			r.err = fmt.Errorf("a %s asset without declared columns", s)
		}
	} else if w.u.Render == nil {
		r.err = errors.New("cannot render the asset")
	} else if query, err := w.u.Render(ctx, a); err != nil {
		r.err = fmt.Errorf("render: %w", err)
	} else {
		dialect, _ := sqlparser.AssetTypeToDialect(a.Type)
		if a.Materialization.IsSCD2() {
			r.names, r.err = w.tableColumns(ctx, a, query, dialect)
		} else {
			r.names, r.err = w.columns(ctx, query, dialect)
		}
	}
	w.memo[a] = r
	return r.names, r.err
}

// asset finds the pipeline asset a table name refers to, exactly or ignoring case (as lineage's resolveUpstreamAsset).
func (w *walk) asset(table string) *pipeline.Asset {
	if w.u.Pipeline == nil {
		return nil
	}
	if a := w.u.Pipeline.GetAssetByName(table); a != nil {
		return a
	}
	return w.u.Pipeline.GetAssetByNameCaseInsensitive(table)
}

func isSQL(a *pipeline.Asset) bool {
	_, err := sqlparser.AssetTypeToDialect(a.Type)
	return err == nil
}

// tableColumns reads an SCD2 asset's columns from the SELECT its platform creates the table with: where the
// history columns go, and whether the query's or the declared columns are kept, differs by platform.
func (w *walk) tableColumns(ctx context.Context, a *pipeline.Asset, query, dialect string) ([]string, error) {
	build, ok := tableSQL[a.Type]
	if !ok {
		return nil, fmt.Errorf("the columns of a %s table of type %s are unknown (list them instead of *)", a.Materialization.Strategy, a.Type)
	}
	// Without its hooks: only the SQL that creates the table, not a hook's own CREATE.
	noHooks := *a
	noHooks.Hooks = pipeline.Hooks{}
	sql, err := build(&noHooks, query)
	if err != nil {
		return nil, fmt.Errorf("table SQL: %w", err)
	}
	sel, err := createdSelect(sql, dialect)
	if err != nil {
		return nil, err
	}
	return w.columns(ctx, sel, dialect)
}

// createdSelect returns the SELECT of the one CREATE TABLE ... AS SELECT in the SQL.
func createdSelect(sql, dialect string) (string, error) {
	d, err := sqlengine.GetDialect(dialect)
	if err != nil {
		return "", err
	}
	stmts, err := d.Parse(sql, nil)
	if err != nil {
		return "", fmt.Errorf("parse table SQL: %w", err)
	}
	var sel *sqlengine.Expr
	for _, s := range stmts {
		if s == nil || !s.IsA(sqlengine.KCreate) || s.KindText() != "TABLE" || s.Expression() == nil || !s.Expression().IsA(sqlengine.KQuery) {
			continue
		}
		if sel != nil {
			return "", errors.New("table SQL has more than one CREATE TABLE ... AS SELECT")
		}
		sel = s.Expression()
	}
	if sel == nil {
		return "", errors.New("table SQL has no CREATE TABLE ... AS SELECT")
	}
	return d.Generate(sel, nil)
}
