package byname

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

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
	for _, table := range readTables(query, dialect) {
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

// assetColumns is 4a / 4b on an upstream asset's own query, once per asset.
func (w *walk) assetColumns(ctx context.Context, a *pipeline.Asset) ([]string, error) {
	if r, ok := w.memo[a]; ok {
		return r.names, r.err
	}
	w.onPath[a] = true
	defer delete(w.onPath, a)
	var r result
	if a.Materialization.Strategy == pipeline.MaterializationStrategyDDL {
		// A ddl asset has no SELECT: its table is created from the declared columns, in that order.
		for _, c := range a.Columns {
			r.names = append(r.names, c.Name)
		}
		if len(r.names) == 0 {
			r.err = errors.New("a ddl asset without declared columns")
		}
	} else if w.u.Render == nil {
		r.err = errors.New("cannot render the asset")
	} else if query, err := w.u.Render(ctx, a); err != nil {
		r.err = fmt.Errorf("render: %w", err)
	} else {
		dialect, _ := sqlparser.AssetTypeToDialect(a.Type)
		r.names, r.err = w.columns(ctx, query, dialect)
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

// readTables returns the tables the query reads, without its CTEs, in the order they appear.
func readTables(query, dialect string) []string {
	d, err := sqlengine.GetDialect(dialect)
	if err != nil {
		return nil
	}
	parsed, err := d.ParseOne(query, nil)
	if err != nil {
		return nil
	}
	ctes := map[string]bool{}
	for cte := range parsed.FindAll(sqlengine.KCTE) {
		if a := cte.Alias(); a != "" {
			ctes[strings.ToLower(a)] = true
		}
	}
	seen := map[string]bool{}
	var out []string
	for t := range parsed.FindAll(sqlengine.KTable) {
		var parts []string
		for _, p := range t.Parts() {
			if n := p.Name(); n != "" {
				parts = append(parts, n)
			}
		}
		if len(parts) == 0 {
			continue
		}
		name := strings.Join(parts, ".")
		key := strings.ToLower(name)
		if (len(parts) == 1 && ctes[key]) || seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, name)
	}
	return out
}
