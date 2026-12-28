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

// NeedsTablesError says a `*` reads tables with no SQL in the pipeline (ingestr, Python, external, the asset's
// own table) and there is no ReadTable to read them from the database.
type NeedsTablesError struct {
	Tables []string
}

func (e *NeedsTablesError) Error() string {
	return "query column names unknown: a * reads tables with no SQL in the pipeline: " + strings.Join(e.Tables, ", ")
}

// StarError says the columns behind a `*` couldn't be found; Detail says which table or why.
type StarError struct {
	Detail string
	Err    error
}

func (e *StarError) Error() string {
	return "Bruin can't find the columns behind the SELECT * yet (" + e.Detail + ")"
}

func (e *StarError) Unwrap() error { return e.Err }

// NotBuiltError is a table read by a `*` that doesn't exist yet and that another pipeline asset builds.
type NotBuiltError struct {
	Table string
}

func (e *NotBuiltError) Error() string {
	return fmt.Sprintf("table %q was not found; the pipeline builds it before this asset runs", e.Table)
}

// shortReason is an upstream's own failure without the "query column names unknown" prefix.
func shortReason(err error) string {
	var se *StarError
	var nn *NoNamesError
	switch {
	case errors.As(err, &se):
		return se.Detail
	case errors.As(err, &nn) && nn.Err != nil:
		return nn.Reason + ": " + nn.Err.Error()
	case errors.As(err, &nn):
		return nn.Reason
	}
	return err.Error()
}

// Upstreams expands a `*` from SQL: the query's own CTEs and subqueries, and the pipeline SQL assets it reads,
// each from its own query (as zz_starcols, analysis step 3d).
type Upstreams struct {
	Pipeline *pipeline.Pipeline
	// Render returns the asset's query rendered the way bruin run renders it.
	Render func(ctx context.Context, a *pipeline.Asset) (string, error)
	// ReadTable returns a table's columns from the database in table order (4c); empty means it does not exist.
	ReadTable func(ctx context.Context, table string) ([]string, error)
	// ReadSchema is ReadTable with the columns' types, for Types.
	ReadSchema func(ctx context.Context, table string) ([]sqlparser.Column, error)
	// Prefetch starts reading tables without waiting, so a query's reads run together; ReadTable and ReadSchema
	// then join them. Nil: each table is read when the loop gets to it.
	Prefetch func(ctx context.Context, tables []string)
	// Namespace is the asset's USE before its query: its one-part table names are read in it.
	Namespace string
}

// Columns returns the names of the query the asset runs: its final SELECT's names, with a `*` expanded from SQL,
// and from the database for the tables it reads that have no SQL in the pipeline.
func (u Upstreams) Columns(ctx context.Context, self *pipeline.Asset, query, dialect string) ([]string, error) {
	w := &walk{u: u, memo: map[*pipeline.Asset]result{}, onPath: map[*pipeline.Asset]bool{}}
	if self != nil {
		w.onPath[self] = true
	}
	return w.columns(ctx, query, dialect, u.Namespace)
}

type result struct {
	names []string
	err   error
}

// walk remembers each upstream asset's names (and, for Types, typed columns) for one asset's check and guards
// against loops.
type walk struct {
	u      Upstreams
	memo   map[*pipeline.Asset]result
	onPath map[*pipeline.Asset]bool
	typed  map[typedKey][]sqlparser.Column
	own    map[parseKey]ownTyped
	tables map[parseKey][]string
}

func (w *walk) columns(ctx context.Context, query, dialect, namespace string) ([]string, error) {
	names, err := QueryColumns(query, dialect)
	var nn *NoNamesError
	if err == nil || !errors.As(err, &nn) || !nn.Star {
		return names, err
	}

	var known []sqlparser.TableColumns
	var missing []string
	var upstreamErr, readErr error
	tables, _ := sqlparser.QueryTables(query, dialect)
	if w.u.ReadTable != nil {
		w.prefetch(ctx, tables, dialect, namespace)
	}
	for _, table := range tables {
		if table == "" {
			continue // a table function such as range(3): nothing to read
		}
		name, a := w.source(table, dialect, namespace)
		if a == nil || w.onPath[a] || !isSQL(a) {
			if w.u.ReadTable == nil {
				missing = append(missing, table)
				continue
			}
			cols, err := w.u.ReadTable(ctx, name)
			switch {
			case err != nil:
				readErr = keepReal(readErr, &StarError{Detail: fmt.Sprintf("reading table %q failed: %v", table, err), Err: err})
			case len(cols) == 0 && builds(a) && !w.onPath[a]:
				readErr = keepReal(readErr, &StarError{Detail: fmt.Sprintf("table %q was not found", table), Err: &NotBuiltError{Table: table}})
			case len(cols) == 0:
				readErr = keepReal(readErr, &StarError{Detail: fmt.Sprintf("table %q was not found", table)})
			default:
				known = append(known, sqlparser.TableColumns{Name: table, Columns: cols})
			}
			continue
		}
		cols, err := w.assetColumns(ctx, a)
		if err != nil {
			upstreamErr = keepReal(upstreamErr, &StarError{Detail: fmt.Sprintf("it needs the columns of %q, which can't be read from its SQL: %s", a.Name, shortReason(err)), Err: err})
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
		if err := duplicateName(names, exactNamesFor(dialect)); err != nil {
			return nil, err
		}
		return names, nil
	case upstreamErr != nil || readErr != nil:
		return nil, keepReal(upstreamErr, readErr)
	case len(missing) > 0:
		return nil, &NeedsTablesError{Tables: missing}
	default:
		return nil, &StarError{Detail: err.Error(), Err: err}
	}
}

// keepReal keeps the first error, unless it is only a table not built yet (which validate skips) and next is real.
func keepReal(first, next error) error {
	var nb *NotBuiltError
	if first == nil || (next != nil && errors.As(first, &nb) && !errors.As(next, &nb)) {
		return next
	}
	return first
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
	dialect, _ := sqlparser.AssetTypeToDialect(a.Type)
	if s := a.Materialization.Strategy; s == pipeline.MaterializationStrategyDDL || s.IsDataVault() {
		// ddl and Data Vault tables are created from the declared columns, in that order, not from the SELECT.
		for _, c := range a.Columns {
			r.names = append(r.names, c.Name)
		}
		if a.Type != pipeline.AssetTypePostgresQuery {
			// Postgres creates them quoted, so they keep their case
			r.names = storedNames(r.names, dialect)
		}
		if len(r.names) == 0 {
			r.err = fmt.Errorf("a %s asset without declared columns", s)
		}
	} else if w.u.Render == nil {
		r.err = errors.New("cannot render the asset")
	} else if query, err := w.u.Render(ctx, a); err != nil {
		r.err = fmt.Errorf("render: %w", err)
	} else {
		r.names, r.err = w.columns(ctx, query, dialect, "")
		if r.err == nil && a.Materialization.IsSCD2() {
			r.names = append(r.names, storedNames(scd2Columns(a), dialect)...)
		}
	}
	w.memo[a] = r
	return r.names, r.err
}

// source is the table name the database knows a query's table by (a one-part name in the USE namespace), and
// the pipeline asset that builds it, if any.
// prefetch starts the database reads of the query's tables that have no SQL in the pipeline, the ones the loop
// over them reads, so they run together instead of one after another.
func (w *walk) prefetch(ctx context.Context, tables []string, dialect, namespace string) {
	if w.u.Prefetch == nil {
		return
	}
	var reads []string
	for _, table := range tables {
		if table == "" {
			continue
		}
		name, a := w.source(table, dialect, namespace)
		if (a == nil || w.onPath[a] || !isSQL(a)) && !slices.Contains(reads, name) {
			reads = append(reads, name)
		}
	}
	if len(reads) > 1 {
		w.u.Prefetch(ctx, reads)
	}
}

func (w *walk) source(table, dialect, namespace string) (string, *pipeline.Asset) {
	name := storedTable(table, dialect)
	if namespace != "" && !strings.Contains(table, ".") {
		name = storedTable(namespace+"."+table, dialect)
	}
	return name, w.asset(name, dialect)
}

// asset finds the pipeline asset a table name refers to, exactly or ignoring case (as lineage's resolveUpstreamAsset).
func (w *walk) asset(table, dialect string) *pipeline.Asset {
	if w.u.Pipeline == nil {
		return nil
	}
	if a := w.u.Pipeline.GetAssetByName(table); a != nil {
		return a
	}
	// on a case-sensitive dialect (ClickHouse), or with Postgres' stored names, raw.Cities and raw.cities are different tables
	if d, err := sqlengine.GetDialect(dialect); err != nil || nameCase(d) == sqlengine.NormCaseSensitive || nameCase(d) == sqlengine.NormLowercase {
		return nil
	}
	return w.u.Pipeline.GetAssetByNameCaseInsensitive(table)
}

// builds reports whether a pipeline asset creates the table (a Python or ingestr one); a source asset only describes it.
func builds(a *pipeline.Asset) bool {
	return a != nil && !strings.HasSuffix(string(a.Type), ".source")
}

func isSQL(a *pipeline.Asset) bool {
	_, err := sqlparser.AssetTypeToDialect(a.Type)
	return err == nil
}

// scd2Columns are the history columns SCD2 adds to its table. A by-name insert selects them by name, so
// their place doesn't matter; BigQuery and Snowflake create _valid_from first.
func scd2Columns(a *pipeline.Asset) []string {
	if a.Type == pipeline.AssetTypeOracleQuery {
		return []string{"bruin_valid_from", "bruin_valid_until", "bruin_is_current"}
	}
	return []string{"_valid_from", "_valid_until", "_is_current"}
}

// storedTable is a table the query names, written as Postgres asset names are (quoted as written): each part
// as stored, so Raw.Events is raw.events and raw."Events" is raw.Events. Other dialects keep the query's text.
func storedTable(table, dialect string) string {
	d, err := sqlengine.GetDialect(dialect)
	if err != nil || nameCase(d) != sqlengine.NormLowercase {
		return table
	}
	t, err := d.ParseOneInto(sqlengine.KTable, table, nil)
	if err != nil || t == nil {
		return table
	}
	var parts []string
	for _, key := range []string{"catalog", "db", "this"} {
		id := t.ArgE(key)
		switch {
		case id == nil:
			continue
		case !id.IsA(sqlengine.KIdentifier):
			return table
		case id.ArgB("quoted") && strings.Contains(id.Name(), "."):
			return table // a dot inside a part can't be joined back unambiguously
		case id.ArgB("quoted"):
			parts = append(parts, id.Name())
		default:
			parts = append(parts, d.NormalizeIdentifier(id.Copy()).Name())
		}
	}
	return strings.Join(parts, ".")
}
