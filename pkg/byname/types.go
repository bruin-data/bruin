package byname

import (
	"context"
	"slices"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// Types returns the types of the query's columns named in want, in the order Columns finds names: the query's own
// SQL first, and only for the ones still unknown, its sources (an upstream asset's SQL, else the database).
// "" means unknown; types never fail the check.
func (u Upstreams) Types(ctx context.Context, self *pipeline.Asset, query, dialect string, want []string) map[string]string {
	w := &walk{u: u, memo: map[*pipeline.Asset]result{}, onPath: map[*pipeline.Asset]bool{}, typed: map[typedKey][]sqlparser.Column{}, own: map[parseKey]ownTyped{}, tables: map[parseKey][]string{}}
	if self != nil {
		w.onPath[self] = true
	}
	// SQL alone first, upstream assets' SQL included; the database only if a wanted column is still unknown
	cols := w.typedColumns(ctx, query, dialect, u.Namespace, want, false)
	if !typed(cols, want, exactNamesFor(dialect)) {
		cols = w.typedColumns(ctx, query, dialect, u.Namespace, want, true)
	}
	out := make(map[string]string, len(want))
	for _, n := range want {
		out[n] = typeOf(cols, n, exactNamesFor(dialect))
	}
	return out
}

// typeOf is the type of the column named n, matched as the dialect matches names ("" when not found).
func typeOf(cols []sqlparser.Column, n string, exact bool) string {
	for _, c := range cols {
		if sameName(c.Name, n, exact) {
			return c.Type
		}
	}
	return ""
}

// typedColumns types the query from its own SQL; when a wanted column (any, for want == nil) is still unknown, it
// adds its sources' types and types it again. Without reads, a source with no SQL in the pipeline stays unknown.
func (w *walk) typedColumns(ctx context.Context, query, dialect, namespace string, want []string, reads bool) []sqlparser.Column {
	own, err := w.ownTypes(query, dialect)
	if err == nil && typed(own, want, exactNamesFor(dialect)) {
		return own
	}
	tables := w.queryTables(query, dialect)
	if reads && w.u.ReadSchema != nil {
		w.prefetch(ctx, tables, dialect, namespace)
	}
	var sources []sqlparser.TableColumns
	for _, table := range tables {
		if table == "" {
			continue
		}
		name, a := w.source(table, dialect, namespace)
		var cols []sqlparser.Column
		if a != nil && !w.onPath[a] && isSQL(a) {
			cols = w.assetTypes(ctx, a, reads)
		} else if reads && w.u.ReadSchema != nil {
			cols, _ = w.u.ReadSchema(ctx, name)
		}
		if len(cols) == 0 {
			continue
		}
		t := sqlparser.TableColumns{Name: table}
		for _, c := range cols {
			t.Columns = append(t.Columns, c.Name)
			t.Types = append(t.Types, c.Type)
		}
		sources = append(sources, t)
	}
	if len(sources) == 0 {
		return own // nothing to add: typing it again gives the same
	}
	withSources, err := sqlparser.ExpandColumns(query, dialect, sources)
	if err != nil {
		return own
	}
	return withSources
}

// assetTypes is typedColumns on an upstream asset's own query, once per asset. Columns a ddl or Data Vault asset
// declares, and the ones SCD2 adds, have no type here: declared types are never read.
func (w *walk) assetTypes(ctx context.Context, a *pipeline.Asset, reads bool) []sqlparser.Column {
	key := typedKey{a, reads}
	if cols, ok := w.typed[key]; ok {
		return cols
	}
	w.onPath[a] = true
	defer delete(w.onPath, a)
	var cols []sqlparser.Column
	dialect, _ := sqlparser.AssetTypeToDialect(a.Type)
	if s := a.Materialization.Strategy; s == pipeline.MaterializationStrategyDDL || s.IsDataVault() {
		names, _ := w.assetColumns(ctx, a)
		for _, n := range names {
			cols = append(cols, sqlparser.Column{Name: n})
		}
	} else if w.u.Render != nil {
		if query, err := w.u.Render(ctx, a); err == nil {
			cols = w.typedColumns(ctx, query, dialect, "", nil, reads)
			if a.Materialization.IsSCD2() {
				for _, n := range storedNames(scd2Columns(a), dialect) {
					cols = append(cols, sqlparser.Column{Name: n})
				}
			}
		}
	}
	w.typed[key] = cols
	return cols
}

type typedKey struct {
	asset *pipeline.Asset
	reads bool
}

// typed reports whether every column in want (every column, for want == nil) has a type.
func typed(cols []sqlparser.Column, want []string, exact bool) bool {
	if want == nil {
		for _, c := range cols {
			if c.Type == "" {
				return false
			}
		}
		return len(cols) > 0
	}
	for _, n := range want {
		if typeOf(cols, n, exact) == "" {
			return false
		}
	}
	return true
}

type parseKey struct{ query, dialect string }

type ownTyped struct {
	cols []sqlparser.Column
	err  error
}

// ownTypes is the query typed from its own SQL, parsed once per check: both passes of Types read the same queries.
func (w *walk) ownTypes(query, dialect string) ([]sqlparser.Column, error) {
	key := parseKey{query, dialect}
	if p, ok := w.own[key]; ok {
		return p.cols, p.err
	}
	cols, err := sqlparser.ExpandColumns(query, dialect, nil)
	cols = slices.Clip(cols) // a caller's append copies, so the stored list stays as parsed
	w.own[key] = ownTyped{cols, err}
	return cols, err
}

// queryTables is the tables the query reads, parsed once per check.
func (w *walk) queryTables(query, dialect string) []string {
	key := parseKey{query, dialect}
	if t, ok := w.tables[key]; ok {
		return t
	}
	t, _ := sqlparser.QueryTables(query, dialect)
	w.tables[key] = t
	return t
}
