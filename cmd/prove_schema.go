package cmd

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/logger"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
	"github.com/sourcegraph/conc/pool"
	"github.com/spf13/afero"
)

// schemaReader returns the function that reads a table's columns through the connections of an environment.
func schemaReader(ctx context.Context, environment, configFile string, log logger.Logger) (byname.TypedFetcher, error) {
	cm, _, err := loadQueryConfig(afero.NewOsFs(), environment, configFile)
	if err != nil {
		return nil, err
	}
	connections, errs := connectionManagerFromConfig(ctx, cm, log)
	if len(errs) > 0 {
		return nil, errors.Wrap(errs[0], "failed to set up the connections")
	}
	fetch := tableColumnsFetcher(config.ConnectionGetter(connections))
	return func(ctx context.Context, connection, table string) ([]sqlparser.Column, error) {
		if connections.GetConnection(connection) == nil {
			return nil, errors.Errorf("connection '%s' not found", connection)
		}
		ctx, cancel := context.WithTimeout(ctx, schemaReadTimeout)
		defer cancel()
		return fetch(ctx, connection, table)
	}, nil
}

const (
	// maxSchemaReads bounds how many tables are read at the same time.
	maxSchemaReads = 8
	// schemaReadTimeout bounds one read, including the database client's own retries.
	schemaReadTimeout = 30 * time.Second
)

type tableKey struct{ connection, table string }

type tableRead struct {
	columns []sqlparser.Column
	err     error
}

// tableSchemas finds the columns of the tables that the compared assets read: from the SQL of the asset that
// builds a table, or else from the database, if there is a way to read it.
type tableSchemas struct {
	p     *prover
	fetch byname.TypedFetcher
	read  map[tableKey]tableRead
	built map[*provedAsset]*sqlparser.TableColumns
	named map[string]bool // the tables that the compared assets read themselves
}

// builder returns the asset whose SQL tells every column of a table that reader names, or nil.
func (s *tableSchemas) builder(reader *provedAsset, table string) *provedAsset {
	found := s.p.tablesNamed(reader, []string{table})
	if len(found) != 1 || found[0] == reader {
		return nil
	}
	if slices.ContainsFunc(s.p.order, func(a *provedAsset) bool {
		return (a == found[0] && a.script) || slices.ContainsFunc(a.writes, func(name string) bool { return sqlparser.SameTable(table, name) })
	}) {
		return nil
	}
	// A strategy that keeps the table can leave columns in it that the query no longer returns, and without a
	// materialization the query writes no table.
	if a, _ := found[0].current(); !a.IsSQLAsset() || a.Materialization.Type == pipeline.MaterializationTypeNone || !replacesTable(a.Materialization) {
		return nil
	}
	return found[0]
}

// readAll reads the tables behind the given assets that the SQL does not describe, a few at a time.
func (s *tableSchemas) readAll(ctx context.Context, compared []*provedAsset) {
	if s.fetch == nil {
		return
	}
	for _, a := range compared {
		for _, table := range a.tables {
			s.named[table] = true
		}
	}
	var keys []tableKey
	readers := slices.Clone(compared)
	for i := 0; i < len(readers); i++ {
		a := readers[i]
		asset, pl := a.current()
		connection, err := pl.GetConnectionNameForAsset(asset)
		if err != nil {
			continue
		}
		for _, table := range a.tables {
			key := tableKey{connection, table}
			if built := s.builder(a, table); built != nil {
				if !slices.Contains(readers, built) {
					readers = append(readers, built) // the types of its columns come from the tables it reads
				}
			} else if !strings.Contains(table, "*") && !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}
	results := make([]tableRead, len(keys))
	workers := pool.New().WithMaxGoroutines(maxSchemaReads)
	for i, key := range keys {
		workers.Go(func() { results[i].columns, results[i].err = s.fetch(ctx, key.connection, key.table) })
	}
	workers.Wait()
	for i, key := range keys {
		s.read[key] = results[i]
	}
}

func (s *tableSchemas) columns(ctx context.Context, connection, table string) ([]sqlparser.Column, error) {
	key := tableKey{connection, table}
	if _, ok := s.read[key]; !ok {
		columns, err := s.fetch(ctx, connection, table)
		s.read[key] = tableRead{columns, err}
	}
	return s.read[key].columns, s.read[key].err
}

// known returns the tables that a reads and whose every column is known.
func (s *tableSchemas) known(ctx context.Context, a *provedAsset) (out []sqlparser.TableColumns) {
	asset, pl := a.current()
	connection, connectionErr := pl.GetConnectionNameForAsset(asset)
	for _, table := range a.tables {
		if built := s.builder(a, table); built != nil {
			if t := s.fromSQL(ctx, built); t != nil {
				listed := sqlparser.TableColumns{Name: table, Columns: t.Columns, Types: t.Types}
				if asset, _ := built.current(); declaresPositions(asset) { // the table has its own names and order
					listed.Columns, listed.Types = asset.ColumnNames(), nil
				}
				out = append(out, listed)
			}
			continue
		}
		if result := s.read[tableKey{connection, table}]; connectionErr == nil && result.err == nil && len(result.columns) > 0 {
			out = append(out, tableColumns(table, result.columns))
		}
	}
	return out
}

func tableColumns(name string, columns []sqlparser.Column) sqlparser.TableColumns {
	t := sqlparser.TableColumns{Name: name}
	for _, c := range columns {
		t.Columns = append(t.Columns, c.Name)
		t.Types = append(t.Types, c.Type)
	}
	return t
}

// fromSQL returns the columns of the table that a builds, or nil if its SQL does not tell them.
func (s *tableSchemas) fromSQL(ctx context.Context, a *provedAsset) *sqlparser.TableColumns {
	if t, done := s.built[a]; done {
		return t
	}
	s.built[a] = nil
	asset, pl := a.current()
	dialect, err := sqlparser.AssetTypeToDialect(asset.Type)
	if err != nil {
		return nil
	}
	up := byname.Upstreams{Pipeline: pl, Render: func(ctx context.Context, a *pipeline.Asset) (string, error) { return s.p.render(ctx, pl, a, false) }}
	if connection, err := pl.GetConnectionNameForAsset(asset); err == nil && s.fetch != nil {
		up.ReadSchema = func(ctx context.Context, table string) ([]sqlparser.Column, error) {
			return s.columns(ctx, connection, table)
		}
		up.ReadTable = func(ctx context.Context, table string) ([]string, error) {
			columns, err := s.columns(ctx, connection, table)
			return tableColumns(table, columns).Columns, err
		}
	}
	// A regular run and a full refresh may return other columns, and either may have written the table.
	var names []string
	var query string
	for i, fullRefresh := range proofRuns {
		sql, err := s.p.render(ctx, pl, asset, fullRefresh)
		if err != nil {
			return nil
		}
		columns, err := up.Columns(ctx, asset, sql, dialect)
		if err != nil || (i > 0 && !slices.Equal(names, columns)) {
			return nil
		}
		names, query = columns, sql
	}
	types := up.Types(ctx, asset, query, dialect, names)
	t := &sqlparser.TableColumns{Columns: names}
	for _, name := range names {
		t.Types = append(t.Types, types[name])
	}
	s.built[a] = t
	return t
}

// unread lists the tables that a compared asset reads and whose columns could not be read, with the reason.
func (s *tableSchemas) unread() (out []unreadTable) {
	for key, result := range s.read {
		switch {
		case !s.named[key.table]:
		case result.err != nil:
			out = append(out, unreadTable{key.table, result.err.Error()})
		case len(result.columns) == 0:
			out = append(out, unreadTable{key.table, "it does not exist"})
		}
	}
	slices.SortFunc(out, func(a, b unreadTable) int { return strings.Compare(a.Table, b.Table) })
	return slices.Compact(out)
}

type unreadTable struct {
	Table  string `json:"table"`
	Reason string `json:"reason"`
}
