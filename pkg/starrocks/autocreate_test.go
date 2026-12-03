package starrocks

import (
	"bytes"
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/autocreate"
	"github.com/bruin-data/bruin/pkg/executor"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/jmoiron/sqlx"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var _ autocreate.RelationChecker = (*Client)(nil)

const (
	catalogQuery   = "SELECT CATALOG()"
	defaultCatalog = "default_catalog"
)

func TestClient_RelationExists(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		table string
		query string
		count int64
		want  bool
	}{
		{
			name:  "database.table",
			table: "Analytics.Events",
			query: "SELECT COUNT(*) FROM information_schema.tables WHERE LOWER(table_name) = LOWER('Events') AND LOWER(table_schema) = LOWER('Analytics')",
			count: 1,
			want:  true,
		},
		{
			name:  "a one-part name resolves in the default database",
			table: "events",
			query: "SELECT COUNT(*) FROM information_schema.tables WHERE LOWER(table_name) = LOWER('events') AND LOWER(table_schema) = LOWER(DATABASE())",
			count: 1,
			want:  true,
		},
		{
			name:  "missing table or database",
			table: "analytics.daily-events",
			query: "SELECT COUNT(*) FROM information_schema.tables WHERE LOWER(table_name) = LOWER('daily-events') AND LOWER(table_schema) = LOWER('analytics')",
			want:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectQuery(catalogQuery).WillReturnRows(sqlmock.NewRows([]string{"catalog"}).AddRow(defaultCatalog))
			mock.ExpectQuery(tt.query).WithoutArgs().WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(tt.count))

			client := &Client{conn: sqlx.NewDb(db, "sqlmock")}
			got, err := client.RelationExists(context.Background(), tt.table)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestClient_RelationExistsErrors(t *testing.T) {
	t.Parallel()

	for _, table := range []string{"", "catalog.analytics.events", "analytics.", "analytics..events", "`analytics`.events", "analytics. events", `analytics.ev'ents`, `analytics.ev\ents`} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()

			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			client := &Client{conn: sqlx.NewDb(db, "sqlmock")}
			_, err = client.RelationExists(context.Background(), table)
			require.Error(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}

	t.Run("query error", func(t *testing.T) {
		t.Parallel()

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectQuery(catalogQuery).WillReturnRows(sqlmock.NewRows([]string{"catalog"}).AddRow(defaultCatalog))
		mock.ExpectQuery("information_schema.tables").WillReturnError(errors.New("access denied"))

		client := &Client{conn: sqlx.NewDb(db, "sqlmock")}
		_, err = client.RelationExists(context.Background(), "analytics.events")
		require.ErrorContains(t, err, "access denied")
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("sessions in another catalog are not checked", func(t *testing.T) {
		t.Parallel()

		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectQuery(catalogQuery).WillReturnRows(sqlmock.NewRows([]string{"catalog"}).AddRow("lakehouse"))

		client := &Client{conn: sqlx.NewDb(db, "sqlmock")}
		exists, err := client.RelationExists(context.Background(), "analytics.events")
		require.NoError(t, err)
		require.True(t, exists, "unchecked catalogs keep the incremental load")
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("catalog lookup error", func(t *testing.T) {
		t.Parallel()

		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectQuery(catalogQuery).WillReturnError(errors.New("unknown function"))

		client := &Client{conn: sqlx.NewDb(db, "sqlmock")}
		_, err = client.RelationExists(context.Background(), "analytics.events")
		require.ErrorContains(t, err, "unknown function")
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

var _ autocreate.PreHookChecker = (*BasicOperator)(nil)

type staticConnections map[string]any

func (c staticConnections) GetConnection(name string) any {
	return c[name]
}

func newTestOperator(conns staticConnections) *BasicOperator {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	extractor := &query.WholeFileExtractor{
		Fs:       afero.NewMemMapFs(),
		Renderer: jinja.NewRendererWithStartEndDates(&start, &start, &start, "p", "run", nil),
	}
	return NewBasicOperator(conns, extractor, false, nil, nil)
}

func TestBasicOperator_PreHookBlocker(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		hooks   []string
		blocked bool
	}{
		{name: "session variables", hooks: []string{"set insert_timeout = 28800", "SET enable_spill = true"}},
		{name: "several statements in one hook", hooks: []string{"set insert_timeout = 28800; set enable_spill = true;"}},
		{name: "scoped and @@ variables", hooks: []string{"SET SESSION query_timeout = 600", "SET GLOBAL enable_spill = true", "SET @@session.query_mem_limit = 0", "SET @@pipeline_dop=4"}},
		{name: "several assignments", hooks: []string{"SET query_timeout = 600, enable_spill = true"}},
		{name: "comments around a SET", hooks: []string{"-- longer loads\nset insert_timeout = 28800 /* 8h */"}},
		{name: "quoted semicolon in a value", hooks: []string{"SET @note = 'a;b'", `SET @note = "c;d"; set enable_spill = true`}},
		{name: "quoted catalog in a value", hooks: []string{"SET @note = ' catalog = example'"}},
		{name: "escaped quotes in a value", hooks: []string{`SET @note = 'it\'s; ok', @other = 'it''s; ok'`}},
		{name: "backquoted variable", hooks: []string{"SET `query_timeout` = 600"}},
		{name: "templated value", hooks: []string{"set insert_timeout = {{ 8 * 3600 }}"}},
		{name: "USE", hooks: []string{"set insert_timeout = 28800", "USE staging"}, blocked: true},
		{name: "USE catalog.database", hooks: []string{"use lakehouse.analytics"}, blocked: true},
		{name: "SET CATALOG", hooks: []string{"SET CATALOG lakehouse"}, blocked: true},
		{name: "catalog variable", hooks: []string{"SET catalog = 'lakehouse'"}, blocked: true},
		{name: "catalog among several assignments", hooks: []string{"SET query_timeout = 600, @@catalog = 'lakehouse'"}, blocked: true},
		{name: "backquoted catalog variable", hooks: []string{"SET `catalog` = 'lakehouse'"}, blocked: true},
		{name: "USE after a quoted value", hooks: []string{"SET @note = 'a;b'; USE staging"}, blocked: true},
		{name: "USE after a comment", hooks: []string{"set enable_spill = true -- ; still a comment\n; USE staging"}, blocked: true},
		{name: "USE after a SET in one hook", hooks: []string{"set enable_spill = true; use staging"}, blocked: true},
		{name: "templated USE", hooks: []string{"{{ 'USE staging' }}"}, blocked: true},
		{name: "other statements", hooks: []string{"DELETE FROM analytics.events WHERE dt = '{{ start_date }}'"}, blocked: true},
		{name: "SET ROLE", hooks: []string{"SET ROLE loader"}, blocked: true},
		{name: "hook that does not render", hooks: []string{"set insert_timeout = {{ "}, blocked: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{Name: "analytics.events", Type: pipeline.AssetTypeStarRocksQuery}
			for _, hook := range tt.hooks {
				asset.Hooks.Pre = append(asset.Hooks.Pre, pipeline.Hook{Query: hook})
			}

			reason := newTestOperator(nil).PreHookBlocker(context.Background(), &pipeline.Pipeline{Name: "p"}, asset)
			if tt.blocked {
				assert.NotEmpty(t, reason)
			} else {
				assert.Empty(t, reason)
			}
		})
	}
}

func TestAutocreateCreatesTruncateInsertTableWithSessionHooks(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery(regexp.QuoteMeta(catalogQuery)).WillReturnRows(sqlmock.NewRows([]string{"catalog"}).AddRow(defaultCatalog))
	mock.ExpectQuery("information_schema.tables").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
	mock.ExpectExec(regexp.QuoteMeta("CREATE DATABASE IF NOT EXISTS `analytics`")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("(?s)set insert_timeout = 28800.*CREATE TABLE `analytics`.`events`").WillReturnResult(sqlmock.NewResult(0, 0))

	conns := staticConnections{"sr": &Client{conn: sqlx.NewDb(db, "sqlmock")}}
	op := autocreate.Wrap(newTestOperator(conns), conns)

	asset := &pipeline.Asset{
		Name:       "analytics.events",
		Type:       pipeline.AssetTypeStarRocksQuery,
		Connection: "sr",
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyTruncateInsert,
		},
		Hooks:          pipeline.Hooks{Pre: []pipeline.Hook{{Query: "set insert_timeout = 28800"}}},
		ExecutableFile: pipeline.ExecutableFile{Content: "SELECT 1 AS id"},
	}

	var out bytes.Buffer
	ctx := context.WithValue(context.Background(), executor.KeyPrinter, &out)
	ti := &scheduler.AssetInstance{Pipeline: &pipeline.Pipeline{Name: "p"}, Asset: asset}
	require.NoError(t, op.Run(ctx, ti))

	assert.Contains(t, out.String(), "Table 'analytics.events' does not exist yet, creating it from the query.")
	require.NoError(t, mock.ExpectationsWereMet())
}
