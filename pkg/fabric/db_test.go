package fabric

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/diff"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/jmoiron/sqlx"
	mssqldriver "github.com/microsoft/go-mssqldb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const expectedCurrentDatabaseColumnsQuery = `
SELECT
    COLUMN_NAME,
    DATA_TYPE,
    IS_NULLABLE,
    CHARACTER_MAXIMUM_LENGTH,
    NUMERIC_PRECISION,
    NUMERIC_SCALE
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = @p1 AND TABLE_NAME = @p2
ORDER BY ORDINAL_POSITION;
`

const expectedWarehouseColumnsQuery = `
SELECT
    COLUMN_NAME,
    DATA_TYPE,
    IS_NULLABLE,
    CHARACTER_MAXIMUM_LENGTH,
    NUMERIC_PRECISION,
    NUMERIC_SCALE
FROM [warehouse].INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = @p1 AND TABLE_NAME = @p2
ORDER BY ORDINAL_POSITION;
`

const expectedArchiveColumnsQuery = `
SELECT
    COLUMN_NAME,
    DATA_TYPE,
    IS_NULLABLE,
    CHARACTER_MAXIMUM_LENGTH,
    NUMERIC_PRECISION,
    NUMERIC_SCALE
FROM [archive].INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = @p1 AND TABLE_NAME = @p2
ORDER BY ORDINAL_POSITION;
`

const expectedWarehouseDiffColumnsQuery = `
SELECT
    COLUMN_NAME,
    DATA_TYPE,
    IS_NULLABLE,
    COLUMN_DEFAULT,
    CHARACTER_MAXIMUM_LENGTH,
    NUMERIC_PRECISION,
    NUMERIC_SCALE
FROM [warehouse].INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = @p1 AND TABLE_NAME = @p2
ORDER BY ORDINAL_POSITION;
`

const expectedNumericalStatsQuery = `
SELECT
    COUNT_BIG(*) as count,
    COUNT_BIG(*) - COUNT_BIG([id]) as null_count,
    MIN(CAST([id] AS FLOAT)) as min_val,
    MAX(CAST([id] AS FLOAT)) as max_val,
    AVG(CAST([id] AS FLOAT)) as avg_val,
    SUM(CAST([id] AS FLOAT)) as sum_val,
    STDEV(CAST([id] AS FLOAT)) as stddev_val
FROM [warehouse].[dbo].[orders]`

const expectedStringStatsQuery = `
SELECT
    COUNT_BIG(*) as count,
    COUNT_BIG(*) - COUNT_BIG([name]) as null_count,
    COUNT_BIG(DISTINCT CONVERT(NVARCHAR(4000), [name])) as distinct_count,
    COUNT_BIG(CASE WHEN CONVERT(NVARCHAR(4000), [name]) = N'' THEN 1 END) as empty_count,
    MIN(LEN(CONVERT(NVARCHAR(4000), [name]))) as min_length,
    MAX(LEN(CONVERT(NVARCHAR(4000), [name]))) as max_length,
    AVG(CAST(LEN(CONVERT(NVARCHAR(4000), [name])) AS FLOAT)) as avg_length
FROM [warehouse].[dbo].[orders]`

const expectedBooleanStatsQuery = `
SELECT
    COUNT_BIG(*) as count,
    COUNT_BIG(*) - COUNT_BIG([is_active]) as null_count,
    COUNT_BIG(CASE WHEN [is_active] = 1 THEN 1 END) as true_count,
    COUNT_BIG(CASE WHEN [is_active] = 0 THEN 1 END) as false_count
FROM [warehouse].[dbo].[orders]`

const expectedDateTimeStatsQuery = `
SELECT
    COUNT_BIG(*) as count,
    COUNT_BIG(*) - COUNT_BIG([created_at]) as null_count,
    COUNT_BIG(DISTINCT [created_at]) as unique_count,
    CONVERT(VARCHAR(33), MIN([created_at]), 126) as earliest_date,
    CONVERT(VARCHAR(33), MAX([created_at]), 126) as latest_date
FROM [warehouse].[dbo].[orders]`

func TestDB_GetColumns(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		databaseName   string
		tableName      string
		mockConnection func(mock sqlmock.Sqlmock)
		want           []*ansisql.DBColumn
		wantErr        string
	}{
		{
			name:         "fetches columns for schema table",
			databaseName: "warehouse",
			tableName:    "sales.orders",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(expectedWarehouseColumnsQuery).
					WithArgs("sales", "orders").
					WillReturnRows(sqlmock.NewRows([]string{
						"COLUMN_NAME",
						"DATA_TYPE",
						"IS_NULLABLE",
						"CHARACTER_MAXIMUM_LENGTH",
						"NUMERIC_PRECISION",
						"NUMERIC_SCALE",
					}).
						AddRow("id", "int", "NO", nil, int64(10), int64(0)).
						AddRow("name", "nvarchar", "YES", int64(255), nil, nil).
						AddRow("amount", "decimal", "YES", nil, int64(18), int64(2)).
						AddRow("payload", "varbinary", "YES", int64(-1), nil, nil))
			},
			want: []*ansisql.DBColumn{
				{Name: "id", Type: "int", Nullable: false, PrimaryKey: false, Unique: false},
				{Name: "name", Type: "nvarchar(255)", Nullable: true, PrimaryKey: false, Unique: false},
				{Name: "amount", Type: "decimal(18,2)", Nullable: true, PrimaryKey: false, Unique: false},
				{Name: "payload", Type: "varbinary(max)", Nullable: true, PrimaryKey: false, Unique: false},
			},
		},
		{
			name:         "bare table defaults to dbo schema",
			databaseName: "warehouse",
			tableName:    "orders",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(expectedWarehouseColumnsQuery).
					WithArgs("dbo", "orders").
					WillReturnRows(sqlmock.NewRows([]string{
						"COLUMN_NAME",
						"DATA_TYPE",
						"IS_NULLABLE",
						"CHARACTER_MAXIMUM_LENGTH",
						"NUMERIC_PRECISION",
						"NUMERIC_SCALE",
					}).AddRow("id", "bigint", "NO", nil, int64(19), int64(0)))
			},
			want: []*ansisql.DBColumn{
				{Name: "id", Type: "bigint", Nullable: false, PrimaryKey: false, Unique: false},
			},
		},
		{
			name:         "three-part table name scopes lookup to table database",
			databaseName: "warehouse",
			tableName:    "archive.sales.orders",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(expectedArchiveColumnsQuery).
					WithArgs("sales", "orders").
					WillReturnRows(sqlmock.NewRows([]string{
						"COLUMN_NAME",
						"DATA_TYPE",
						"IS_NULLABLE",
						"CHARACTER_MAXIMUM_LENGTH",
						"NUMERIC_PRECISION",
						"NUMERIC_SCALE",
					}).AddRow("id", "bigint", "NO", nil, int64(19), int64(0)))
			},
			want: []*ansisql.DBColumn{
				{Name: "id", Type: "bigint", Nullable: false, PrimaryKey: false, Unique: false},
			},
		},
		{
			name:         "query error",
			databaseName: "warehouse",
			tableName:    "sales.orders",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(expectedWarehouseColumnsQuery).
					WithArgs("sales", "orders").
					WillReturnError(errors.New("metadata failed"))
			},
			wantErr: "failed to query columns for table 'warehouse.sales.orders'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()

			if tt.mockConnection != nil {
				tt.mockConnection(mock)
			}

			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock")}
			got, err := db.GetColumns(t.Context(), tt.databaseName, tt.tableName)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}

			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_BuildTableExistsQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tableName string
		want      string
		wantError string
	}{
		{
			name:      "schema and table",
			tableName: "sales.orders",
			want:      "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'sales' AND TABLE_NAME = 'orders'",
		},
		{
			name:      "database schema and table",
			tableName: "upstream.dev_sales.orders",
			want:      "SELECT COUNT(*) FROM [upstream].INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'dev_sales' AND TABLE_NAME = 'orders'",
		},
		{
			name:      "schema and table with single quotes",
			tableName: "upstream.dev_o'brien.order's",
			want:      "SELECT COUNT(*) FROM [upstream].INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'dev_o''brien' AND TABLE_NAME = 'order''s'",
		},
		{
			name:      "invalid table name",
			tableName: "database.schema.table.extra",
			wantError: "must be in format",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db := &DB{}
			got, err := db.BuildTableExistsQuery(tt.tableName)
			if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDB_SelectInvalidObjectNameHint(t *testing.T) {
	t.Parallel()

	const hint = "The table or view may not exist, or it exists but the connection's login has no permission to read it, so check the name or that login's access to the lakehouse or warehouse"
	tests := []struct {
		name     string
		err      error
		wantHint bool
	}{
		{name: "invalid object name", err: mssqldriver.Error{Number: 208, Message: "Invalid object name 'lh_bronze.raw'."}, wantHint: true},
		{name: "invalid column name", err: mssqldriver.Error{Number: 207, Message: "Invalid column name 'x'."}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockDB, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer mockDB.Close()
			mock.ExpectQuery("SELECT").WillReturnError(tt.err)

			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock")}
			_, err = db.Select(t.Context(), &query.Query{Query: "SELECT * FROM lh_bronze.raw"})
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.err.Error())
			assert.Equal(t, tt.wantHint, strings.Contains(err.Error(), hint))
		})
	}
}

func TestDB_GetColumnsForTable(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	mock.ExpectQuery(expectedCurrentDatabaseColumnsQuery).
		WithArgs("finance", "payments").
		WillReturnRows(sqlmock.NewRows([]string{
			"COLUMN_NAME",
			"DATA_TYPE",
			"IS_NULLABLE",
			"CHARACTER_MAXIMUM_LENGTH",
			"NUMERIC_PRECISION",
			"NUMERIC_SCALE",
		}).AddRow("payment_id", "uniqueidentifier", "NO", nil, nil, nil))

	db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock")}
	got, err := db.GetColumnsForTable(t.Context(), "finance", "payments")
	require.NoError(t, err)
	assert.Equal(t, []*ansisql.DBColumn{
		{Name: "payment_id", Type: "uniqueidentifier", Nullable: false, PrimaryKey: false, Unique: false},
	}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_GetTableSummarySchemaOnly(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	mock.ExpectQuery(expectedWarehouseDiffColumnsQuery).
		WithArgs("dbo", "DimDateFirstLead").
		WillReturnRows(sqlmock.NewRows([]string{
			"COLUMN_NAME",
			"DATA_TYPE",
			"IS_NULLABLE",
			"COLUMN_DEFAULT",
			"CHARACTER_MAXIMUM_LENGTH",
			"NUMERIC_PRECISION",
			"NUMERIC_SCALE",
		}).
			AddRow("id", "bigint", "NO", nil, nil, int64(19), int64(0)).
			AddRow("name", "nvarchar", "YES", nil, int64(255), nil, nil).
			AddRow("is_active", "bit", "NO", nil, nil, nil, nil).
			AddRow("created_at", "datetime2", "YES", nil, nil, nil, nil).
			AddRow("payload", "varbinary", "YES", nil, int64(-1), nil, nil))

	db := &DB{
		conn:       sqlx.NewDb(mockDB, "sqlmock"),
		config:     &Config{Database: "warehouse"},
		typeMapper: diff.NewSQLServerTypeMapper(),
	}

	got, err := db.GetTableSummary(t.Context(), "dbo.DimDateFirstLead", true)
	require.NoError(t, err)
	assert.Equal(t, int64(0), got.RowCount)
	require.NotNil(t, got.Table)
	assert.Equal(t, "dbo.DimDateFirstLead", got.Table.Name)
	assert.Equal(t, []*diff.Column{
		{Name: "id", Type: "bigint", NormalizedType: diff.CommonTypeNumeric, Nullable: false, PrimaryKey: false, Unique: false},
		{Name: "name", Type: "nvarchar(255)", NormalizedType: diff.CommonTypeString, Nullable: true, PrimaryKey: false, Unique: false},
		{Name: "is_active", Type: "bit", NormalizedType: diff.CommonTypeBoolean, Nullable: false, PrimaryKey: false, Unique: false},
		{Name: "created_at", Type: "datetime2", NormalizedType: diff.CommonTypeDateTime, Nullable: true, PrimaryKey: false, Unique: false},
		{Name: "payload", Type: "varbinary(max)", NormalizedType: diff.CommonTypeBinary, Nullable: true, PrimaryKey: false, Unique: false},
	}, got.Table.Columns)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_GetTableSummaryFullNumericalStats(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	mock.ExpectQuery("SELECT COUNT_BIG(*) as row_count FROM [warehouse].[dbo].[orders]").
		WillReturnRows(sqlmock.NewRows([]string{"row_count"}).AddRow(int64(3)))
	mock.ExpectQuery(expectedWarehouseDiffColumnsQuery).
		WithArgs("dbo", "orders").
		WillReturnRows(sqlmock.NewRows([]string{
			"COLUMN_NAME",
			"DATA_TYPE",
			"IS_NULLABLE",
			"COLUMN_DEFAULT",
			"CHARACTER_MAXIMUM_LENGTH",
			"NUMERIC_PRECISION",
			"NUMERIC_SCALE",
		}).AddRow("id", "int", "NO", nil, nil, int64(10), int64(0)))
	mock.ExpectQuery(expectedNumericalStatsQuery).
		WillReturnRows(sqlmock.NewRows([]string{
			"count",
			"null_count",
			"min_val",
			"max_val",
			"avg_val",
			"sum_val",
			"stddev_val",
		}).AddRow(int64(3), int64(0), float64(1), float64(3), float64(2), float64(6), float64(1)))

	db := &DB{
		conn:       sqlx.NewDb(mockDB, "sqlmock"),
		config:     &Config{Database: "warehouse"},
		typeMapper: diff.NewSQLServerTypeMapper(),
	}

	got, err := db.GetTableSummary(t.Context(), "orders", false)
	require.NoError(t, err)
	assert.Equal(t, int64(3), got.RowCount)
	require.Len(t, got.Table.Columns, 1)
	stats, ok := got.Table.Columns[0].Stats.(*diff.NumericalStatistics)
	require.True(t, ok)
	assert.Equal(t, int64(3), stats.Count)
	assert.Equal(t, int64(0), stats.NullCount)
	require.NotNil(t, stats.Min)
	require.NotNil(t, stats.Max)
	require.NotNil(t, stats.Avg)
	require.NotNil(t, stats.Sum)
	require.NotNil(t, stats.StdDev)
	assert.InDelta(t, float64(1), *stats.Min, 0)
	assert.InDelta(t, float64(3), *stats.Max, 0)
	assert.InDelta(t, float64(2), *stats.Avg, 0)
	assert.InDelta(t, float64(6), *stats.Sum, 0)
	assert.InDelta(t, float64(1), *stats.StdDev, 0)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_FetchStringStats(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	mock.ExpectQuery(expectedStringStatsQuery).
		WillReturnRows(sqlmock.NewRows([]string{
			"count",
			"null_count",
			"distinct_count",
			"empty_count",
			"min_length",
			"max_length",
			"avg_length",
		}).AddRow(int64(5), int64(1), int64(3), int64(1), int64(0), int64(12), float64(4.5)))

	db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock")}
	got, err := db.fetchStringStats(t.Context(), "[warehouse].[dbo].[orders]", "[name]")
	require.NoError(t, err)
	assert.Equal(t, int64(5), got.Count)
	assert.Equal(t, int64(1), got.NullCount)
	assert.Equal(t, int64(3), got.DistinctCount)
	assert.Equal(t, int64(1), got.EmptyCount)
	assert.Equal(t, 0, got.MinLength)
	assert.Equal(t, 12, got.MaxLength)
	assert.InDelta(t, float64(4.5), got.AvgLength, 0)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_FetchBooleanStats(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	mock.ExpectQuery(expectedBooleanStatsQuery).
		WillReturnRows(sqlmock.NewRows([]string{
			"count",
			"null_count",
			"true_count",
			"false_count",
		}).AddRow(int64(5), int64(1), int64(3), int64(1)))

	db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock")}
	got, err := db.fetchBooleanStats(t.Context(), "[warehouse].[dbo].[orders]", "[is_active]")
	require.NoError(t, err)
	assert.Equal(t, int64(5), got.Count)
	assert.Equal(t, int64(1), got.NullCount)
	assert.Equal(t, int64(3), got.TrueCount)
	assert.Equal(t, int64(1), got.FalseCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_FetchDateTimeStats(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	mock.ExpectQuery(expectedDateTimeStatsQuery).
		WillReturnRows(sqlmock.NewRows([]string{
			"count",
			"null_count",
			"unique_count",
			"earliest_date",
			"latest_date",
		}).AddRow(int64(5), int64(1), int64(4), "2024-01-01T10:30:00.1234567", "2024-01-02T11:30:00.1234567"))

	db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock")}
	got, err := db.fetchDateTimeStats(t.Context(), "[warehouse].[dbo].[orders]", "[created_at]")
	require.NoError(t, err)
	assert.Equal(t, int64(5), got.Count)
	assert.Equal(t, int64(1), got.NullCount)
	assert.Equal(t, int64(4), got.UniqueCount)
	require.NotNil(t, got.EarliestDate)
	require.NotNil(t, got.LatestDate)
	assert.Equal(t, time.Date(2024, 1, 1, 10, 30, 0, 123456700, time.UTC), *got.EarliestDate)
	assert.Equal(t, time.Date(2024, 1, 2, 11, 30, 0, 123456700, time.UTC), *got.LatestDate)
	require.NoError(t, mock.ExpectationsWereMet())
}

const expectedTablesWithSchemasQuery = `
SELECT TABLE_SCHEMA, TABLE_NAME
FROM INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA NOT IN ('sys', 'INFORMATION_SCHEMA')
ORDER BY TABLE_SCHEMA, TABLE_NAME
`

func TestDB_GetDatabases(t *testing.T) {
	t.Parallel()

	db := &DB{config: &Config{Database: "warehouse"}}
	got, err := db.GetDatabases(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{"warehouse"}, got)

	dbNoName := &DB{config: &Config{}}
	_, err = dbNoName.GetDatabases(t.Context())
	require.Error(t, err)
}

func TestDB_GetTablesWithSchemas(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	mock.ExpectQuery(expectedTablesWithSchemasQuery).
		WillReturnRows(sqlmock.NewRows([]string{"TABLE_SCHEMA", "TABLE_NAME"}).
			AddRow("dbo", "customers").
			AddRow("dbo", "orders").
			AddRow("sales", "regions"))

	db := &DB{
		conn:   sqlx.NewDb(mockDB, "sqlmock"),
		config: &Config{Database: "warehouse"},
	}

	got, err := db.GetTablesWithSchemas(t.Context(), "warehouse")
	require.NoError(t, err)
	assert.Equal(t, map[string][]string{
		"dbo":   {"customers", "orders"},
		"sales": {"regions"},
	}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_GetTablesWithSchemas_MismatchedDatabase(t *testing.T) {
	t.Parallel()

	db := &DB{config: &Config{Database: "warehouse"}}
	_, err := db.GetTablesWithSchemas(t.Context(), "other")
	require.Error(t, err)
}

func TestDB_Limit(t *testing.T) {
	t.Parallel()

	db := &DB{}
	// The query is preserved verbatim inside the derived table (no rewrite),
	// so case-sensitive column aliases survive.
	got := db.Limit("SELECT src.Account FROM (SELECT x AS Account FROM t) src;", 100)
	assert.Equal(t, "SELECT TOP 100 * FROM (\nSELECT src.Account FROM (SELECT x AS Account FROM t) src\n) as t", got)

	// A query that starts with a CTE cannot be wrapped in a derived table on
	// T-SQL; it is limited via an appended CTE instead (regression: previously
	// produced "Incorrect syntax near ')'").
	gotCTE := db.Limit("WITH a AS (SELECT 1 AS id) SELECT * FROM a", 10)
	assert.Equal(t, "WITH a AS (SELECT 1 AS id),\n__bruin_limited AS (\nSELECT * FROM a\n)\nSELECT TOP 10 * FROM __bruin_limited", gotCTE)
}

const expectedDatabaseSummaryQuery = `
SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.TABLE_TYPE, v.VIEW_DEFINITION
FROM INFORMATION_SCHEMA.TABLES t
LEFT JOIN INFORMATION_SCHEMA.VIEWS v
    ON t.TABLE_SCHEMA = v.TABLE_SCHEMA AND t.TABLE_NAME = v.TABLE_NAME
WHERE t.TABLE_SCHEMA NOT IN ('sys', 'INFORMATION_SCHEMA')
`

func TestDB_GetDatabaseSummary(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	// Asserts the case-sensitive uppercase INFORMATION_SCHEMA.TABLES query.
	mock.ExpectQuery(expectedDatabaseSummaryQuery).
		WillReturnRows(sqlmock.NewRows([]string{"TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE", "VIEW_DEFINITION"}).
			AddRow("dbo", "customers", "BASE TABLE", nil).
			AddRow("dbo", "v_orders", "VIEW", "CREATE VIEW [dbo].[v_orders] AS SELECT * FROM [dbo].[orders]").
			AddRow("dbo", "v_renamed", "VIEW", "CREATE OR ALTER VIEW [dbo].[v_renamed] ([renamed]) AS SELECT [original] FROM [dbo].[orders]"))

	db := &DB{
		conn:   sqlx.NewDb(mockDB, "sqlmock"),
		config: &Config{Database: "warehouse"},
	}

	got, err := db.GetDatabaseSummary(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "warehouse", got.Name)
	require.Len(t, got.Schemas, 1)
	assert.Equal(t, "dbo", got.Schemas[0].Name)
	require.Len(t, got.Schemas[0].Tables, 3)
	assert.Equal(t, "customers", got.Schemas[0].Tables[0].Name)
	assert.Equal(t, ansisql.DBTableTypeTable, got.Schemas[0].Tables[0].Type)
	assert.Equal(t, "v_orders", got.Schemas[0].Tables[1].Name)
	assert.Equal(t, ansisql.DBTableTypeView, got.Schemas[0].Tables[1].Type)
	assert.Equal(t, "SELECT * FROM [dbo].[orders]", got.Schemas[0].Tables[1].ViewDefinition)
	assert.Equal(t, "v_renamed", got.Schemas[0].Tables[2].Name)
	assert.Equal(t, ansisql.DBTableTypeView, got.Schemas[0].Tables[2].Type)
	assert.Empty(t, got.Schemas[0].Tables[2].ViewDefinition)
	require.NoError(t, mock.ExpectationsWereMet())
}
