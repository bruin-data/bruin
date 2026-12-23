package snowflake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/jmoiron/sqlx"
	"github.com/snowflakedb/gosnowflake/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDB_IsValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		mockConnection func(mock sqlmock.Sqlmock)
		query          query.Query
		want           bool
		wantErr        bool
		errorMessage   string
	}{
		{
			name: "simple valid select query is handled",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`EXPLAIN SELECT 1;`).
					WillReturnRows(sqlmock.NewRows([]string{"rows", "filtered"}))
			},
			query: query.Query{
				Query: "SELECT 1",
			},
			want: true,
		},
		{
			name: "invalid query is properly handled",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`EXPLAIN some broken query;`).
					WillReturnRows(sqlmock.NewRows([]string{"rows", "filtered"})).
					WillReturnError(fmt.Errorf("%s\nsome actual error", invalidQueryError))
			},
			query: query.Query{
				Query: "some broken query",
			},
			want:         false,
			wantErr:      true,
			errorMessage: "some actual error",
		},
		{
			name: "generic errors are just propagated",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`EXPLAIN some broken query;`).
					WillReturnRows(sqlmock.NewRows([]string{"rows", "filtered"})).
					WillReturnError(errors.New("something went wrong"))
			},
			query: query.Query{
				Query: "some broken query",
			},
			want:         false,
			wantErr:      true,
			errorMessage: "something went wrong",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			sqlxDB := sqlx.NewDb(mockDB, "sqlmock")

			tt.mockConnection(mock)
			db := DB{conn: sqlxDB}

			got, err := db.IsValid(t.Context(), &tt.query)
			if tt.wantErr {
				require.Error(t, err)
				require.Equal(t, tt.errorMessage, err.Error())
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_Select(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		mockConnection func(mock sqlmock.Sqlmock)
		query          query.Query
		want           [][]interface{}
		wantErr        bool
		errorMessage   string
	}{
		{
			name: "simple select query is handled",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT 1, 2, 3`).
					WillReturnRows(sqlmock.NewRows([]string{"one", "two", "three"}).AddRow(1, 2, 3))
			},
			query: query.Query{
				Query: "SELECT 1, 2, 3",
			},
			want: [][]interface{}{{int64(1), int64(2), int64(3)}},
		},
		{
			name: "multi-row select query is handled",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`some query`).
					WillReturnRows(
						sqlmock.NewRows([]string{"one", "two", "three"}).
							AddRow(1, 2, 3).
							AddRow(4, 5, 6),
					)
			},
			query: query.Query{
				Query: "some query",
			},
			want: [][]interface{}{
				{int64(1), int64(2), int64(3)},
				{int64(4), int64(5), int64(6)},
			},
		},
		{
			name: "invalid query is properly handled",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`some broken query`).
					WillReturnRows(sqlmock.NewRows([]string{"rows", "filtered"})).
					WillReturnError(fmt.Errorf("%s\nsome actual error", invalidQueryError))
			},
			query: query.Query{
				Query: "some broken query",
			},
			wantErr:      true,
			errorMessage: invalidQueryError + "  -  some actual error",
		},
		{
			name: "generic errors are just propagated",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`some broken query`).
					WillReturnRows(sqlmock.NewRows([]string{"rows", "filtered"})).
					WillReturnError(errors.New("something went wrong"))
			},
			query: query.Query{
				Query: "some broken query",
			},
			wantErr:      true,
			errorMessage: "something went wrong",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			sqlxDB := sqlx.NewDb(mockDB, "sqlmock")

			tt.mockConnection(mock)
			db := DB{conn: sqlxDB}

			got, err := db.Select(t.Context(), &tt.query)
			if tt.wantErr {
				require.Error(t, err)
				require.Equal(t, tt.errorMessage, err.Error())
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestParseSnowflakeInt64(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		value   interface{}
		want    int64
		wantErr string
	}{
		{
			name:  "int64",
			value: int64(42),
			want:  42,
		},
		{
			name:  "int",
			value: 42,
			want:  42,
		},
		{
			name:  "int32",
			value: int32(42),
			want:  42,
		},
		{
			name:  "float64",
			value: 42.0,
			want:  42,
		},
		{
			name:  "string",
			value: "42",
			want:  42,
		},
		{
			name:  "string with whitespace",
			value: " 42 ",
			want:  42,
		},
		{
			name:    "invalid string",
			value:   "not-a-number",
			wantErr: "failed to parse count string",
		},
		{
			name:    "unexpected type",
			value:   true,
			wantErr: "unexpected count type",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := parseSnowflakeInt64(tt.value, "count")
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDBFetchStatsParsesSnowflakeStringAggregates(t *testing.T) {
	t.Parallel()

	const (
		statsQueryPattern = `(?s)SELECT.*COUNT\(\*\) as count.*FROM SCHEMA\.TABLE`
		statsTableName    = "SCHEMA.TABLE"
		statsColumnName   = "COL"
	)

	t.Run("numerical stats", func(t *testing.T) {
		t.Parallel()

		mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
		require.NoError(t, err)
		defer mockDB.Close()
		sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
		db := DB{conn: sqlxDB}

		mock.ExpectQuery(statsQueryPattern).
			WillReturnRows(sqlmock.NewRows([]string{"count", "null_count", "min_val", "max_val", "avg_val", "sum_val", "stddev_val"}).
				AddRow("42", "3", 1.0, 10.0, 5.5, 100.0, 2.5))

		stats, err := db.fetchNumericalStats(t.Context(), statsTableName, statsColumnName)
		require.NoError(t, err)
		assert.Equal(t, int64(42), stats.Count)
		assert.Equal(t, int64(3), stats.NullCount)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("string stats", func(t *testing.T) {
		t.Parallel()

		mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
		require.NoError(t, err)
		defer mockDB.Close()
		sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
		db := DB{conn: sqlxDB}

		mock.ExpectQuery(statsQueryPattern).
			WillReturnRows(sqlmock.NewRows([]string{"count", "null_count", "distinct_count", "empty_count", "min_length", "max_length", "avg_length"}).
				AddRow("42", "3", "12", "2", "1", "25", 8.5))

		stats, err := db.fetchStringStats(t.Context(), statsTableName, statsColumnName)
		require.NoError(t, err)
		assert.Equal(t, int64(42), stats.Count)
		assert.Equal(t, int64(3), stats.NullCount)
		assert.Equal(t, int64(12), stats.DistinctCount)
		assert.Equal(t, int64(2), stats.EmptyCount)
		assert.Equal(t, 1, stats.MinLength)
		assert.Equal(t, 25, stats.MaxLength)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("string stats with null lengths", func(t *testing.T) {
		t.Parallel()

		mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
		require.NoError(t, err)
		defer mockDB.Close()
		sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
		db := DB{conn: sqlxDB}

		mock.ExpectQuery(statsQueryPattern).
			WillReturnRows(sqlmock.NewRows([]string{"count", "null_count", "distinct_count", "empty_count", "min_length", "max_length", "avg_length"}).
				AddRow("42", "42", "0", "0", nil, nil, nil))

		stats, err := db.fetchStringStats(t.Context(), statsTableName, statsColumnName)
		require.NoError(t, err)
		assert.Equal(t, int64(42), stats.Count)
		assert.Equal(t, int64(42), stats.NullCount)
		assert.Zero(t, stats.MinLength)
		assert.Zero(t, stats.MaxLength)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("boolean stats", func(t *testing.T) {
		t.Parallel()

		mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
		require.NoError(t, err)
		defer mockDB.Close()
		sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
		db := DB{conn: sqlxDB}

		mock.ExpectQuery(statsQueryPattern).
			WillReturnRows(sqlmock.NewRows([]string{"count", "null_count", "true_count", "false_count"}).
				AddRow("42", "3", "20", "19"))

		stats, err := db.fetchBooleanStats(t.Context(), statsTableName, statsColumnName)
		require.NoError(t, err)
		assert.Equal(t, int64(42), stats.Count)
		assert.Equal(t, int64(3), stats.NullCount)
		assert.Equal(t, int64(20), stats.TrueCount)
		assert.Equal(t, int64(19), stats.FalseCount)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("datetime stats", func(t *testing.T) {
		t.Parallel()

		mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
		require.NoError(t, err)
		defer mockDB.Close()
		sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
		db := DB{conn: sqlxDB}

		mock.ExpectQuery(statsQueryPattern).
			WillReturnRows(sqlmock.NewRows([]string{"count", "null_count", "unique_count", "earliest_date", "latest_date"}).
				AddRow("42", "3", "12", "2024-01-01 00:00:00", "2024-01-02 00:00:00"))

		stats, err := db.fetchDateTimeStats(t.Context(), statsTableName, statsColumnName)
		require.NoError(t, err)
		assert.Equal(t, int64(42), stats.Count)
		assert.Equal(t, int64(3), stats.NullCount)
		assert.Equal(t, int64(12), stats.UniqueCount)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("json stats", func(t *testing.T) {
		t.Parallel()

		mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
		require.NoError(t, err)
		defer mockDB.Close()
		sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
		db := DB{conn: sqlxDB}

		mock.ExpectQuery(statsQueryPattern).
			WillReturnRows(sqlmock.NewRows([]string{"count", "null_count"}).
				AddRow("42", "3"))

		stats, err := db.fetchJSONStats(t.Context(), statsTableName, statsColumnName)
		require.NoError(t, err)
		assert.Equal(t, int64(42), stats.Count)
		assert.Equal(t, int64(3), stats.NullCount)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestDB_SelectRetriesTransientConnectError(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
	mock.ExpectQuery(`SELECT 1`).
		WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))

	attempts := 0
	db := DB{
		connect: func(_ context.Context) (*sqlx.DB, error) {
			attempts++
			if attempts == 1 {
				return nil, errors.New(`Post "https://account.snowflakecomputing.com/session/v1/login-request": context deadline exceeded (Client.Timeout exceeded while awaiting headers)`)
			}

			return sqlxDB, nil
		},
		retryDelay: func(_ int) time.Duration {
			return 0
		},
	}

	got, err := db.Select(t.Context(), &query.Query{Query: "SELECT 1"})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1)}}, got)
	require.Equal(t, 2, attempts)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_SelectRetriesTransientQueryError(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
	mock.ExpectQuery(`SELECT 1`).
		WillReturnError(errors.New("context deadline exceeded (Client.Timeout exceeded while awaiting headers)"))
	mock.ExpectQuery(`SELECT 1`).
		WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))

	db := DB{
		conn: sqlxDB,
		retryDelay: func(_ int) time.Duration {
			return 0
		},
	}

	got, err := db.Select(t.Context(), &query.Query{Query: "SELECT 1"})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1)}}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_RunQueryWithoutResultDoesNotRetryTransientQueryError(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer mockDB.Close()

	sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
	mock.ExpectQuery(`CREATE TABLE test AS SELECT 1`).
		WillReturnError(errors.New("context deadline exceeded (Client.Timeout exceeded while awaiting headers)"))

	db := DB{
		conn: sqlxDB,
		retryDelay: func(_ int) time.Duration {
			return 0
		},
	}

	err = db.RunQueryWithoutResult(t.Context(), &query.Query{Query: "CREATE TABLE test AS SELECT 1"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "Client.Timeout exceeded while awaiting headers")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_SelectOnlyLastResult(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		mockConnection func(mock sqlmock.Sqlmock)
		query          query.Query
		want           [][]interface{}
		wantErr        bool
		errorMessage   string
	}{
		{
			name: "single statement returns rows",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT 1").
					WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))
			},
			query: query.Query{Query: "SELECT 1"},
			want:  [][]interface{}{{int64(1)}},
		},
		{
			name: "multi-statement returns only last result set",
			mockConnection: func(mock sqlmock.Sqlmock) {
				rows1 := sqlmock.NewRows([]string{"a"}).AddRow(1)
				rows2 := sqlmock.NewRows([]string{"b"}).AddRow(2).AddRow(3)
				mock.ExpectQuery("SELECT 1; SELECT 2").
					WillReturnRows(rows1, rows2)
			},
			query: query.Query{Query: "SELECT 1; SELECT 2"},
			want:  [][]interface{}{{int64(2)}, {int64(3)}},
		},
		{
			name: "error on query",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT fail").
					WillReturnError(errors.New("query error"))
			},
			query:        query.Query{Query: "SELECT fail"},
			wantErr:      true,
			errorMessage: "query error",
		},
		{
			name: "error on columns",
			mockConnection: func(mock sqlmock.Sqlmock) {
				rows := sqlmock.NewRows([]string{"a"}).AddRow(1)
				rows.RowError(0, errors.New("columns error"))
				mock.ExpectQuery("SELECT 1").WillReturnRows(rows)
			},
			query:        query.Query{Query: "SELECT 1"},
			wantErr:      true,
			errorMessage: "columns error",
		},
		{
			name: "no rows in last result set",
			mockConnection: func(mock sqlmock.Sqlmock) {
				rows1 := sqlmock.NewRows([]string{"a"}).AddRow(1)
				rows2 := sqlmock.NewRows([]string{"b"}) // no rows
				mock.ExpectQuery("SELECT 1; SELECT 2").WillReturnRows(rows1, rows2)
			},
			query: query.Query{Query: "SELECT 1; SELECT 2"},
			want:  [][]interface{}{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			sqlxDB := sqlx.NewDb(mockDB, "sqlmock")

			tt.mockConnection(mock)
			db := DB{conn: sqlxDB}

			got, err := db.SelectOnlyLastResult(t.Context(), &tt.query)
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errorMessage)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}

			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_Ping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		mockConnection func(mock sqlmock.Sqlmock)
		wantErr        bool
		errorMessage   string
	}{
		{
			name: "valid connection test",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT 1`).
					WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
			},
			wantErr: false,
		},
		{
			name: "failed connection test",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT 1`).
					WillReturnError(errors.New("connection error"))
			},
			wantErr:      true,
			errorMessage: "failed to run test query on Snowflake connection: connection error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			sqlxDB := sqlx.NewDb(mockDB, "sqlmock")

			tt.mockConnection(mock)
			db := DB{conn: sqlxDB}

			err = db.Ping(t.Context())
			if tt.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errorMessage)
			} else {
				require.NoError(t, err)
			}

			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_SelectWithSchema(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		mockConnection func(mock sqlmock.Sqlmock)
		query          query.Query
		want           *query.QueryResult
		wantErr        bool
		errorMessage   string
	}{
		{
			name: "simple successful query with schema",
			mockConnection: func(mock sqlmock.Sqlmock) {
				// Mocking the query response with schema and data rows
				mock.ExpectQuery(`SELECT first_name, last_name, age FROM users`).
					WillReturnRows(sqlmock.NewRows([]string{"first_name", "last_name", "age"}).
						AddRow("jane", "doe", 30).
						AddRow("joe", "doe", 28))
			},
			query: query.Query{
				Query: "SELECT first_name, last_name, age FROM users",
			},
			want: &query.QueryResult{
				Columns: []string{"first_name", "last_name", "age"},
				Rows: [][]interface{}{
					{"jane", "doe", int64(30)},
					{"joe", "doe", int64(28)},
				},
				ColumnTypes: []string{"", "", ""},
			},
		},
		{
			name: "invalid query returns error",
			mockConnection: func(mock sqlmock.Sqlmock) {
				// Mocking a syntax error in the SQL query
				mock.ExpectQuery(`some broken query`).
					WillReturnError(errors.New("SQL compilation error: syntax error at position 1"))
			},
			query: query.Query{
				Query: "some broken query",
			},
			wantErr:      true,
			errorMessage: "SQL compilation error: syntax error at position 1",
		},
		{
			name: "generic error propagation",
			mockConnection: func(mock sqlmock.Sqlmock) {
				// Simulating a generic connection error
				mock.ExpectQuery(`SELECT first_name FROM users`).
					WillReturnError(errors.New("connection issue"))
			},
			query: query.Query{
				Query: "SELECT first_name FROM users",
			},
			wantErr:      true,
			errorMessage: "connection issue",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Setting up sqlmock
			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			sqlxDB := sqlx.NewDb(mockDB, "sqlmock")

			// Apply the mock connection setup
			tt.mockConnection(mock)
			db := DB{conn: sqlxDB}

			// Execute SelectWithSchema
			got, err := db.SelectWithSchema(t.Context(), &tt.query)

			// Validate the error expectations
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errorMessage)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}

			// Ensure all expectations were met
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

type streamHandler struct {
	schema func([]string, []string) error
	row    func([]interface{}) error
}

func (h streamHandler) Schema(columns, types []string) error {
	return h.schema(columns, types)
}

func (h streamHandler) Row(row []interface{}) error {
	return h.row(row)
}

func TestDB_StreamWithSchema(t *testing.T) {
	t.Parallel()

	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty=%v", empty), func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer mockDB.Close()
			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock")}
			rows := sqlmock.NewRowsWithColumnDefinition(
				sqlmock.NewColumn("ID").OfType("FIXED", int64(0)),
				sqlmock.NewColumn("VALUE").OfType("TEXT", ""),
			)
			wantRows := [][]interface{}{}
			if !empty {
				rows.AddRow(int64(1), "first").AddRow(int64(2), nil)
				wantRows = [][]interface{}{{int64(1), "first"}, {int64(2), nil}}
			}
			mock.ExpectQuery("SELECT").WillReturnRows(rows).RowsWillBeClosed()
			schemaCalls := 0
			gotRows := [][]interface{}{}
			result, err := db.StreamWithSchema(t.Context(), &query.Query{Query: "SELECT * FROM t"}, streamHandler{
				schema: func(columns, types []string) error {
					schemaCalls++
					require.Empty(t, gotRows)
					require.Equal(t, []string{"ID", "VALUE"}, columns)
					require.Equal(t, []string{"FIXED", "TEXT"}, types)
					return nil
				},
				row: func(row []interface{}) error {
					require.Equal(t, 1, schemaCalls)
					gotRows = append(gotRows, row)
					return nil
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, schemaCalls)
			require.Equal(t, wantRows, gotRows)
			require.Equal(t, &query.QueryResult{Columns: []string{"ID", "VALUE"}, ColumnTypes: []string{"FIXED", "TEXT"}}, result)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_StreamWithSchemaStopsWithoutRetry(t *testing.T) {
	t.Parallel()

	for _, stage := range []string{"schema", "row", "terminal"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer mockDB.Close()
			retryCalls := 0
			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock"), retryDelay: func(int) time.Duration {
				retryCalls++
				return 0
			}}
			stopErr := errors.New("connection reset") // Retryable text must not replay callbacks.
			rows := sqlmock.NewRows([]string{"ID"}).AddRow(1).AddRow(2)
			if stage == "terminal" {
				rows.RowError(1, stopErr)
			}
			mock.ExpectQuery("SELECT").WillReturnRows(rows).RowsWillBeClosed()
			schemaCalls, rowCalls := 0, 0
			result, err := db.StreamWithSchema(t.Context(), &query.Query{Query: "SELECT * FROM t"}, streamHandler{
				schema: func(_, _ []string) error {
					schemaCalls++
					if stage == "schema" {
						return stopErr
					}
					return nil
				},
				row: func(_ []interface{}) error {
					rowCalls++
					if stage == "row" {
						return stopErr
					}
					return nil
				},
			})
			require.ErrorIs(t, err, stopErr)
			require.Nil(t, result)
			require.Equal(t, 1, schemaCalls)
			if stage == "schema" {
				require.Zero(t, rowCalls)
			} else {
				require.Equal(t, 1, rowCalls)
			}
			require.Zero(t, retryCalls)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_StreamWithSchemaCancelsBeforeClose(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"schema", "row"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			rows := &cancelBeforeCloseRows{closed: make(chan error, 1)}
			conn := sql.OpenDB(cancelBeforeCloseConnector{rows: rows})
			defer conn.Close()
			db := &DB{conn: sqlx.NewDb(conn, "test")}
			schemaCalls, rowCalls := 0, 0
			result, err := db.StreamWithSchema(t.Context(), &query.Query{Query: "SELECT id FROM users"}, streamHandler{
				schema: func(columns, _ []string) error {
					schemaCalls++
					require.Equal(t, []string{"id"}, columns)
					if stage == "schema" {
						return assert.AnError
					}
					return nil
				},
				row: func(row []interface{}) error {
					rowCalls++
					require.Equal(t, []interface{}{int64(1)}, row)
					return assert.AnError
				},
			})
			require.ErrorIs(t, err, assert.AnError)
			require.Nil(t, result)
			require.Equal(t, 1, schemaCalls)
			if stage == "schema" {
				require.Zero(t, rowCalls)
			} else {
				require.Equal(t, 1, rowCalls)
			}
			// database/sql may auto-close on cancellation before the explicit Close.
			select {
			case err := <-rows.closed:
				require.ErrorIs(t, err, context.Canceled, "Close would drain uncanceled results")
			case <-time.After(5 * time.Second):
				t.Fatal("driver rows were not closed")
			}
		})
	}
}

type cancelBeforeCloseConnector struct{ rows *cancelBeforeCloseRows }

func (c cancelBeforeCloseConnector) Connect(context.Context) (driver.Conn, error) {
	return cancelBeforeCloseConn(c), nil
}

func (c cancelBeforeCloseConnector) Driver() driver.Driver { return cancelBeforeCloseDriver{} }

type cancelBeforeCloseDriver struct{}

func (cancelBeforeCloseDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use connector")
}

type cancelBeforeCloseConn struct{ rows *cancelBeforeCloseRows }

func (cancelBeforeCloseConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not supported")
}

func (cancelBeforeCloseConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not supported")
}

func (cancelBeforeCloseConn) Close() error { return nil }

func (c cancelBeforeCloseConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	c.rows.contextErr = ctx.Err
	return c.rows, nil
}

type cancelBeforeCloseRows struct {
	contextErr func() error
	closed     chan error
}

func (*cancelBeforeCloseRows) Columns() []string { return []string{"id"} }

func (*cancelBeforeCloseRows) Next(dest []driver.Value) error {
	// Always leave unread results for Close, even after the first row callback.
	dest[0] = int64(1)
	return nil
}

func (r *cancelBeforeCloseRows) Close() error {
	// Record whether a draining driver would block here, without actually
	// blocking: a regression must not strand database/sql's auto-close goroutine.
	r.closed <- r.contextErr()
	return nil
}

func TestDB_SelectWithSchemaRetriesWithoutPartialRows(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer mockDB.Close()
	db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock"), retryDelay: func(int) time.Duration { return 0 }}
	mock.ExpectQuery("SELECT").WillReturnRows(sqlmock.NewRows([]string{"ID"}).
		AddRow(1).AddRow(2).RowError(1, errors.New("connection reset"))).RowsWillBeClosed()
	mock.ExpectQuery("SELECT").WillReturnRows(sqlmock.NewRows([]string{"ID"}).AddRow(3)).RowsWillBeClosed()
	result, err := db.SelectWithSchema(t.Context(), &query.Query{Query: "SELECT * FROM t"})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(3)}}, result.Rows)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_RecreateTableOnMaterializationTypeMismatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		mockSetup     func(mock sqlmock.Sqlmock)
		asset         *pipeline.Asset
		expectedError string
	}{
		{
			name: "materialization type mismatch, table dropped and recreated",
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Mock the SELECT query to check the table type
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE"}).AddRow("VIEW"))

				mock.ExpectQuery(`DROP VIEW IF EXISTS MYDB.TEST_SCHEMA.TEST_TABLE`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
		},
		{
			name: "three-part name looks up and drops in the named database",
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Must use OTHER_DB (from the asset name), not MYDB (the config default).
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM OTHER_DB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE"}).AddRow("VIEW"))

				mock.ExpectQuery(`DROP VIEW IF EXISTS OTHER_DB.TEST_SCHEMA.TEST_TABLE`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
			asset: &pipeline.Asset{
				Name: "other_db.test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
		},
		{
			name: "table or view does not exist",
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Mock the SELECT query to return no rows
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE"}))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
		},
		{
			name: "error during table type retrieval",
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Mock the SELECT query to return an error
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnError(errors.New("query error"))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
			expectedError: "unable to retrieve table metadata for 'TEST_SCHEMA.TEST_TABLE': query error",
		},
		{
			name: "existing table is left alone for an asset without a materialization",
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				// No query expected: Bruin doesn't manage the object.
			},
		},
		{
			name: "materialization type matches, no action taken",
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Mock the SELECT query to return the same type
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE"}).AddRow("BASE TABLE"))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
		},
		{
			name: "regular table is dropped when the asset is an Iceberg table",
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("BASE TABLE", "NO"))

				mock.ExpectQuery(`DROP TABLE IF EXISTS MYDB.TEST_SCHEMA.TEST_TABLE`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					TableFormat: pipeline.MaterializationTableFormatIceberg,
				},
			},
		},
		{
			name: "dynamic table matches a dynamic_table asset, no action taken",
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG", "IS_DYNAMIC"}).AddRow("BASE TABLE", "NO", "YES"))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeDynamicTable,
				},
			},
		},
		{
			name: "dynamic table is dropped with DROP DYNAMIC TABLE when the asset is a table",
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG", "IS_DYNAMIC"}).AddRow("BASE TABLE", "NO", "YES"))

				mock.ExpectQuery(`DROP DYNAMIC TABLE IF EXISTS MYDB.TEST_SCHEMA.TEST_TABLE`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
		},
		{
			name: "regular table is dropped when the asset is a dynamic_table",
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG", "IS_DYNAMIC"}).AddRow("BASE TABLE", "NO", "NO"))

				mock.ExpectQuery(`DROP TABLE IF EXISTS MYDB.TEST_SCHEMA.TEST_TABLE`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeDynamicTable,
				},
			},
		},
		{
			name: "Iceberg table matches an Iceberg asset, no action taken",
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("BASE TABLE", "YES"))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					TableFormat: pipeline.MaterializationTableFormatIceberg,
				},
			},
		},
		{
			name: "Iceberg table is dropped when the asset is a regular table",
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("BASE TABLE", "YES"))

				mock.ExpectQuery(`DROP TABLE IF EXISTS MYDB.TEST_SCHEMA.TEST_TABLE`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
		},
		{
			name: "Iceberg table is dropped when the asset is a view",
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("BASE TABLE", "YES"))

				mock.ExpectQuery(`DROP TABLE IF EXISTS MYDB.TEST_SCHEMA.TEST_TABLE`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeView,
				},
			},
		},
		{
			name: "Iceberg table is dropped for a regular DDL asset",
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("BASE TABLE", "YES"))

				mock.ExpectQuery(`DROP TABLE IF EXISTS MYDB.TEST_SCHEMA.TEST_TABLE`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
			},
		},
		{
			name: "regular table is dropped for an Iceberg DDL asset",
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).
					WillReturnRows(sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("BASE TABLE", "NO"))

				mock.ExpectQuery(`DROP TABLE IF EXISTS MYDB.TEST_SCHEMA.TEST_TABLE`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyDDL,
					TableFormat: pipeline.MaterializationTableFormatIceberg,
				},
			},
		},
		{
			name: "asset name with 1 component",
			asset: &pipeline.Asset{
				Name: "test_table",
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				// No query expected, function should return early
			},
		},
		{
			name: "asset name with 4 components",
			asset: &pipeline.Asset{
				Name: "project.dataset.schema.table",
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				// No query expected, function should return early
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// Setup sqlmock
			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			sqlxDB := sqlx.NewDb(mockDB, "sqlmock")

			// Initialize the DB struct with the mock connection
			db := &DB{
				conn: sqlxDB,
				config: &Config{ // Pass a pointer to Config
					Database: "MYDB",
				},
			}

			// Apply the mock setup for this test
			tt.mockSetup(mock)

			// Call the function under test
			err = db.RecreateTableOnMaterializationTypeMismatch(t.Context(), tt.asset)

			// Validate the expected outcome
			if tt.expectedError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectedError)
			} else {
				require.NoError(t, err)
			}

			// Ensure all expectations were met
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_EnsureIcebergTable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		strategy          pipeline.MaterializationStrategy
		refreshRestricted bool
		rows              *sqlmock.Rows
		expectedError     string
	}{
		{
			name: "no existing table",
			rows: sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}),
		},
		{
			name: "existing Iceberg table",
			rows: sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("BASE TABLE", "YES"),
		},
		{
			name:          "existing regular table",
			rows:          sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("BASE TABLE", "NO"),
			expectedError: "'MYDB.TEST_SCHEMA.TEST_TABLE' already exists as a regular table; run the asset with --full-refresh",
		},
		{
			name:          "existing view",
			rows:          sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("VIEW", "NO"),
			expectedError: "'MYDB.TEST_SCHEMA.TEST_TABLE' already exists as a view; run the asset with --full-refresh",
		},
		{
			name:          "existing regular table for a DDL asset",
			strategy:      pipeline.MaterializationStrategyDDL,
			rows:          sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("BASE TABLE", "NO"),
			expectedError: "'MYDB.TEST_SCHEMA.TEST_TABLE' already exists as a regular table; run the asset with --full-refresh",
		},
		{
			name:              "existing view for a refresh-restricted asset",
			refreshRestricted: true,
			rows:              sqlmock.NewRows([]string{"TABLE_TYPE", "IS_ICEBERG"}).AddRow("VIEW", "NO"),
			expectedError:     "'MYDB.TEST_SCHEMA.TEST_TABLE' already exists as a view; drop it yourself",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()

			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock"), config: &Config{Database: "MYDB"}}
			mock.ExpectQuery(`SELECT TABLE_TYPE, IS_ICEBERG, IS_DYNAMIC FROM MYDB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`).WillReturnRows(tt.rows)

			err = db.EnsureIcebergTable(t.Context(), &pipeline.Asset{
				Name:              "test_schema.test_table",
				RefreshRestricted: &tt.refreshRestricted,
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    tt.strategy,
					TableFormat: pipeline.MaterializationTableFormatIceberg,
				},
			})
			if tt.expectedError != "" {
				require.ErrorContains(t, err, tt.expectedError)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_CreateSchemaIfNotExist(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		asset         *pipeline.Asset
		mockSetup     func(mock sqlmock.Sqlmock, cache *sync.Map)
		expectedError string
	}{
		{
			name: "schema does not exist, create successfully",
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
			},
			mockSetup: func(mock sqlmock.Sqlmock, cache *sync.Map) {
				// Simulate schema not in cache
				mock.ExpectQuery("CREATE SCHEMA IF NOT EXISTS TEST_SCHEMA").
					WillReturnRows(sqlmock.NewRows(nil)) // Simulate success with an empty result
			},
		},
		{
			name: "schema creation fails",
			asset: &pipeline.Asset{
				Name: "test_schema.test_table",
			},
			mockSetup: func(mock sqlmock.Sqlmock, cache *sync.Map) {
				// Simulate schema not in cache and error during creation
				mock.ExpectQuery("CREATE SCHEMA IF NOT EXISTS TEST_SCHEMA").
					WillReturnError(errors.New("creation failed"))
			},
			expectedError: "failed to create or ensure schema: TEST_SCHEMA: creation failed",
		},
		{
			name: "three-part name creates the database then the schema",
			asset: &pipeline.Asset{
				Name: "other_db.test_schema.test_table",
			},
			mockSetup: func(mock sqlmock.Sqlmock, cache *sync.Map) {
				mock.ExpectQuery("CREATE DATABASE IF NOT EXISTS OTHER_DB").
					WillReturnRows(sqlmock.NewRows(nil))
				mock.ExpectQuery("CREATE SCHEMA IF NOT EXISTS OTHER_DB.TEST_SCHEMA").
					WillReturnRows(sqlmock.NewRows(nil))
			},
		},
		{
			name: "asset name with 1 component",
			asset: &pipeline.Asset{
				Name: "test_table",
			},
			mockSetup: func(mock sqlmock.Sqlmock, cache *sync.Map) {
				// No query expected, function should return early
			},
		},
		{
			name: "asset name with 4 components",
			asset: &pipeline.Asset{
				Name: "project.dataset.schema.table",
			},
			mockSetup: func(mock sqlmock.Sqlmock, cache *sync.Map) {
				// No query expected, function should return early
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// Setup sqlmock
			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()

			sqlxDB := sqlx.NewDb(mockDB, "sqlmock")

			// Initialize the DB struct with a schema cache
			cache := &sync.Map{}
			db := &DB{
				conn:          sqlxDB,
				schemaCreator: ansisql.NewSchemaCreatorWithContainer("DATABASE"),
			}

			// Apply the mock setup
			tt.mockSetup(mock, cache)

			// Call the function under test
			err = db.CreateSchemaIfNotExist(t.Context(), tt.asset)

			// Validate the result
			if tt.expectedError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectedError)
			} else {
				require.NoError(t, err)
			}

			// Ensure all expectations were met
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_PushColumnDescriptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		asset         *pipeline.Asset
		mockSetup     func(mock sqlmock.Sqlmock)
		expectedError string
	}{
		{
			name: "no metadata to push",
			asset: &pipeline.Asset{
				Name:    "test_schema.test_table",
				Columns: []pipeline.Column{},
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				// No database interaction expected since there is no metadata to push
			},
			expectedError: "no metadata to push: table and columns have no descriptions",
		},
		{
			name: "successfully update column descriptions with concatenated queries",
			asset: &pipeline.Asset{
				Name:        "test_schema.test_table",
				Description: "",
				Columns: []pipeline.Column{
					{Name: "col1", Description: "Description 1"},
					{Name: "col2", Description: "Description 2"},
				},
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Simulate querying existing metadata
				mock.ExpectQuery(
					`SELECT COLUMN_NAME, COMMENT 
             FROM MYDB.INFORMATION_SCHEMA.COLUMNS 
             WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`,
				).WillReturnRows(
					sqlmock.NewRows([]string{"COLUMN_NAME", "COMMENT"}).
						AddRow("COL1", ""). // No description exists
						AddRow("COL2", ""), // No description exists
				)

				mock.ExpectQuery(
					`ALTER TABLE MYDB.TEST_SCHEMA.TEST_TABLE 
             MODIFY COLUMN col1 COMMENT 'Description 1'; 
             ALTER TABLE MYDB.TEST_SCHEMA.TEST_TABLE 
             MODIFY COLUMN col2 COMMENT 'Description 2'`,
				).WillReturnRows(sqlmock.NewRows(nil)) // Expect 2 rows to be affected
			},
		},

		{
			name: "Iceberg table uses ALTER ICEBERG TABLE for comments",
			asset: &pipeline.Asset{
				Name:        "test_schema.test_table",
				Description: "Table description",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					TableFormat: pipeline.MaterializationTableFormatIceberg,
				},
				Columns: []pipeline.Column{
					{Name: "col1", Description: "Description 1"},
				},
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(
					`SELECT COLUMN_NAME, COMMENT
             FROM MYDB.INFORMATION_SCHEMA.COLUMNS
             WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`,
				).WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME", "COMMENT"}).AddRow("COL1", ""))

				mock.ExpectQuery(`ALTER ICEBERG TABLE MYDB.TEST_SCHEMA.TEST_TABLE MODIFY COLUMN col1 COMMENT 'Description 1'`).
					WillReturnRows(sqlmock.NewRows(nil))
				mock.ExpectQuery(`ALTER ICEBERG TABLE MYDB.TEST_SCHEMA.TEST_TABLE SET COMMENT = 'Table description'`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
		},
		{
			name: "three-part name pushes metadata to the named database",
			asset: &pipeline.Asset{
				Name:        "other_db.test_schema.test_table",
				Description: "",
				Columns: []pipeline.Column{
					{Name: "col1", Description: "Description 1"},
				},
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Lookup and ALTER must target OTHER_DB, not the MYDB config default.
				mock.ExpectQuery(
					`SELECT COLUMN_NAME, COMMENT FROM OTHER_DB.INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`,
				).WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME", "COMMENT"}).
					AddRow("COL1", ""))

				mock.ExpectQuery(
					`ALTER TABLE OTHER_DB.TEST_SCHEMA.TEST_TABLE MODIFY COLUMN col1 COMMENT 'Description 1'`,
				).WillReturnRows(sqlmock.NewRows(nil))
			},
		},
		{
			name: "successfully update table description",
			asset: &pipeline.Asset{
				Name:        "test_schema.test_table",
				Description: "Table description",
				Columns:     []pipeline.Column{},
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Simulate querying existing metadata
				mock.ExpectQuery(
					`SELECT COLUMN_NAME, COMMENT 
                     FROM MYDB.INFORMATION_SCHEMA.COLUMNS 
                     WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`,
				).WillReturnRows(sqlmock.NewRows(nil)) // No columns exist

				// Simulate updating table description
				mock.ExpectQuery(`COMMENT ON TABLE MYDB.TEST_SCHEMA.TEST_TABLE IS 'Table description'`).
					WillReturnRows(sqlmock.NewRows(nil))
			},
		},
		{
			name: "error during querying existing metadata",
			asset: &pipeline.Asset{
				Name:        "test_schema.test_table",
				Description: "Table description", // Add a description to ensure it doesn't return early
				Columns:     []pipeline.Column{},
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Simulate an error during querying the column metadata
				mock.ExpectQuery(
					`SELECT COLUMN_NAME, COMMENT 
			 FROM MYDB.INFORMATION_SCHEMA.COLUMNS 
			 WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`,
				).WillReturnError(errors.New("query error")) // Simulate the query error
			},
			expectedError: "failed to query column metadata for TEST_SCHEMA.TEST_TABLE: query error", // Expected error
		},
		{
			name: "error during updating column description",
			asset: &pipeline.Asset{
				Name:        "test_schema.test_table",
				Description: "",
				Columns: []pipeline.Column{
					{Name: "col1", Description: "Description 1"},
				},
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				// Simulate querying existing metadata
				mock.ExpectQuery(
					`SELECT COLUMN_NAME, COMMENT 
             FROM MYDB.INFORMATION_SCHEMA.COLUMNS 
             WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`,
				).WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME", "COMMENT"}).
					AddRow("COL1", "")) // No description exists

				// Simulate an error during column description update
				mock.ExpectQuery(
					`ALTER TABLE MYDB.TEST_SCHEMA.TEST_TABLE MODIFY COLUMN col1 COMMENT 'Description 1'`,
				).WillReturnError(errors.New("update error"))
			},
			expectedError: "failed to update column descriptions: update error",
		},
		{
			name: "error during updating table description",
			asset: &pipeline.Asset{
				Name:        "test_schema.test_table",
				Description: "Table description",
				Columns:     []pipeline.Column{},
			},
			mockSetup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(
					`SELECT COLUMN_NAME, COMMENT 
                     FROM MYDB.INFORMATION_SCHEMA.COLUMNS 
                     WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'`,
				).WillReturnRows(sqlmock.NewRows(nil)) // No columns exist
				mock.ExpectQuery(`COMMENT ON TABLE MYDB.TEST_SCHEMA.TEST_TABLE IS 'Table description'`).
					WillReturnError(errors.New("update error"))
			},
			expectedError: "failed to update table description: update error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()

			sqlxDB := sqlx.NewDb(mockDB, "sqlmock")
			db := &DB{
				conn: sqlxDB,
				config: &Config{
					Database: "MYDB",
				},
			}
			tt.mockSetup(mock)
			err = db.PushColumnDescriptions(t.Context(), tt.asset)

			if tt.expectedError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectedError)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDB_GetDatabaseSummary(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		mockConnection func(mock sqlmock.Sqlmock)
		want           *ansisql.DBDatabase
		wantErr        string
	}{
		{
			name: "successful database summary",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT
    t.table_schema,
    t.table_name,
    t.table_type,
    v.view_definition,
    t.created,
    t.last_altered,
    t.row_count,
    t.bytes,
    t.comment,
    t.table_owner
FROM
    TESTDB.INFORMATION_SCHEMA.TABLES t
LEFT JOIN
    TESTDB.INFORMATION_SCHEMA.VIEWS v ON t.table_schema = v.table_schema AND t.table_name = v.table_name
WHERE
    t.table_type IN \('BASE TABLE', 'VIEW'\)
AND t.table_schema != 'INFORMATION_SCHEMA'
ORDER BY t.table_schema, t.table_name;`).
					WillReturnRows(sqlmock.NewRows([]string{"table_schema", "table_name", "table_type", "view_definition", "created", "last_altered", "row_count", "bytes", "comment", "table_owner"}).
						AddRow("SCHEMA1", "TABLE1", "BASE TABLE", nil, nil, nil, nil, nil, nil, nil).
						AddRow("SCHEMA1", "TABLE2", "BASE TABLE", nil, nil, nil, nil, nil, nil, nil).
						AddRow("SCHEMA2", "TABLE1", "BASE TABLE", nil, nil, nil, nil, nil, nil, nil))
			},
			want: &ansisql.DBDatabase{
				Name: "TESTDB",
				Schemas: []*ansisql.DBSchema{
					{
						Name: "SCHEMA1",
						Tables: []*ansisql.DBTable{
							{Name: "TABLE1", Type: ansisql.DBTableTypeTable, Columns: []*ansisql.DBColumn{}},
							{Name: "TABLE2", Type: ansisql.DBTableTypeTable, Columns: []*ansisql.DBColumn{}},
						},
					},
					{
						Name: "SCHEMA2",
						Tables: []*ansisql.DBTable{
							{Name: "TABLE1", Type: ansisql.DBTableTypeTable, Columns: []*ansisql.DBColumn{}},
						},
					},
				},
			},
		},
		{
			name: "database summary with views",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT
    t.table_schema,
    t.table_name,
    t.table_type,
    v.view_definition,
    t.created,
    t.last_altered,
    t.row_count,
    t.bytes,
    t.comment,
    t.table_owner
FROM
    TESTDB.INFORMATION_SCHEMA.TABLES t
LEFT JOIN
    TESTDB.INFORMATION_SCHEMA.VIEWS v ON t.table_schema = v.table_schema AND t.table_name = v.table_name
WHERE
    t.table_type IN \('BASE TABLE', 'VIEW'\)
AND t.table_schema != 'INFORMATION_SCHEMA'
ORDER BY t.table_schema, t.table_name;`).
					WillReturnRows(sqlmock.NewRows([]string{"table_schema", "table_name", "table_type", "view_definition", "created", "last_altered", "row_count", "bytes", "comment", "table_owner"}).
						AddRow("PUBLIC", "USERS", "BASE TABLE", nil, nil, nil, nil, nil, nil, nil).
						AddRow("PUBLIC", "ACTIVE_USERS", "VIEW", "SELECT * FROM USERS WHERE ACTIVE = TRUE", nil, nil, nil, nil, nil, nil))
			},
			want: &ansisql.DBDatabase{
				Name: "TESTDB",
				Schemas: []*ansisql.DBSchema{
					{
						Name: "PUBLIC",
						Tables: []*ansisql.DBTable{
							{Name: "USERS", Type: ansisql.DBTableTypeTable, Columns: []*ansisql.DBColumn{}},
							{Name: "ACTIVE_USERS", Type: ansisql.DBTableTypeView, ViewDefinition: "SELECT * FROM USERS WHERE ACTIVE = TRUE", Columns: []*ansisql.DBColumn{}},
						},
					},
				},
			},
		},
		{
			name: "query error",
			mockConnection: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SELECT
    t.table_schema,
    t.table_name,
    t.table_type,
    v.view_definition,
    t.created,
    t.last_altered,
    t.row_count,
    t.bytes,
    t.comment,
    t.table_owner
FROM
    TESTDB.INFORMATION_SCHEMA.TABLES t
LEFT JOIN
    TESTDB.INFORMATION_SCHEMA.VIEWS v ON t.table_schema = v.table_schema AND t.table_name = v.table_name
WHERE
    t.table_type IN \('BASE TABLE', 'VIEW'\)
AND t.table_schema != 'INFORMATION_SCHEMA'
ORDER BY t.table_schema, t.table_name;`).
					WillReturnError(errors.New("connection error"))
			},
			wantErr: "failed to query Snowflake INFORMATION_SCHEMA: connection error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
			require.NoError(t, err)
			defer mockDB.Close()
			sqlxDB := sqlx.NewDb(mockDB, "sqlmock")

			tt.mockConnection(mock)
			db := DB{
				conn: sqlxDB,
				config: &Config{
					Database: "TESTDB",
				},
			}

			got, err := db.GetDatabaseSummary(t.Context())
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
		name        string
		db          *DB
		tableName   string
		wantQuery   string
		wantErr     bool
		errContains string
	}{
		{
			name:        "invalid format - empty component",
			db:          &DB{config: &Config{Database: "test_db"}},
			tableName:   ".test_table",
			wantErr:     true,
			errContains: "contains an empty component",
		},
		{
			name:        "invalid format - empty component 2",
			db:          &DB{config: &Config{Database: "test_db"}},
			tableName:   ".",
			wantErr:     true,
			errContains: "contains an empty component",
		},
		{
			name:      "valid table only (db+schema from config)",
			db:        &DB{config: &Config{Database: "test_db", Schema: "test_schema"}},
			tableName: "single",
			wantQuery: "SELECT COUNT(*) FROM TEST_DB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'SINGLE'",
			wantErr:   false,
		},
		{
			name:        "invalid format - empty table name",
			db:          &DB{config: &Config{Database: "test_db"}},
			tableName:   "",
			wantQuery:   "",
			wantErr:     true,
			errContains: "contains an empty component",
		},
		{
			name:        "invalid format - empty database name",
			db:          &DB{config: &Config{Database: ""}},
			tableName:   "test_schema.test_table",
			wantErr:     true,
			errContains: "no database name provided",
		},
		{
			name:        "invalid format - too many components",
			db:          &DB{config: &Config{Database: "test_db"}},
			tableName:   "a.b.c.d",
			wantErr:     true,
			errContains: "must be in format",
		},
		{
			name:      "valid schema.table format",
			db:        &DB{config: &Config{Database: "test_db"}},
			tableName: "test_schema.test_table",
			wantQuery: "SELECT COUNT(*) FROM TEST_DB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'",
			wantErr:   false,
		},
		{
			name:      "valid database.schema.table format",
			db:        &DB{config: &Config{Database: "test_db"}},
			tableName: "other_db.test_schema.test_table",
			wantQuery: "SELECT COUNT(*) FROM OTHER_DB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TEST_SCHEMA' AND TABLE_NAME = 'TEST_TABLE'",
			wantErr:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotQuery, err := tt.db.BuildTableExistsQuery(tt.tableName)

			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errContains)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantQuery, gotQuery)
		})
	}
}

func TestNewDB_SilencesDriverLogging(t *testing.T) {
	t.Parallel()

	// The driver binds its log handler to the stderr it saw at package init, so the
	// check runs in a subprocess and inspects what actually reached its stderr.
	const canary = "bruin-snowflake-driver-log-canary"
	if mode := os.Getenv("BRUIN_SNOWFLAKE_LOG_TEST"); mode != "" {
		// The driver raises its level to fatal when GITHUB_ACTIONS is set, so pin it.
		require.NoError(t, gosnowflake.GetLogger().SetLogLevel("error"))
		if mode == "silenced" {
			_, err := NewDB(&Config{Account: "my-account", Username: "my-user", Password: "test-password", Region: "eu-west-1"})
			require.NoError(t, err)
		}
		gosnowflake.GetLogger().Error(canary)
		return
	}

	for mode, wantLogged := range map[string]bool{"default": true, "silenced": false} {
		command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestNewDB_SilencesDriverLogging$")
		command.Env = append(os.Environ(), "BRUIN_SNOWFLAKE_LOG_TEST="+mode)
		output, err := command.CombinedOutput()
		require.NoError(t, err, "%s", output)
		assert.Equal(t, wantLogged, strings.Contains(string(output), canary), "mode %s: %s", mode, output)
	}
}

func TestCheckQueriesSendTheirAnnotationsAsQueryTag(t *testing.T) {
	t.Parallel()

	tags := &queryTagRecorder{}
	db := &DB{conn: sqlx.NewDb(sql.OpenDB(tags), "snowflake"), retryDelay: func(int) time.Duration { return 0 }}
	asset := &pipeline.Asset{Name: "analytics.orders", Type: pipeline.AssetTypeSnowflakeQuery}
	assetInstance := &scheduler.AssetInstance{
		Asset:    asset,
		Pipeline: &pipeline.Pipeline{Name: "my_pipeline", DefaultConnections: map[string]string{"snowflake": "sf"}},
	}
	connections := staticConnections{"sf": db}
	ctx := context.WithValue(t.Context(), pipeline.RunConfigQueryAnnotations, ansisql.DefaultQueryAnnotations)

	require.NoError(t, ansisql.NewNotNullCheck(connections).Check(ctx, &scheduler.ColumnCheckInstance{
		AssetInstance: assetInstance,
		Column:        &pipeline.Column{Name: "id"},
		Check:         &pipeline.ColumnCheck{Name: "not_null"},
	}))
	require.NoError(t, ansisql.NewCustomCheck(connections, nil).Check(ctx, &scheduler.CustomCheckInstance{
		AssetInstance: assetInstance,
		Check:         &pipeline.CustomCheck{Name: "no_rows", Query: "SELECT 0"},
	}))
	_, err := db.Select(t.Context(), &query.Query{Query: "SELECT 0"})
	require.NoError(t, err)

	assert.Equal(t, []any{
		`{"asset":"analytics.orders","asset_name":"analytics.orders","column_check_type":"not_null","column_name":"id","pipeline":"my_pipeline","type":"column_check"}`,
		`{"asset":"analytics.orders","asset_name":"analytics.orders","custom_check_name":"no_rows","pipeline":"my_pipeline","type":"custom_check"}`,
		nil,
	}, tags.get(), "check queries carry their annotations; a query without any gets no tag")
}

func TestQueryTagOverSnowflakesLimitIsLeftOut(t *testing.T) {
	t.Parallel()

	tags := &queryTagRecorder{}
	db := &DB{conn: sqlx.NewDb(sql.OpenDB(tags), "snowflake"), retryDelay: func(int) time.Duration { return 0 }}
	tag := func(n int) string { return `{"a":"` + strings.Repeat("x", n-8) + `"}` }

	for _, annotation := range []string{tag(maxQueryTagLength), tag(maxQueryTagLength + 1)} {
		_, err := db.Select(t.Context(), &query.Query{Query: "SELECT 0", AnnotationJSON: annotation})
		require.NoError(t, err)
	}

	assert.Equal(t, []any{tag(maxQueryTagLength), nil}, tags.get(), "a tag at the limit is sent; one over it is left out")
}

// queryTagRecorder is a database driver that records the QUERY_TAG each query is sent with and returns 0.
type queryTagRecorder struct {
	mu   sync.Mutex
	tags []any
}

func (r *queryTagRecorder) get() []any {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tags
}

func (r *queryTagRecorder) Connect(context.Context) (driver.Conn, error) { return queryTagConn{r}, nil }

func (r *queryTagRecorder) Driver() driver.Driver { return cancelBeforeCloseDriver{} }

type queryTagConn struct{ r *queryTagRecorder }

func (queryTagConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }

func (queryTagConn) Begin() (driver.Tx, error) { return nil, errors.New("not supported") }

func (queryTagConn) Close() error { return nil }

func (c queryTagConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	c.r.mu.Lock()
	defer c.r.mu.Unlock()
	c.r.tags = append(c.r.tags, ctx.Value(gosnowflake.ContextKey("QUERY_TAG")))
	return &zeroRow{}, nil
}

type zeroRow struct{ done bool }

func (*zeroRow) Columns() []string { return []string{"count"} }

func (*zeroRow) Close() error { return nil }

func (r *zeroRow) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(0)
	return nil
}
