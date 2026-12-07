package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOutputColumnNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		query   string
		dialect string
		want    []string
		wantErr string
	}{
		{
			name:    "keeps the SELECT order, not alphabetical",
			query:   "SELECT id, country, city FROM raw.cities",
			dialect: "bigquery",
			want:    []string{"id", "country", "city"},
		},
		{
			name:    "aliases and qualified columns use the output name",
			query:   "SELECT c.id, UPPER(c.city) AS city_upper, CAST(c.zip AS STRING) AS zip FROM raw.cities AS c",
			dialect: "bigquery",
			want:    []string{"id", "city_upper", "zip"},
		},
		{
			name:    "CTEs, set operations and a trailing semicolon",
			query:   "WITH a AS (SELECT 1 AS x, 2 AS y) SELECT y, x FROM a UNION ALL SELECT 3, 4;",
			dialect: "snowflake",
			want:    []string{"y", "x"},
		},
		{
			name:    "a quoted name keeps its quotes and case",
			query:   `SELECT "Id", "ISOC_Region__c" AS region, mailing FROM dv.contacts`,
			dialect: "postgres",
			want:    []string{`"Id"`, "region", "mailing"},
		},
		{
			name:    "a reserved word stays quoted",
			query:   "SELECT `user`, ts FROM chats",
			dialect: "bigquery",
			want:    []string{"`user`", "ts"},
		},
		{
			name:    "SELECT * hides the names",
			query:   "SELECT * FROM raw.cities",
			dialect: "bigquery",
			wantErr: "'*' hides the column names",
		},
		{
			name:    "t.* EXCEPT hides the names",
			query:   "SELECT id, t.* EXCEPT (city) FROM raw.cities AS t",
			dialect: "bigquery",
			wantErr: "hides the column names",
		},
		{
			name:    "an expression without an alias has no name",
			query:   "SELECT id, UPPER(city), country FROM raw.cities",
			dialect: "duckdb",
			wantErr: "'UPPER(city)' has no column name",
		},
		{
			name:    "a literal without an alias has no name",
			query:   "SELECT 1",
			dialect: "postgres",
			wantErr: "'1' has no column name",
		},
		{
			name:    "the same name from both sides of a join",
			query:   "SELECT c.id, p.id, c.city FROM raw.cities AS c JOIN raw.cities AS p ON p.id = c.id",
			dialect: "bigquery",
			wantErr: "the column name 'id' is used twice",
		},
		{
			name:    "names that differ only in case are the same column",
			query:   "SELECT a.id, b.ID FROM a JOIN b ON a.k = b.k",
			dialect: "snowflake",
			wantErr: "the column name 'ID' is used twice",
		},
		{
			name:    "more than one statement",
			query:   "DELETE FROM t WHERE 1 = 1; SELECT id FROM s",
			dialect: "bigquery",
			wantErr: "single SELECT query",
		},
		{
			name:    "not a query",
			query:   "DELETE FROM t WHERE 1 = 1",
			dialect: "bigquery",
			wantErr: "single SELECT query",
		},
		{
			name:    "a parse error",
			query:   "SELECT id FROM (",
			dialect: "bigquery",
			wantErr: "failed to parse the query",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := OutputColumnNames(tt.query, tt.dialect)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestTrimTrailingSemicolon(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
		want  string
	}{
		{"plain semicolon", "SELECT 1 AS id;\n", "SELECT 1 AS id"},
		{"no semicolon", "SELECT 1 AS id", "SELECT 1 AS id"},
		{"comment after the semicolon", "SELECT 1 AS id; -- note", "SELECT 1 AS id -- note\n"},
		{"comment without a semicolon", "SELECT 1 AS id -- note", "SELECT 1 AS id -- note\n"},
		{"block comment after the semicolon", "SELECT 'ü' AS id; /* ü */", "SELECT 'ü' AS id /* ü */\n"},
		{"semicolon inside a string stays", "SELECT ';' AS s", "SELECT ';' AS s"},
		{"semicolon inside a comment stays", "SELECT 1 AS id -- a; b", "SELECT 1 AS id -- a; b\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, TrimTrailingSemicolon(tt.query, "bigquery"))
		})
	}
}
