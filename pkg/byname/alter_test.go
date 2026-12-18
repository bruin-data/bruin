package byname

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAddColumns(t *testing.T) {
	t.Parallel()
	cols := []sqlparser.Column{{Name: "signup_date", Type: "DATE"}, {Name: "event.name", Type: "STRING"}, {Name: "select", Type: "STRUCT<`lat` FLOAT64>"}}
	tests := []struct {
		name      string
		assetType pipeline.AssetType
		cols      []sqlparser.Column
		untyped   *ProblemError
		want      []string
		wantErr   string
	}{
		{
			name:      "BigQuery: one statement for all columns, each name quoted as the insert quotes it",
			assetType: pipeline.AssetTypeBigqueryQuery,
			cols:      cols,
			want: []string{"ALTER TABLE ds.target ADD COLUMN IF NOT EXISTS `signup_date` DATE, ADD COLUMN IF NOT EXISTS `event.name` STRING, " +
				"ADD COLUMN IF NOT EXISTS `select` STRUCT<`lat` FLOAT64>"},
		},
		{
			name:      "DuckDB: one statement per column",
			assetType: pipeline.AssetTypeDuckDBQuery,
			cols:      []sqlparser.Column{{Name: "signup_date", Type: "DATE"}, {Name: "Total", Type: "DECIMAL(38, 2)"}},
			want: []string{
				`ALTER TABLE ds.target ADD COLUMN IF NOT EXISTS "signup_date" DATE`,
				`ALTER TABLE ds.target ADD COLUMN IF NOT EXISTS "Total" DECIMAL(38, 2)`,
			},
		},
		{
			name:      "a column without a type fails with its reason",
			assetType: pipeline.AssetTypeBigqueryQuery,
			cols:      []sqlparser.Column{{Name: "extra"}},
			untyped:   &ProblemError{What: "Bruin couldn't find the type of the new column \"extra\"", Todo: "Define its type in the query: CAST(extra AS <type>) AS extra."},
			wantErr:   "Define its type in the query: CAST(extra AS <type>) AS extra.",
		},
		{name: "no new columns: nothing to run", assetType: pipeline.AssetTypeBigqueryQuery},
		{
			name:      "Snowflake: one ADD COLUMN for the whole list",
			assetType: pipeline.AssetTypeSnowflakeQuery,
			cols:      []sqlparser.Column{{Name: "SIGNUP_DATE", Type: "DATE"}, {Name: "MyId", Type: "NUMBER(38,0)"}},
			want:      []string{`ALTER TABLE ds.target ADD COLUMN IF NOT EXISTS "SIGNUP_DATE" DATE, "MyId" NUMBER(38,0)`},
		},
		{
			name:      "Postgres: one statement, the table quoted per part as the insert writes it",
			assetType: pipeline.AssetTypePostgresQuery,
			cols:      []sqlparser.Column{{Name: "signup_date", Type: "date"}, {Name: "amount", Type: "numeric(10,2)"}},
			want:      []string{`ALTER TABLE "ds"."target" ADD COLUMN IF NOT EXISTS "signup_date" date, ADD COLUMN IF NOT EXISTS "amount" numeric(10,2)`},
		},
		{
			name:      "Redshift: one column per ALTER, no IF NOT EXISTS",
			assetType: pipeline.AssetTypeRedshiftQuery,
			cols:      []sqlparser.Column{{Name: "signup_date", Type: "date"}, {Name: "amount", Type: "numeric(10,2)"}},
			want: []string{
				`ALTER TABLE "ds"."target" ADD COLUMN "signup_date" date`,
				`ALTER TABLE "ds"."target" ADD COLUMN "amount" numeric(10,2)`,
			},
		},
		{name: "a platform that doesn't add columns yet: nothing to run", assetType: pipeline.AssetTypeMySQLQuery, cols: cols},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := NewCache(nil)
			c.setNewColumns("conn", "ds.target", tt.cols, tt.untyped)
			got, err := AddColumns(c, "conn", &pipeline.Asset{Name: "ds.target", Type: tt.assetType})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				var p *ProblemError
				assert.ErrorAs(t, err, &p)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
	got, err := AddColumns(nil, "conn", &pipeline.Asset{Name: "ds.target", Type: pipeline.AssetTypeBigqueryQuery})
	require.NoError(t, err, "no run cache: nothing to run")
	assert.Empty(t, got)
}
