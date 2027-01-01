package byname

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAddColumns(t *testing.T) {
	t.Parallel()
	cols := []sqlparser.Column{{Name: "signup_date", Type: "DATE"}, {Name: "amount", Type: "NUMERIC"}}
	tests := []struct {
		name    string
		adder   ColumnAdder
		cols    []sqlparser.Column
		untyped *ProblemError
		want    []string
		wantErr string
	}{
		{
			name:  "the platform's adder writes the statements",
			adder: testAdder{},
			cols:  cols,
			want:  []string{"ALTER TABLE ds.target ADD COLUMN signup_date DATE, ADD COLUMN amount NUMERIC"},
		},
		{
			name:    "a column without a type fails with its reason",
			adder:   testAdder{},
			cols:    []sqlparser.Column{{Name: "extra"}},
			untyped: &ProblemError{What: "Bruin couldn't find the type of the new column \"extra\"", Todo: "Define its type in the query: CAST(extra AS <type>) AS extra."},
			wantErr: "Define its type in the query: CAST(extra AS <type>) AS extra.",
		},
		{name: "no new columns: nothing to run", adder: testAdder{}},
		{name: "a platform that can't add columns: nothing to run", cols: cols},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := NewCache(nil)
			if tt.adder != nil {
				c.Adder = func(connection string) ColumnAdder {
					assert.Equal(t, "conn", connection)
					return tt.adder
				}
			}
			assert.Equal(t, tt.adder != nil, c.AddsColumns("conn"))
			c.setNewColumns("conn", "ds.target", tt.cols, tt.untyped)
			got, err := AddColumns(c, "conn", &pipeline.Asset{Name: "ds.target", Type: pipeline.AssetTypeBigqueryQuery})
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

func TestParseColumnType(t *testing.T) {
	t.Parallel()
	varchar := ParseColumnType("varchar(20)", "mysql")
	require.NotNil(t, varchar)
	assert.Equal(t, sqlengine.DT_VARCHAR, varchar.DTypeOf())
	assert.Len(t, varchar.Expressions(), 1, "the length")
	assert.Empty(t, ParseColumnType("VARBINARY", "mysql").Expressions(), "no length")
	assert.Nil(t, ParseColumnType("not a type (", "mysql"), "doesn't parse")
	assert.Nil(t, ParseColumnType("INT", "nodialect"), "unknown dialect")
}

func TestAlterTarget(t *testing.T) {
	t.Parallel()
	db, table, err := AlterTarget("ALTER TABLE `dev_db`.`order-items` ADD COLUMN `c` INT NULL", "starrocks")
	require.NoError(t, err)
	assert.Equal(t, []string{"dev_db", "order-items"}, []string{db, table}, "unquoted, as the database names them")
	db, table, err = AlterTarget("ALTER TABLE t ADD COLUMN c INT NULL", "doris")
	require.NoError(t, err)
	assert.Equal(t, []string{"", "t"}, []string{db, table}, "no database: the connection's")
	_, _, err = AlterTarget("SELECT 1", "doris")
	require.ErrorContains(t, err, "not one ALTER TABLE statement")
}

func TestIsUnsizedText(t *testing.T) {
	t.Parallel()
	for typ, want := range map[string]bool{"VARCHAR": true, "TEXT": true, "STRING": true, "VARCHAR(20)": false, "INT": false, "DECIMAL(10,2)": false, "not a type(": false} {
		assert.Equal(t, want, IsUnsizedText(typ, "starrocks"), typ)
	}
}

func TestAlterTable(t *testing.T) {
	t.Parallel()
	got, err := AlterTable("ALTER TABLE `proj.dev_ds.t` ADD COLUMN x INT64", "bigquery")
	require.NoError(t, err)
	assert.Equal(t, "proj.dev_ds.t", got)
	got, err = AlterTable("ALTER TABLE dev_ds.t ADD COLUMN x INT64", "bigquery")
	require.NoError(t, err)
	assert.Equal(t, "dev_ds.t", got)
	_, err = AlterTable("SELECT 1", "bigquery")
	require.Error(t, err)
}
