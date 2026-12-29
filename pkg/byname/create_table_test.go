package byname

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
)

func TestCreateTableColumns(t *testing.T) {
	t.Parallel()
	create := "CREATE TABLE local.se.a (\n" +
		"  id INT NOT NULL,\n" +
		"  name STRING NOT NULL COMMENT 'it''s NOT NULL, (really)',\n" +
		"  note STRING,\n" +
		"  geo STRUCT<lat: DOUBLE NOT NULL, lon: DOUBLE>,\n" +
		"  created STRING NOT NULL DEFAULT 'auto',\n" +
		"  seq BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,\n" +
		"  day DATE NOT NULL GENERATED ALWAYS AS (CAST(ts AS DATE)),\n" +
		"  `we``ird, name` DECIMAL(10,2) NOT NULL,\n" +
		"  CONSTRAINT pk PRIMARY KEY (id, `we``ird, name`))\n" +
		"USING delta\n" +
		"TBLPROPERTIES ('a' = 'b NOT NULL')"
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "INT", Required: true, PrimaryKey: true},
		{Name: "name", Type: "STRING", Required: true},
		{Name: "note", Type: "STRING"},
		{Name: "geo", Type: "STRUCT<lat: DOUBLE NOT NULL, lon: DOUBLE>"},
		{Name: "created", Type: "STRING"},
		{Name: "seq", Type: "BIGINT"},
		{Name: "day", Type: "DATE"},
		{Name: "we`ird, name", Type: "DECIMAL(10,2)", Required: true, PrimaryKey: true},
	}, CreateTableColumns(create), "table order; required is top-level NOT NULL without a default, identity or generation")
	assert.Empty(t, CreateTableColumns("not a create table"))

	compared := "CREATE TABLE t (\n  flag BOOLEAN GENERATED ALWAYS AS (amount > 0),\n  low BOOLEAN GENERATED ALWAYS AS (qty < 5),\n" +
		"  m MAP<STRING, ARRAY<INT>> NOT NULL,\n  n INT GENERATED ALWAYS AS (size(CAST(xs AS ARRAY<INT>)) > 1),\n  note STRING NOT NULL)\nUSING delta"
	assert.Equal(t, []sqlparser.Column{
		{Name: "flag", Type: "BOOLEAN"},
		{Name: "low", Type: "BOOLEAN"},
		{Name: "m", Type: "MAP<STRING, ARRAY<INT>>", Required: true},
		{Name: "n", Type: "INT"},
		{Name: "note", Type: "STRING", Required: true},
	}, CreateTableColumns(compared), "a < or > in an expression isn't a type's bracket")
}
