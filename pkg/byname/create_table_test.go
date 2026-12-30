package byname

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateTableColumns(t *testing.T) {
	t.Parallel()
	// As SHOW CREATE TABLE writes it: Iceberg leaves reserved names unquoted.
	create := "CREATE TABLE local.se.a (\n" +
		"  id INT NOT NULL,\n" +
		"  name STRING NOT NULL COMMENT 'it\\'s NOT NULL, (really)',\n" +
		"  note STRING,\n" +
		"  geo STRUCT<lat: DOUBLE NOT NULL, lon: DOUBLE>,\n" +
		"  created STRING NOT NULL DEFAULT 'auto',\n" +
		"  seq BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,\n" +
		"  day DATE NOT NULL GENERATED ALWAYS AS (CAST(ts AS DATE)),\n" +
		"  select STRING NOT NULL,\n" +
		"  `we``ird, name` DECIMAL(10,2) NOT NULL,\n" +
		"  CONSTRAINT pk PRIMARY KEY (id, `we``ird, name`))\n" +
		"USING iceberg\n" +
		"PARTITIONED BY (months(day))\n" +
		"LOCATION '/w/se/a'\n" +
		"TBLPROPERTIES ('a' = 'b NOT NULL')\n"
	got, err := CreateTableColumns(create, "spark")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "INT", Required: true, PrimaryKey: true},
		{Name: "name", Type: "STRING", Required: true},
		{Name: "note", Type: "STRING"},
		{Name: "geo", Type: "STRUCT<lat: DOUBLE NOT NULL, lon: DOUBLE>"},
		{Name: "created", Type: "STRING"},
		{Name: "seq", Type: "BIGINT"},
		{Name: "day", Type: "DATE"},
		{Name: "select", Type: "STRING", Required: true},
		{Name: "we`ird, name", Type: "DECIMAL(10, 2)", Required: true, PrimaryKey: true},
	}, got, "table order; required is a top-level NOT NULL without a default, identity or generation")

	inline, err := CreateTableColumns("CREATE TABLE t (id INT NOT NULL PRIMARY KEY, m MAP<STRING, ARRAY<INT>> NOT NULL) USING parquet", "spark")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "INT", Required: true, PrimaryKey: true},
		{Name: "m", Type: "MAP<STRING, ARRAY<INT>>", Required: true},
	}, inline)

	_, err = CreateTableColumns("CREATE VIEW v (a, b) AS SELECT 1, 2", "spark")
	require.ErrorContains(t, err, "didn't return a table's columns")
	_, err = CreateTableColumns("not a create table", "spark")
	require.Error(t, err)
}

func TestCreateTableColumnsDatabricks(t *testing.T) {
	t.Parallel()
	// As Databricks SQL 2026.49 writes it for a Delta table.
	create := "CREATE TABLE workspace.se_relax.d1 (\n" +
		"  id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),\n" +
		"  name STRING COLLATE UTF8_BINARY NOT NULL,\n" +
		"  select STRING COLLATE UTF8_BINARY NOT NULL,\n" +
		"  note STRING COLLATE UTF8_BINARY,\n" +
		"  created STRING COLLATE UTF8_BINARY NOT NULL DEFAULT 'auto',\n" +
		"  day DATE NOT NULL GENERATED ALWAYS AS ( CAST(created AS DATE) ),\n" +
		"  CONSTRAINT `pk` PRIMARY KEY (`id`))\n" +
		"USING delta\n" +
		"CLUSTER BY (id)\n" +
		"TBLPROPERTIES (\n  'delta.feature.allowColumnDefaults' = 'supported')\n"
	got, err := CreateTableColumns(create, "databricks")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "BIGINT", PrimaryKey: true},
		{Name: "name", Type: "STRING", Required: true},
		{Name: "select", Type: "STRING", Required: true},
		{Name: "note", Type: "STRING"},
		{Name: "created", Type: "STRING"},
		{Name: "day", Type: "DATE"},
	}, got, "an identity key, a default and a generation are filled by the table")
}
