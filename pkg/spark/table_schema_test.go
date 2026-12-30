package spark

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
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
	got, err := createTableColumns(create)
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

	inline, err := createTableColumns("CREATE TABLE t (id INT NOT NULL PRIMARY KEY, m MAP<STRING, ARRAY<INT>> NOT NULL) USING parquet")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "INT", Required: true, PrimaryKey: true},
		{Name: "m", Type: "MAP<STRING, ARRAY<INT>>", Required: true},
	}, inline)

	_, err = createTableColumns("CREATE VIEW v (a, b) AS SELECT 1, 2")
	require.ErrorContains(t, err, "didn't return a table's columns")
	_, err = createTableColumns("not a create table")
	require.Error(t, err)
}

func TestReadTableSchema(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SHOW CREATE TABLE `local`.`db`.`t`").WillReturnRows(sqlmock.NewRows([]string{"createtab_stmt"}).
		AddRow("CREATE TABLE local.db.t (\n  id INT,\n  select STRING NOT NULL)\nUSING iceberg\n"))
	got, err := (&Client{connection: db}).readTableSchema(t.Context(), "local.db.t")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "INT"}, {Name: "select", Type: "STRING", Required: true}}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}
