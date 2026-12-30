package doris

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// showCreate is SHOW CREATE TABLE as Doris 4.0 writes it.
const showCreate = "CREATE TABLE `ag` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `total` bigint SUM NOT NULL COMMENT \"sum it\",\n" +
	"  `b` bitmap BITMAP_UNION NOT NULL DEFAULT BITMAP_EMPTY,\n" +
	"  `mx` int MAX NOT NULL DEFAULT \"0\",\n" +
	"  `h` hll HLL_UNION NOT NULL\n" +
	") ENGINE=OLAP\nAGGREGATE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1\nPROPERTIES (\n\"replication_allocation\" = \"tag.location.default: 1\"\n);"

func TestReadTableSchema(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SHOW CREATE TABLE `se`.`ag`").WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("ag", showCreate))
	got, err := (&Client{conn: sqlx.NewDb(db, "sqlmock")}).readTableSchema(t.Context(), "se.ag")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "INT", Required: true, PrimaryKey: true, Definition: "`id` INT NULL"},
		{Name: "total", Type: "BIGINT", Required: true, Definition: "`total` BIGINT SUM NULL COMMENT 'sum it'"},
		{Name: "b", Type: "BITMAP"},
		{Name: "mx", Type: "INT"},
		{Name: "h", Type: "HLL", Required: true, Definition: "`h` HLL HLL_UNION NULL"},
	}, got, "the aggregate key is a key; a default is filled by the table")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestReadTableSchemaUniqueKeyTable(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	create := "CREATE TABLE `uk` (\n  `id` int NOT NULL,\n  `name` varchar(20) NOT NULL,\n  `seq` bigint NOT NULL AUTO_INCREMENT(1)\n) ENGINE=OLAP\nUNIQUE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1"
	mock.ExpectQuery("SHOW CREATE TABLE `se`.`uk`").WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("uk", create))
	got, err := (&Client{conn: sqlx.NewDb(db, "sqlmock")}).readTableSchema(t.Context(), "se.uk")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "INT", Required: true, PrimaryKey: true, Definition: "`id` INT NULL"},
		{Name: "name", Type: "VARCHAR(20)", Required: true, Definition: "`name` VARCHAR(20) NULL"},
		{Name: "seq", Type: "BIGINT"},
	}, got, "Doris has no partial update by default, so a unique key table's value columns are relaxed; auto-increment is filled")
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestReadTableSchemaTypes checks columns whose types only Doris has, restated as Doris accepts them.
func TestReadTableSchemaTypes(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	create := "CREATE TABLE `ty` (\n  `id` int NOT NULL,\n  `big` largeint NOT NULL,\n  `ip` ipv4 NOT NULL,\n" +
		"  `s` struct<a:int,b:text> NOT NULL\n) ENGINE=OLAP\nDUPLICATE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1"
	mock.ExpectQuery("SHOW CREATE TABLE `se`.`ty`").WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("ty", create))
	got, err := (&Client{conn: sqlx.NewDb(db, "sqlmock")}).readTableSchema(t.Context(), "se.ty")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "INT", Required: true, PrimaryKey: true, Definition: "`id` INT NULL"},
		{Name: "big", Type: "LARGEINT", Required: true, Definition: "`big` LARGEINT NULL"},
		{Name: "ip", Type: "IPV4", Required: true, Definition: "`ip` IPV4 NULL"},
		{Name: "s", Type: "STRUCT<a:INT, b:STRING>", Required: true, Definition: "`s` STRUCT<a:INT, b:STRING> NULL"},
	}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDropNotNullSQL(t *testing.T) {
	t.Parallel()
	got, err := (&Client{}).DropNotNullSQL(&pipeline.Asset{Name: "se.ag"}, []sqlparser.Column{
		{Name: "total", Definition: "`total` BIGINT SUM NULL COMMENT 'sum it'"},
		{Name: "h", Definition: "`h` HLL HLL_UNION NULL"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE `se`.`ag` MODIFY COLUMN `total` BIGINT SUM NULL COMMENT 'sum it', MODIFY COLUMN `h` HLL HLL_UNION NULL",
	}, got, "one ALTER, so one schema change job")

	_, err = (&Client{}).DropNotNullSQL(&pipeline.Asset{Name: "se.ag"}, []sqlparser.Column{{Name: "x"}})
	require.ErrorContains(t, err, "can't make the column x nullable")
}
