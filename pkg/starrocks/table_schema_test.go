package starrocks

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// showCreate is SHOW CREATE TABLE as StarRocks 3.3 writes it.
const showCreate = "CREATE TABLE `ag` (\n" +
	"  `id` int(11) NOT NULL COMMENT \"\",\n" +
	"  `total` bigint(20) SUM NOT NULL COMMENT \"sum it\",\n" +
	"  `seq` bigint(20) NOT NULL AUTO_INCREMENT COMMENT \"\",\n" +
	"  `mx` int(11) MAX NOT NULL DEFAULT \"0\" COMMENT \"\",\n" +
	"  `note` varchar(20) NULL COMMENT \"\"\n" +
	") ENGINE=OLAP \nAGGREGATE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1 \nPROPERTIES (\n\"replication_num\" = \"1\"\n);"

func TestReadTableSchema(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SHOW CREATE TABLE `se`.`ag`").WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("ag", showCreate))
	got, err := (&Client{conn: sqlx.NewDb(db, "sqlmock")}).readTableSchema(t.Context(), "se.ag")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "INT(11)", Required: true, PrimaryKey: true, Definition: "`id` INT(11) NULL COMMENT ''"},
		{Name: "total", Type: "BIGINT(20)", Required: true, Definition: "`total` BIGINT(20) SUM NULL COMMENT 'sum it'"},
		{Name: "seq", Type: "BIGINT(20)"},
		{Name: "mx", Type: "INT(11)"},
		{Name: "note", Type: "VARCHAR(20)"},
	}, got, "the aggregate key is a key; auto-increment and a default are filled by the table")
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestReadTableSchemaPrimaryKeyTable checks that a primary key table's non-key columns count as filled: StarRocks'
// INSERT with a column list is a partial update there, so nothing is relaxed; a left-out key still fails.
func TestReadTableSchemaPrimaryKeyTable(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	create := "CREATE TABLE `pm` (\n  `id` int(11) NOT NULL COMMENT \"\",\n  `name` varchar(20) NOT NULL COMMENT \"\",\n" +
		"  `b` bitmap NULL COMMENT \"\"\n) ENGINE=OLAP \nPRIMARY KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1 \nPROPERTIES (\n\"replication_num\" = \"1\"\n);"
	mock.ExpectQuery("SHOW CREATE TABLE `se`.`pm`").WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("pm", create))
	got, err := (&Client{conn: sqlx.NewDb(db, "sqlmock")}).readTableSchema(t.Context(), "se.pm")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "INT(11)", Required: true, PrimaryKey: true, Definition: "`id` INT(11) NULL COMMENT ''"},
		{Name: "name", Type: "VARCHAR(20)"},
		{Name: "b", Type: "BITMAP"},
	}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDropNotNullSQL(t *testing.T) {
	t.Parallel()
	got, err := (&Client{}).DropNotNullSQL(&pipeline.Asset{Name: "se.ag"}, []sqlparser.Column{
		{Name: "total", Definition: "`total` BIGINT(20) SUM NULL COMMENT 'sum it'"},
		{Name: "name", Definition: "`name` VARCHAR(20) NULL COMMENT ''"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE `se`.`ag` MODIFY COLUMN `total` BIGINT(20) SUM NULL COMMENT 'sum it', MODIFY COLUMN `name` VARCHAR(20) NULL COMMENT ''",
	}, got, "one ALTER, so one schema change job")

	_, err = (&Client{}).DropNotNullSQL(&pipeline.Asset{Name: "se.ag"}, []sqlparser.Column{{Name: "x"}})
	require.ErrorContains(t, err, "can't make the column x nullable")
}
