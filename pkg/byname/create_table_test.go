package byname

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
)

func TestCreateTableRequired(t *testing.T) {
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
		"  CONSTRAINT pk PRIMARY KEY (id))\n" +
		"USING delta\n" +
		"TBLPROPERTIES ('a' = 'b NOT NULL')"
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Required: true, PrimaryKey: true},
		{Name: "name", Required: true},
		{Name: "we`ird, name", Required: true},
	}, CreateTableRequired(create), "only top-level NOT NULL without a default, identity or generation")
	assert.Empty(t, CreateTableRequired("not a create table"))
}
