package byname

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSameType(t *testing.T) {
	t.Parallel()
	assert.True(t, sameType("NUMERIC(10, 2)", "numeric(10,2)"))
	assert.False(t, sameType("NUMERIC(10, 2)", "NUMERIC"))
}

func TestConvertHint(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "CAST(amount AS INT64) AS amount", ConvertHint("amount", "INT64", "bigquery"))
	// BigQuery can't CAST between array element types
	assert.Equal(t, "ARRAY(SELECT CAST(x AS FLOAT64) FROM UNNEST(f) AS x WITH OFFSET AS o ORDER BY o) AS f", ConvertHint("f", "ARRAY<FLOAT64>", "bigquery"))
	assert.Equal(t, "CAST(`order` AS INT64) AS `order`", ConvertHint("order", "INT64", "bigquery"))
	assert.Equal(t, `CAST("Amount" AS INT[]) AS "Amount"`, ConvertHint("Amount", "INT[]", "postgres"))
}
