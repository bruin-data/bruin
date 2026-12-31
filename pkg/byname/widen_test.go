package byname

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWidenedType(t *testing.T) {
	t.Parallel()
	tests := []struct {
		table, query string
		want         string
		widening     Widening
	}{
		// the same type, spelled differently
		{"INT64", "INTEGER", "", WidenNone},
		{"NUMERIC", "DECIMAL", "", WidenNone},
		// the query's type is narrower: the column already holds it
		{"NUMERIC", "INT64", "", WidenNone},
		{"STRING", "STRING(10)", "", WidenNone},
		{"NUMERIC(20, 4)", "NUMERIC(10, 2)", "", WidenNone},
		{"BIGNUMERIC", "NUMERIC", "", WidenNone},
		{"TIMESTAMP", "DATE", "", WidenNone},
		{"STRING", "INT64", "", WidenNone}, // a string holds anything but JSON
		{"JSON", "STRING", "", WidenNone},
		{"JSON", "INT64", "", WidenNone},
		// lossless: every value keeps its exact value
		{"INT64", "NUMERIC", "NUMERIC", WidenLossless},
		{"INT64", "BIGNUMERIC", "BIGNUMERIC", WidenLossless},
		{"NUMERIC", "BIGNUMERIC", "BIGNUMERIC", WidenLossless},
		// a query type without a length or precision isn't known to be wider (BigQuery never states one): the insert checks it
		{"NUMERIC(10, 2)", "NUMERIC", "", WidenNone},
		{"NUMERIC(10, 2)", "NUMERIC(12, 4)", "NUMERIC(12, 4)", WidenLossless},
		{"STRING(10)", "STRING", "", WidenNone},
		{"STRING(10)", "STRING(20)", "STRING(20)", WidenLossless},
		{"BYTES(5)", "BYTES", "", WidenNone},
		{"DATE", "DATETIME", "DATETIME", WidenLossless},
		{"DATE", "TIMESTAMP", "TIMESTAMP", WidenLossless},
		// neither holds the other: a decimal with the most digits on both sides
		{"NUMERIC(10, 4)", "NUMERIC(12, 2)", "NUMERIC(14, 4)", WidenLossless},
		{"NUMERIC(5, 2)", "INT64", "", WidenNone}, // a sized column: the insert checks the values
		{"NUMERIC", "INT64", "", WidenNone},
		{"BIGNUMERIC(40, 2)", "NUMERIC", "", WidenNone},
		{"NUMERIC(10, 2)", "BIGNUMERIC", "BIGNUMERIC", WidenLossless},
		{"ARRAY<NUMERIC(10, 2)>", "ARRAY<INT64>", "ARRAY<STRING>", WidenLossy}, // element types must match: stopped before any change
		{"INT64", "NUMERIC(10, 2)", "NUMERIC(21, 2)", WidenLossless},
		// BigQuery's NUMERIC has at most 29 integer digits and a scale of 9; more is a BIGNUMERIC, bare at its default
		{"NUMERIC(10, 2)", "BIGNUMERIC(20, 12)", "BIGNUMERIC(20, 12)", WidenLossless},
		{"NUMERIC(38, 9)", "BIGNUMERIC(20, 12)", "BIGNUMERIC(41, 12)", WidenLossless}, // ingestr: "no limit widens"
		{"NUMERIC(29, 0)", "NUMERIC(10, 9)", "NUMERIC", WidenLossless},
		// arrays widen their element
		{"ARRAY<INT64>", "ARRAY<NUMERIC>", "ARRAY<NUMERIC>", WidenLossless},
		{"ARRAY<STRING(5)>", "ARRAY<STRING>", "", WidenNone},
		{"ARRAY<STRING(5)>", "ARRAY<STRING(10)>", "ARRAY<STRING(10)>", WidenLossless},
		// BigQuery inserts an array only with the same element type
		{"ARRAY<NUMERIC>", "ARRAY<INT64>", "ARRAY<STRING>", WidenLossy},
		{"ARRAY<FLOAT64>", "ARRAY<INT64>", "ARRAY<STRING>", WidenLossy},
		{"ARRAY<BIGNUMERIC>", "ARRAY<NUMERIC>", "ARRAY<STRING>", WidenLossy},
		{"ARRAY<DATETIME>", "ARRAY<DATE>", "ARRAY<STRING>", WidenLossy},
		{"ARRAY<INT64>", "ARRAY<STRING>", "ARRAY<STRING>", WidenLossy},
		// lossy: values or their meaning can change
		{"INT64", "FLOAT64", "FLOAT64", WidenLossy},
		// BigQuery's FLOAT64 column takes a NUMERIC as is, and a NUMERIC column can become FLOAT64 (lossy)
		{"FLOAT64", "NUMERIC", "", WidenNone},
		{"FLOAT64", "BIGNUMERIC", "", WidenNone},
		{"NUMERIC", "FLOAT64", "FLOAT64", WidenLossy},
		{"ARRAY<NUMERIC>", "ARRAY<FLOAT64>", "ARRAY<FLOAT64>", WidenLossy},
		{"ARRAY<FLOAT64>", "ARRAY<NUMERIC>", "ARRAY<STRING>", WidenLossy},
		// a BIGNUMERIC never narrows to NUMERIC, and NUMERIC(P, S) has at most 29 integer digits
		{"BIGNUMERIC(10, 2)", "NUMERIC", "", WidenNone}, // a sized column: the insert checks the values
		{"BIGNUMERIC(10, 2)", "NUMERIC(12, 6)", "BIGNUMERIC(14, 6)", WidenLossless},
		{"NUMERIC(30, 0)", "NUMERIC(10, 5)", "BIGNUMERIC(35, 5)", WidenLossless},
		{"DATETIME", "TIMESTAMP", "TIMESTAMP", WidenLossy},
		{"INT64", "STRING", "STRING", WidenLossy},
		{"DATE", "STRING", "STRING", WidenLossy},
		{"BOOL", "STRING", "STRING", WidenLossy},
		{"TIME", "STRING", "STRING", WidenLossy},
		{"BYTES", "STRING", "STRING", WidenLossy},
		{"INTERVAL", "STRING", "STRING", WidenLossy},
		{"STRING", "JSON", "JSON", WidenLossy},
		{"INT64", "JSON", "JSON", WidenLossy},
		// no path between them: a string holds both
		{"DATE", "INT64", "STRING", WidenLossy},
		{"BOOL", "INT64", "STRING", WidenLossy},
		{"TIME", "DATE", "STRING", WidenLossy},
		{"NUMERIC", "TIMESTAMP", "STRING", WidenLossy},
		// an array widens only to JSON
		{"ARRAY<INT64>", "STRING", "JSON", WidenLossy},
		{"INT64", "ARRAY<INT64>", "JSON", WidenLossy},
		// not compared: the database checks the insert as it does today
		{"STRUCT<a INT64>", "STRUCT<a NUMERIC>", "", WidenNone},
		{"ARRAY<STRUCT<a INT64>>", "ARRAY<STRUCT<a NUMERIC>>", "", WidenNone},
		{"GEOGRAPHY", "STRING", "", WidenNone},
		{"INT64", "", "", WidenNone},
	}
	for _, tt := range tests {
		t.Run(tt.table+" to "+tt.query, func(t *testing.T) {
			t.Parallel()
			got, widening := WidenedType(tt.table, tt.query, "bigquery")
			assert.Equal(t, tt.widening, widening)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestWidenedTypeIntegerBits checks ingestr's integer rules where a dialect has several integer sizes.
func TestWidenedTypeIntegerBits(t *testing.T) {
	t.Parallel()
	tests := []struct {
		table, query string
		want         string
		widening     Widening
	}{
		{"SMALLINT", "INTEGER", "INT", WidenLossless},
		{"BIGINT", "INTEGER", "", WidenNone},
		{"INTEGER", "DOUBLE", "DOUBLE PRECISION", WidenLossless}, // 32 bits fit a double exactly
		{"BIGINT", "DOUBLE", "DOUBLE PRECISION", WidenLossy},
		{"INTEGER", "REAL", "TEXT", WidenLossy}, // ingestr: an integer widens to a 64-bit float only
		{"REAL", "DOUBLE", "DOUBLE PRECISION", WidenLossless},
		{"INTEGER", "DECIMAL(5, 2)", "DECIMAL(12, 2)", WidenLossless},
	}
	for _, tt := range tests {
		t.Run(tt.table+" to "+tt.query, func(t *testing.T) {
			t.Parallel()
			got, widening := WidenedType(tt.table, tt.query, "postgres")
			assert.Equal(t, tt.widening, widening)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestConvertHint(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "CAST(amount AS INT64) AS amount", ConvertHint("amount", "INT64", "bigquery"))
	// BigQuery can't CAST between array element types
	assert.Equal(t, "ARRAY(SELECT CAST(x AS FLOAT64) FROM UNNEST(f) AS x WITH OFFSET AS o ORDER BY o) AS f", ConvertHint("f", "ARRAY<FLOAT64>", "bigquery"))
	assert.Equal(t, "CAST(`order` AS INT64) AS `order`", ConvertHint("order", "INT64", "bigquery"))
	assert.Equal(t, `CAST("Amount" AS INT[]) AS "Amount"`, ConvertHint("Amount", "INT[]", "postgres"))
}
