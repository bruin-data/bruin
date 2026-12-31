package byname

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestWidenedTypeMatchesIngestr repeats ingestr's widening tests (pkg/schemaevolution/widen_test.go at the commit
// WidenedType links), with Postgres types for ingestr's: the column ends up with the type ingestr widens to.
func TestWidenedTypeMatchesIngestr(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		table, query string
		want         string // the column's type afterwards
	}{
		// TestCanWiden_IntegerHierarchy
		{"int16 to int32", "SMALLINT", "INTEGER", "INT"},
		{"int16 to int64", "SMALLINT", "BIGINT", "BIGINT"},
		{"int32 to int64", "INTEGER", "BIGINT", "BIGINT"},
		{"int64 not to int32", "BIGINT", "INTEGER", "BIGINT"},
		{"int32 not to int16", "INTEGER", "SMALLINT", "INT"},
		// TestCanWiden_IntToFloat
		{"int16 to float64", "SMALLINT", "DOUBLE PRECISION", "DOUBLE PRECISION"},
		{"int32 to float64", "INTEGER", "DOUBLE PRECISION", "DOUBLE PRECISION"},
		{"int64 to float64", "BIGINT", "DOUBLE PRECISION", "DOUBLE PRECISION"},
		{"float64 not to int64", "DOUBLE PRECISION", "BIGINT", "DOUBLE PRECISION"},
		// TestCanWiden_FloatHierarchy
		{"float32 to float64", "REAL", "DOUBLE PRECISION", "DOUBLE PRECISION"},
		{"float64 not to float32", "DOUBLE PRECISION", "REAL", "DOUBLE PRECISION"},
		// TestCanWiden_NumericToDecimal
		{"int16 to decimal", "SMALLINT", "DECIMAL(38, 9)", "DECIMAL(38, 9)"},
		{"int64 to decimal", "BIGINT", "DECIMAL(38, 9)", "DECIMAL(38, 9)"},
		{"float64 to decimal", "DOUBLE PRECISION", "DECIMAL(38, 9)", "TEXT"}, // compare.go turns this into a string
		// TestCanWiden_ToStringPath
		{"boolean to string", "BOOLEAN", "TEXT", "TEXT"},
		{"int64 to string", "BIGINT", "TEXT", "TEXT"},
		{"float32 to string", "REAL", "TEXT", "TEXT"},
		{"decimal to string", "DECIMAL(10, 2)", "TEXT", "TEXT"},
		{"date to string", "DATE", "TEXT", "TEXT"},
		{"time to string", "TIME", "TEXT", "TEXT"},
		{"timestamp to string", "TIMESTAMP", "TEXT", "TEXT"},
		{"timestamptz to string", "TIMESTAMPTZ", "TEXT", "TEXT"},
		{"binary to string", "BYTEA", "TEXT", "TEXT"},
		{"uuid to string", "UUID", "TEXT", "TEXT"},
		{"interval to string", "INTERVAL", "TEXT", "TEXT"},
		// TestCanWiden_ToJSONPath
		{"boolean to json", "BOOLEAN", "JSON", "JSON"},
		{"int32 to json", "INTEGER", "JSON", "JSON"},
		{"decimal to json", "DECIMAL(10, 2)", "JSON", "JSON"},
		{"string to json", "TEXT", "JSON", "JSON"},
		{"timestamptz to json", "TIMESTAMPTZ", "JSON", "JSON"},
		{"uuid to json", "UUID", "JSON", "JSON"},
		// TestCanWiden_TemporalTypes
		{"date to timestamp", "DATE", "TIMESTAMP", "TIMESTAMP"},
		{"date to timestamptz", "DATE", "TIMESTAMPTZ", "TIMESTAMPTZ"},
		{"timestamp to timestamptz", "TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMPTZ"},
		{"timestamp not to date", "TIMESTAMP", "DATE", "TIMESTAMP"},
		{"timestamptz not to timestamp", "TIMESTAMPTZ", "TIMESTAMP", "TIMESTAMPTZ"},
		{"timestamptz not to date", "TIMESTAMPTZ", "DATE", "TIMESTAMPTZ"},
		{"time and timestamp: no path, a string", "TIME", "TIMESTAMP", "TEXT"},
		// TestCanWiden_JSONIsTerminal
		{"json holds a string", "JSON", "TEXT", "JSON"},
		{"json holds an int", "JSON", "BIGINT", "JSON"},
		// TestGetWidenedType_PicksWiderType
		{"int32 and int64", "INTEGER", "BIGINT", "BIGINT"},
		{"int64 and int32", "BIGINT", "INTEGER", "BIGINT"},
		{"int32 and float64", "INTEGER", "DOUBLE PRECISION", "DOUBLE PRECISION"},
		{"float64 and int32", "DOUBLE PRECISION", "INTEGER", "DOUBLE PRECISION"},
		{"int64 and string", "BIGINT", "TEXT", "TEXT"},
		{"string and int64", "TEXT", "BIGINT", "TEXT"},
		// TestGetWidenedType_StringPreferredForBinaryUUIDInterval
		{"binary and string", "BYTEA", "TEXT", "TEXT"},
		{"uuid and string", "TEXT", "UUID", "TEXT"},
		{"interval and string", "INTERVAL", "TEXT", "TEXT"},
		// TestGetWidenedType_FallbackToString and _IncompatibleTypesFallback
		{"date and int32", "DATE", "INTEGER", "TEXT"},
		{"boolean and int", "BOOLEAN", "INTEGER", "TEXT"},
		{"time and date", "TIME", "DATE", "TEXT"},
		// TestMergeDecimalPrecision_* (the most digits before the point, and the largest scale)
		{"larger precision wins", "DECIMAL(10, 2)", "DECIMAL(15, 2)", "DECIMAL(15, 2)"},
		{"larger scale wins", "DECIMAL(10, 2)", "DECIMAL(10, 4)", "DECIMAL(12, 4)"},
		{"both larger", "DECIMAL(10, 2)", "DECIMAL(20, 5)", "DECIMAL(20, 5)"},
		{"integer digits kept", "DECIMAL(10, 5)", "DECIMAL(12, 2)", "DECIMAL(15, 5)"},
		// compare.go (widenedColumn, mergeDecimalTypesChecked): float and decimal become a string, an integer
		// gives a decimal its digits, an array widens its element and otherwise only to JSON
		{"decimal and float", "DECIMAL(10, 2)", "DOUBLE PRECISION", "TEXT"},
		{"integer digits into a decimal", "BIGINT", "DECIMAL(10, 2)", "DECIMAL(21, 2)"},
		{"array element", "INT[]", "BIGINT[]", "BIGINT[]"},
		{"array element decimal and float", "DECIMAL(10, 2)[]", "DOUBLE PRECISION[]", "TEXT[]"},
		{"array and string", "INT[]", "TEXT", "JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, _ := WidenedType(tt.table, tt.query, "postgres")
			if got == "" {
				got = render(tt.table, "postgres")
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestWidenedTypeDiffersFromIngestr lists where Bruin chooses differently, on purpose.
func TestWidenedTypeDiffersFromIngestr(t *testing.T) {
	t.Parallel()
	// ingestr widens unknown types to JSON and reads a decimal without precision per platform; Bruin leaves STRUCT,
	// types it doesn't know and such decimals to the database, which checks the insert as it does today.
	for _, pair := range [][2]string{{"GEOGRAPHY", "TEXT"}, {"NUMERIC", "TEXT"}} {
		got, w := WidenedType(pair[0], pair[1], "postgres")
		assert.Empty(t, got, pair[0])
		assert.Equal(t, WidenNone, w, pair[0])
	}
	// ingestr widens VARCHAR(10) to an unbounded string; Bruin keeps a column's length or precision when the query's
	// type states none, as BigQuery's never do, and leaves the values to the insert
	for _, pair := range [][2]string{{"STRING(10)", "STRING"}, {"NUMERIC(10, 2)", "NUMERIC"}} {
		got, w := WidenedType(pair[0], pair[1], "bigquery")
		assert.Empty(t, got, pair[0])
		assert.Equal(t, WidenNone, w, pair[0])
	}
}
