package sqlengine

import "testing"

func TestPostgresNumericToDuckDB(t *testing.T) {
	t.Parallel()
	sql := "SELECT ROUND(2.49999::numeric), CAST(-0.0001 AS numeric), 2.49999::numeric(6,5), 1234567890123456::numeric"
	want := "SELECT ROUND(CAST(2.49999 AS DECIMAL(6, 5))), CAST(-0.0001 AS DECIMAL(4, 4)), CAST(2.49999 AS DECIMAL(6, 5)), CAST(1234567890123456 AS DECIMAL(16, 0))"
	if got := transpileOne(t, "postgres", "duckdb", sql); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	if got := transpileOne(t, "postgres", "duckdb", "SELECT 12345678901234567e0::numeric"); got != "SELECT CAST('12345678901234567e0' AS DECIMAL(17, 0))" {
		t.Errorf("unexpected exponent cast: %s", got)
	}
	for _, query := range []string{"SELECT x::numeric", "SELECT 123456789012345678901234567890123456789::numeric"} {
		e, err := MustDialect("postgres").ParseOne(query, nil)
		if err != nil {
			t.Fatal(err)
		}
		g := MustDialect("duckdb").NewGenerator(nil)
		if _, err := g.Generate(e, true); err != nil || len(g.Warnings()) != 1 {
			t.Errorf("%s: warnings %v, error %v", query, g.Warnings(), err)
		}
	}
}
