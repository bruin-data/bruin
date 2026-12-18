package sqlengine

import "testing"

func TestDateFirstAssumption(t *testing.T) {
	t.Parallel()
	e, err := MustDialect("tsql").ParseOne("SELECT DATEPART(dw, d)", nil)
	if err != nil {
		t.Fatal(err)
	}
	level := ErrorLevelRaise
	for _, name := range []string{"synapse", "fabric"} {
		d := MustDialect(name)
		native, err := d.ParseOne("SELECT DATEPART(dw, d)", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.Generate(native, &GenerateOptions{UnsupportedLevel: &level}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := MustDialect("duckdb").Generate(e, &GenerateOptions{UnsupportedLevel: &level}); err == nil {
		t.Error("strict generation must not assume Sunday is the first day")
	}
}

// TestDayOfWeekNumbering checks DAYOFWEEK between dialects that count Sunday as 1 (MySQL, Spark,
// BigQuery, T-SQL) and as 0 (DuckDB, Snowflake, Postgres, Trino's DAY_OF_WEEK % 7).
func TestDayOfWeekNumbering(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"clickhouse", "duckdb", "SELECT toDayOfWeek(d), toDayOfWeek(d, 0), toDayOfWeek(d, 1)", "SELECT ISODOW(d), ISODOW(d), (ISODOW(d) - 1)"},
		{"clickhouse", "duckdb", "SELECT toDayOfWeek(d, 2), toDayOfWeek(d, 3)", "SELECT DAYOFWEEK(d), (DAYOFWEEK(d) + 1)"},
		// Sunday is 1 in the source.
		{"mysql", "duckdb", "SELECT DAYOFWEEK(d)", "SELECT (DAYOFWEEK(CAST(d AS DATE)) + 1)"},
		{"mysql", "postgres", "SELECT DAYOFWEEK(d)", "SELECT (EXTRACT(DOW FROM CAST(d AS DATE)) + 1)"},
		{"mysql", "redshift", "SELECT DAYOFWEEK(d)", "SELECT (EXTRACT(DOW FROM CAST(d AS DATE)) + 1)"},
		{"mysql", "snowflake", "SELECT DAYOFWEEK(d)", "SELECT (DAYOFWEEK(TO_DATE(d)) + 1)"},
		{"mysql", "tsql", "SELECT DAYOFWEEK(d)", "SELECT ((DATEPART(WEEKDAY, CAST(d AS DATE)) + @@DATEFIRST - 1) % 7 + 1)"},
		{"mysql", "trino", "SELECT DAYOFWEEK(d)", "SELECT ((DAY_OF_WEEK(CAST(CAST(d AS TIMESTAMP) AS DATE)) % 7) + 1)"},
		{"mysql", "clickhouse", "SELECT DAYOFWEEK(d)", "SELECT toDayOfWeek(CAST(d AS Nullable(DATE)), 3)"},
		{"spark", "duckdb", "SELECT DAYOFWEEK(d)", "SELECT (DAYOFWEEK(CAST(d AS DATE)) + 1)"},
		{"spark", "bigquery", "SELECT DAYOFWEEK(d)", "SELECT EXTRACT(DAYOFWEEK FROM CAST(d AS DATE))"},
		// Sunday is 0 in the source.
		{"snowflake", "mysql", "SELECT DAYOFWEEK(d)", "SELECT (DAYOFWEEK(d) - 1)"},
		{"snowflake", "duckdb", "SELECT DAYOFWEEK(d)", "SELECT DAYOFWEEK(d)"},
		{"snowflake", "postgres", "SELECT DAYOFWEEK(d)", "SELECT EXTRACT(DOW FROM d)"},
		{"snowflake", "postgres", "SELECT DAYOFWEEK('2024-03-03'), DAYOFWEEK(CAST(s AS VARCHAR))", "SELECT EXTRACT(DOW FROM CAST('2024-03-03' AS DATE)), EXTRACT(DOW FROM CAST(CAST(s AS VARCHAR) AS DATE))"},
		{"snowflake", "bigquery", "SELECT DAYOFWEEK(d)", "SELECT (EXTRACT(DAYOFWEEK FROM d) - 1)"},
		{"snowflake", "trino", "SELECT DAYOFWEEK(d)", "SELECT (DAY_OF_WEEK(d) % 7)"},
		{"duckdb", "spark", "SELECT DAYOFWEEK(d), WEEKDAY(d)", "SELECT (DAYOFWEEK(d) - 1), (DAYOFWEEK(d) - 1)"},
		{"duckdb", "tsql", "SELECT DAYOFWEEK(d)", "SELECT ((DATEPART(WEEKDAY, d) + @@DATEFIRST - 1) % 7)"},
		{"duckdb", "clickhouse", "SELECT DAYOFWEEK(d)", "SELECT toDayOfWeek(d, 2)"},
		// The shift is parenthesized inside a larger expression.
		{"mysql", "duckdb", "SELECT DAYOFWEEK(d) * 2", "SELECT (DAYOFWEEK(CAST(d AS DATE)) + 1) * 2"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
	// Round trips keep the native function.
	for _, c := range []struct{ dialect, sql string }{
		{"mysql", "SELECT DAYOFWEEK(d)"},
		{"spark", "SELECT DAYOFWEEK(d)"},
		{"snowflake", "SELECT DAYOFWEEK(d)"},
		{"duckdb", "SELECT DAYOFWEEK(d)"},
		{"tsql", "SELECT DATEPART(WEEKDAY, d)"},
	} {
		if got := transpileOne(t, c.dialect, c.dialect, c.sql); got != c.sql {
			t.Errorf("[%s round trip] got %s, want %s", c.dialect, got, c.sql)
		}
	}
}

// TestDayOfWeekExtract checks the day of the week read through EXTRACT, DATE_PART and DATEPART,
// whose numbering differs by dialect: BigQuery, T-SQL and Spark count Sunday as 1, Postgres,
// Redshift, DuckDB and Snowflake as 0, and Trino's DOW and the ISO parts count Monday as 1 and
// Sunday as 7.
func TestDayOfWeekExtract(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		// Sunday is 1 in the source.
		{"bigquery", "duckdb", "SELECT EXTRACT(DAYOFWEEK FROM d)", "SELECT (DAYOFWEEK(d) + 1)"},
		{"bigquery", "postgres", "SELECT EXTRACT(DAYOFWEEK FROM d)", "SELECT (EXTRACT(DOW FROM d) + 1)"},
		{"bigquery", "tsql", "SELECT EXTRACT(DAYOFWEEK FROM d)", "SELECT ((DATEPART(WEEKDAY, d) + @@DATEFIRST - 1) % 7 + 1)"},
		{"bigquery", "spark", "SELECT EXTRACT(DAYOFWEEK FROM d)", "SELECT EXTRACT(DAYOFWEEK FROM d)"},
		{"tsql", "postgres", "SELECT DATEPART(dw, d)", "SELECT (EXTRACT(DOW FROM d) + 1)"},
		{"tsql", "snowflake", "SELECT DATEPART(WEEKDAY, d)", "SELECT (DAYOFWEEK(d) + 1)"},
		// Spark's DOW is not a part BigQuery or T-SQL accept, so it is not kept.
		{"spark", "bigquery", "SELECT EXTRACT(DOW FROM d)", "SELECT EXTRACT(DAYOFWEEK FROM d)"},
		{"spark", "tsql", "SELECT EXTRACT(DOW FROM d)", "SELECT ((DATEPART(WEEKDAY, d) + @@DATEFIRST - 1) % 7 + 1)"},
		{"spark", "duckdb", "SELECT EXTRACT(DOW FROM d)", "SELECT (DAYOFWEEK(d) + 1)"},
		// Sunday is 0 in the source.
		{"postgres", "mysql", "SELECT EXTRACT(DOW FROM d)", "SELECT (DAYOFWEEK(d) - 1)"},
		{"postgres", "bigquery", "SELECT EXTRACT(DOW FROM d)", "SELECT (EXTRACT(DAYOFWEEK FROM d) - 1)"},
		{"postgres", "duckdb", "SELECT EXTRACT(DOW FROM d)", "SELECT EXTRACT(DAYOFWEEK FROM d)"},
		{"postgres", "tsql", "SELECT DATE_PART('dow', d)", "SELECT ((DATEPART(WEEKDAY, d) + @@DATEFIRST - 1) % 7)"},
		{"snowflake", "postgres", "SELECT DATE_PART(DAYOFWEEK, d)", "SELECT EXTRACT(DOW FROM d)"},
		{"snowflake", "mysql", "SELECT DATE_PART(DAYOFWEEK, d)", "SELECT (DAYOFWEEK(d) - 1)"},
		{"redshift", "spark", "SELECT EXTRACT(DOW FROM d)", "SELECT (DAYOFWEEK(d) - 1)"},
		// DuckDB's and Spark's DATE_PART read a weekday part as EXTRACT does; other parts stay.
		{"duckdb", "spark", "SELECT DATE_PART('dow', d), DATE_PART('isodow', d), DATE_PART('year', d)", "SELECT (DAYOFWEEK(d) - 1), ((DAYOFWEEK(d) + 5) % 7 + 1), DATE_PART('year', d)"},
		{"spark", "duckdb", "SELECT DATE_PART('dow', d), DATE_PART('DAYOFWEEK_ISO', d), DATE_PART('YEAR', d)", "SELECT (DAYOFWEEK(d) + 1), ISODOW(d), DATE_PART('YEAR', d)"},
		{"databricks", "postgres", "SELECT DATE_PART('dow', d)", "SELECT (EXTRACT(DOW FROM d) + 1)"},
		// The ISO day.
		{"trino", "postgres", "SELECT EXTRACT(DOW FROM d)", "SELECT EXTRACT(ISODOW FROM d)"},
		{"trino", "duckdb", "SELECT EXTRACT(DOW FROM d)", "SELECT ISODOW(d)"},
		{"duckdb", "snowflake", "SELECT EXTRACT(ISODOW FROM d)", "SELECT DAYOFWEEKISO(d)"},
		{"duckdb", "bigquery", "SELECT EXTRACT(ISODOW FROM d)", "SELECT (MOD(EXTRACT(DAYOFWEEK FROM d) + 5, 7) + 1)"},
		{"duckdb", "mysql", "SELECT EXTRACT(ISODOW FROM d)", "SELECT ((DAYOFWEEK(d) + 5) % 7 + 1)"},
		{"duckdb", "tsql", "SELECT EXTRACT(ISODOW FROM d)", "SELECT ((DATEPART(WEEKDAY, d) + @@DATEFIRST - 2) % 7 + 1)"},
		{"duckdb", "redshift", "SELECT EXTRACT(ISODOW FROM d)", "SELECT ((EXTRACT(DOW FROM d) + 6) % 7 + 1)"},
		{"snowflake", "postgres", "SELECT EXTRACT(DAYOFWEEKISO FROM d)", "SELECT EXTRACT(ISODOW FROM d)"},
		{"spark", "trino", "SELECT EXTRACT(DAYOFWEEK_ISO FROM d)", "SELECT DAY_OF_WEEK(d)"},
		// Spark's DAYOFWEEK counts Sunday as 1, so Sunday is ISO day (1 + 5) % 7 + 1 = 7.
		{"trino", "spark", "SELECT DAY_OF_WEEK(d)", "SELECT ((DAYOFWEEK(d) + 5) % 7 + 1)"},
		{"postgres", "spark", "SELECT EXTRACT(ISODOW FROM d)", "SELECT ((DAYOFWEEK(d) + 5) % 7 + 1)"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
	// Round trips keep the dialect's own syntax.
	for _, c := range []struct{ dialect, sql string }{
		{"bigquery", "SELECT EXTRACT(DAYOFWEEK FROM d)"},
		{"postgres", "SELECT EXTRACT(DOW FROM d), EXTRACT(ISODOW FROM d)"},
		{"redshift", "SELECT EXTRACT(DOW FROM d)"},
		{"duckdb", "SELECT EXTRACT(ISODOW FROM d), ISODOW(d), DAYOFWEEK(d)"},
		{"snowflake", "SELECT DATE_PART(DAYOFWEEK, d), DATE_PART(DAYOFWEEKISO, d), DAYOFWEEK(d)"},
		{"trino", "SELECT EXTRACT(DOW FROM d), DAY_OF_WEEK(d)"},
		{"spark", "SELECT EXTRACT(DOW FROM d), EXTRACT(DAYOFWEEK_ISO FROM d)"},
		{"tsql", "SELECT DATEPART(WEEKDAY, d)"},
	} {
		if got := transpileOne(t, c.dialect, c.dialect, c.sql); got != c.sql {
			t.Errorf("[%s round trip] got %s, want %s", c.dialect, got, c.sql)
		}
	}
}
