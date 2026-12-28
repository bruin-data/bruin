package sqlengine

import (
	"slices"
	"testing"
)

func TestTimeFormatLiterals(t *testing.T) {
	t.Parallel()
	pg := `SELECT TO_CHAR(ts, 'YYYY-MM-DD"T"HH24:MI:SS "YYYY"')`
	duck := `SELECT STRFTIME(ts, '%Y-%m-%dT%H:%M:%S YYYY')`
	for _, c := range []struct{ read, write, sql, want string }{
		{"duckdb", "postgres", duck, pg},
		{"postgres", "duckdb", pg, duck},
		{"postgres", "duckdb", `SELECT TO_CHAR(ts, 'Mon YYYY Dy')`, `SELECT STRFTIME(ts, '%b %Y %a')`},
		{"redshift", "duckdb", `SELECT TO_CHAR(ts, 'MON "label"')`, `SELECT STRFTIME(ts, '%b label')`},
		{"postgres", "postgres", pg, pg},
		{"postgres", "oracle", pg, pg},
		{"postgres", "oracle", `SELECT TO_CHAR(ts, 'SS.MS "MS"')`, `SELECT TO_CHAR(ts, 'SS.FF3 "MS"')`},
		{"postgres", "oracle", `SELECT TO_CHAR(ts, 'WW SS.MS "week"')`, `SELECT TO_CHAR(ts, 'WW SS.FF3 "week"')`},
	} {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
}

// TestClickHouseTimeFormatTranspile checks ClickHouse's own format codes: %i is the minute, %M the
// month name and %W the weekday name, where strftime uses %M, %B and %A.
func TestClickHouseTimeFormatTranspile(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"clickhouse", "duckdb", "SELECT formatDateTime(ts, '%Y-%m-%d %H:%i:%S')", "SELECT STRFTIME(ts, '%Y-%m-%d %H:%M:%S')"},
		{"clickhouse", "duckdb", "SELECT formatDateTime(ts, '%Y-%m-%d %H:%i:%s %%s')", "SELECT STRFTIME(ts, '%Y-%m-%d %H:%M:%S %%s')"},
		{"clickhouse", "duckdb", "SELECT formatDateTime(ts, '%M %W %%')", "SELECT STRFTIME(ts, '%B %A %%')"},
		{"clickhouse", "bigquery", "SELECT formatDateTime(ts, '%H:%i')", "SELECT FORMAT_DATE('%H:%M', ts)"},
		{"duckdb", "clickhouse", "SELECT STRFTIME(ts, '%H:%M %B %A')", "SELECT formatDateTime(ts, '%H:%i %M %W')"},
		{"clickhouse", "clickhouse", "SELECT formatDateTime(ts, '%H:%i %M %W')", "SELECT formatDateTime(ts, '%H:%i %M %W')"},
		{"clickhouse", "clickhouse", "SELECT parseDateTime(s, '%Y-%m-%d %H:%i:%s')", "SELECT parseDateTime(s, '%Y-%m-%d %H:%i:%s')"},
		// A format that is not a string literal is not mapped either way.
		{"clickhouse", "clickhouse", "SELECT parseDateTime(s, ('%M %d %Y')), parseDateTime(s, f)", "SELECT parseDateTime(s, ('%M %d %Y')), parseDateTime(s, f)"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
}

// TestTrinoFormatDatetimeTranspile checks FORMAT_DATETIME, whose format uses Joda fields where
// DATE_FORMAT uses MySQL codes. A format with a field other dialects can't write stays as is.
func TestTrinoFormatDatetimeTranspile(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd HH:mm:ss')", "SELECT STRFTIME(ts, '%Y-%m-%d %H:%M:%S')"},
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'EEE, dd MMM yy hh:mm a')", "SELECT STRFTIME(ts, '%a, %d %b %y %I:%M %p')"},
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'EEEE MMMM DDD')", "SELECT STRFTIME(ts, '%A %B %j')"},
		{"trino", "bigquery", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd hh:mm a')", "SELECT FORMAT_DATE('%F %I:%M %p', ts)"},
		{"presto", "duckdb", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd')", "SELECT STRFTIME(ts, '%Y-%m-%d')"},
		{"trino", "postgres", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd HH:mm')", "SELECT TO_CHAR(ts, 'YYYY-MM-DD HH24:MI')"},
		{"trino", "snowflake", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd')", "SELECT TO_CHAR(ts, 'yyyy-mm-DD')"},
		// Quoted text, a field with no mapping, a format that is not a literal, and a third argument.
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd''T''HH')", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd''T''HH')"},
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'yyyy ZZ'), FORMAT_DATETIME(ts, 'MMMM d'), FORMAT_DATETIME(ts, 'y')", "SELECT FORMAT_DATETIME(ts, 'yyyy ZZ'), FORMAT_DATETIME(ts, 'MMMM d'), FORMAT_DATETIME(ts, 'y')"},
		{"trino", "bigquery", "SELECT FORMAT_DATETIME(ts, 'h:mm a'), FORMAT_DATETIME(ts, 'M/dd')", "SELECT FORMAT_DATETIME(ts, 'h:mm a'), FORMAT_DATETIME(ts, 'M/dd')"},
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'HH:mm:ss.SSS'), FORMAT_DATETIME(ts, f)", "SELECT FORMAT_DATETIME(ts, 'HH:mm:ss.SSS'), FORMAT_DATETIME(ts, f)"},
		// Trino keeps FORMAT_DATETIME and its Joda fields; DATE_FORMAT stays DATE_FORMAT.
		{"trino", "trino", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd h:mm a'), DATE_FORMAT(ts, '%Y-%m-%d')", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd h:mm a'), DATE_FORMAT(ts, '%Y-%m-%d')"},
		{"duckdb", "trino", "SELECT STRFTIME(ts, '%Y-%m-%d')", "SELECT DATE_FORMAT(ts, '%Y-%m-%d')"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
}

// TestMillisecondFormatTranspile checks three-digit fractional seconds across format strings:
// Spark's SSS, Postgres's MS, Oracle's FF3, T-SQL's fff, BigQuery's %E3S and DuckDB's %g.
func TestMillisecondFormatTranspile(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"databricks", "duckdb", "SELECT DATE_FORMAT(ts, 'yyyy-MM-dd HH:mm:ss.SSS')", "SELECT STRFTIME(CAST(ts AS TIMESTAMP), '%Y-%m-%d %H:%M:%S.%g')"},
		{"databricks", "duckdb", "SELECT TO_TIMESTAMP(s, 'HH:mm:ss.SSS')", "SELECT STRPTIME(s, '%H:%M:%S.%g')"},
		{"spark", "duckdb", "SELECT DATE_FORMAT(ts, 'HH:mm:ss.SSSSSS')", "SELECT STRFTIME(CAST(ts AS TIMESTAMP), '%H:%M:%S.%f')"},
		{"hive", "duckdb", "SELECT DATE_FORMAT(ts, 'ss.SSS')", "SELECT STRFTIME(CAST(ts AS TIMESTAMP), '%S.%g')"},
		{"databricks", "postgres", "SELECT DATE_FORMAT(ts, 'HH:mm:ss.SSS')", "SELECT TO_CHAR(CAST(ts AS TIMESTAMP), 'HH24:MI:SS.MS')"},
		{"databricks", "redshift", "SELECT DATE_FORMAT(ts, 'HH:mm:ss.SSS')", "SELECT TO_CHAR(CAST(ts AS TIMESTAMP), 'HH24:MI:SS.MS')"},
		{"databricks", "oracle", "SELECT TO_TIMESTAMP(s, 'HH:mm:ss.SSS')", "SELECT TO_TIMESTAMP(s, 'HH24:MI:SS.FF3')"},
		{"databricks", "snowflake", "SELECT DATE_FORMAT(ts, 'HH:mm:ss.SSS')", "SELECT TO_CHAR(CAST(ts AS TIMESTAMP), 'hh24:mi:ss.ff3')"},
		{"databricks", "tsql", "SELECT DATE_FORMAT(ts, 'HH:mm:ss.SSS')", "SELECT FORMAT(CAST(ts AS DATETIME2), 'HH:mm:ss.fff')"},
		{"databricks", "bigquery", "SELECT DATE_FORMAT(ts, 'HH:mm:ss.SSS')", "SELECT FORMAT_DATE('%H:%M:%E3S', CAST(ts AS DATETIME))"},
		{"databricks", "bigquery", "SELECT DATE_FORMAT(ts, 'ss.SSS')", "SELECT FORMAT_DATE('%E3S', CAST(ts AS DATETIME))"},
		{"postgres", "duckdb", "SELECT TO_CHAR(ts, 'HH24:MI:SS.MS')", "SELECT STRFTIME(ts, '%H:%M:%S.%g')"},
		{"duckdb", "postgres", "SELECT STRFTIME(ts, '%S.%g')", "SELECT TO_CHAR(ts, 'SS.MS')"},
		{"duckdb", "duckdb", "SELECT STRFTIME(ts, '%S.%g %%g')", "SELECT STRFTIME(ts, '%S.%g %%g')"},
		{"postgres", "duckdb", "SELECT TO_CHAR(ts, 'HH24:mi:ss.ms')", "SELECT STRFTIME(ts, '%H:%M:%S.%g')"},
		{"bigquery", "duckdb", "SELECT FORMAT_TIMESTAMP('%H:%M:%E3S', ts)", "SELECT STRFTIME(CAST(ts AS TIMESTAMP), '%H:%M:%S.%g')"},
		{"tsql", "duckdb", "SELECT FORMAT(ts, 'HH:mm:ss.fff')", "SELECT STRFTIME(ts, '%H:%M:%S.%g')"},
		{"duckdb", "databricks", "SELECT STRFTIME(ts, '%S.%f')", "SELECT DATE_FORMAT(ts, 'ss.SSSSSS')"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
	for _, c := range []struct{ dialect, sql string }{
		{"databricks", "SELECT DATE_FORMAT(ts, 'HH:mm:ss.SSS')"},
		{"postgres", "SELECT TO_CHAR(ts, 'HH24:MI:SS.MS')"},
		{"oracle", "SELECT TO_CHAR(ts, 'HH24:MI:SS.FF3')"},
		{"tsql", "SELECT FORMAT(ts, 'HH:mm:ss.fff')"},
		{"bigquery", "SELECT FORMAT_TIMESTAMP('%H:%M:%E3S', ts)"},
	} {
		if got := transpileOne(t, c.dialect, c.dialect, c.sql); got != c.sql {
			t.Errorf("[%s round trip] got %s, want %s", c.dialect, got, c.sql)
		}
	}
}

// TestMillisecondFormatWithoutTargetToken checks that a target with no millisecond token gets
// microseconds and a warning, instead of the internal token leaking into the output.
func TestMillisecondFormatWithoutTargetToken(t *testing.T) { //nolint:paralleltest // Replaces the package Logger.
	var logged []string
	defer func(prev func(string)) { Logger = prev }(Logger)
	Logger = func(msg string) { logged = append(logged, msg) }

	cases := []struct{ write, want, warning string }{
		{"mysql", "SELECT DATE_FORMAT(CAST(ts AS DATETIME), '%T.%f')", "MySQL has no format for three fractional digits; using microseconds"},
		{"trino", "SELECT DATE_FORMAT(CAST(ts AS TIMESTAMP), '%T.%f')", "Trino has no format for three fractional digits; using microseconds"},
		// BigQuery writes fractions only right after seconds and a dot (%E3S), so a fraction
		// after a comma is reported instead of leaking the internal token.
		{"bigquery", "SELECT FORMAT_DATE('%S,%f', CAST(ts AS DATETIME))", "BigQuery has no format for three fractional digits; using microseconds"},
	}
	for _, c := range cases {
		logged = nil
		sql := "SELECT DATE_FORMAT(ts, 'HH:mm:ss.SSS')"
		if c.write == "bigquery" {
			sql = "SELECT DATE_FORMAT(ts, 'ss,SSS')"
		}
		if got := transpileOne(t, "databricks", c.write, sql); got != c.want {
			t.Errorf("[databricks -> %s] got %s, want %s", c.write, got, c.want)
		}
		if !slices.Equal(logged, []string{c.warning}) {
			t.Errorf("[databricks -> %s] warnings %q, want %q", c.write, logged, c.warning)
		}
	}
}
