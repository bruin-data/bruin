// Package unittest builds the SQL that runs a Bruin unit test against either
// the asset's configured warehouse connection or a local in-memory DuckDB
// instance. The tables the asset reads are replaced by inline fixture CTEs so
// the test runs as a single read-only SELECT with no DDL and no artifacts.
package unittest

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// Rewriter is the subset of the SQL parser the unit-test query builders need.
// *sqlparser.SQLParser satisfies it.
type Rewriter interface {
	ExtractSelect(sql string, dialect string) (string, error)
	UsedTables(sql string, dialect string) ([]string, error)
	RenameTables(sql string, dialect string, mapping map[string]string) (string, error)
	PrependCTEs(sql string, dialect string, ctes []sqlparser.CTE) (string, error)
	SelectFromCTE(sql string, dialect string, cteName string) (string, error)
	FreezeTime(sql string, dialect string, executionTime string) (string, error)
	FreezeTimeForDuckDB(sql string, executionTime string) (string, error)
	TranspileStrict(sql string, sourceDialect string, targetDialect string) (string, error)
}

// fixtureCTE is the CTE that replaces one table the query reads: ref is the
// table name as written in the query (the rewrite target), body is the SELECT
// the CTE evaluates to (fixture rows, or a typed empty stub).
type fixtureCTE struct {
	ref  string
	body string
}

// BuildWarehouseQuery rewrites an asset's rendered SQL into a single read-only
// SELECT that reads from inline fixture CTEs instead of real tables, so a unit
// test can run on the configured warehouse with no DDL and no artifacts.
func BuildWarehouseQuery(p Rewriter, dialect, renderedSQL string, test pipeline.UnitTest, schemas map[string][]pipeline.Column) (string, error) {
	injected, err := buildInjected(p, dialect, renderedSQL, test, schemas)
	if err != nil {
		return "", err
	}
	if test.ExecutionTime == "" {
		return injected, nil
	}
	frozen, err := p.FreezeTime(injected, dialect, test.ExecutionTime)
	if err != nil {
		return "", fmt.Errorf("failed to freeze execution_time: %w", err)
	}
	return frozen, nil
}

// BuildDuckDBQuery rewrites an asset's rendered SQL (written in its source
// dialect) into a single read-only DuckDB SELECT with inline fixture CTEs so
// the unit test runs locally in DuckDB with no warehouse connection.
func BuildDuckDBQuery(p Rewriter, dialect, renderedSQL string, test pipeline.UnitTest, schemas map[string][]pipeline.Column) (string, error) {
	injected, err := buildInjected(p, dialect, renderedSQL, test, schemas)
	if err != nil {
		return "", err
	}
	if !strings.EqualFold(strings.TrimSpace(dialect), "duckdb") {
		injected, err = p.TranspileStrict(injected, dialect, "duckdb")
		if err != nil {
			return "", fmt.Errorf("failed to transpile %s query to duckdb: %w", dialect, err)
		}
	}
	if test.ExecutionTime == "" {
		return injected, nil
	}
	execTime := test.ExecutionTime
	if t, ok := ParseExecutionTimeUTC(execTime); ok {
		execTime = t.Format("2006-01-02 15:04:05.999999")
	}
	frozen, err := p.FreezeTimeForDuckDB(injected, execTime)
	if err != nil {
		return "", fmt.Errorf("failed to freeze execution_time: %w", err)
	}
	return frozen, nil
}

// ParseExecutionTimeUTC parses a unit test execution_time string and returns it
// normalized to UTC, so Jinja macros and frozen SQL clock functions share the
// exact same UTC instant and calendar date.
func ParseExecutionTimeUTC(raw string) (time.Time, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04Z07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04Z07:00",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// buildInjected produces the single read-only SELECT that reads from inline
// fixture CTEs instead of real tables (no DDL, no artifacts), shared by the
// final-output and CTE-level builders.
func buildInjected(p Rewriter, dialect, renderedSQL string, test pipeline.UnitTest, schemas map[string][]pipeline.Column) (string, error) {
	// Reduce the asset to the SELECT that produces its rows: a materialization:
	// none asset can be full DDL (CREATE OR REPLACE VIEW … AS SELECT, CTAS,
	// INSERT … SELECT), and a unit test exercises only the inner SELECT. This
	// also keeps the test read-only: the CREATE/INSERT never reaches the target.
	renderedSQL, err := p.ExtractSelect(renderedSQL, dialect)
	if err != nil {
		return "", fmt.Errorf("cannot unit test this asset: %w", err)
	}

	used, err := p.UsedTables(renderedSQL, dialect)
	if err != nil {
		return "", fmt.Errorf("failed to determine the tables the query reads: %w", err)
	}

	normalizedSchemas := make(map[string][]pipeline.Column, len(schemas))
	for name, cols := range schemas {
		normalizedSchemas[normalizeName(name)] = cols
	}

	// Fixture bodies for the mocked inputs, keyed by normalized name so a mock
	// matches the read it stands in for regardless of case or quoting.
	mockedBodies := make(map[string]string, len(test.Inputs))
	for _, in := range test.Inputs {
		body, err := fixtureSelect(in, normalizedSchemas[normalizeName(in.Asset)], dialect)
		if err != nil {
			return "", err
		}
		mockedBodies[normalizeName(in.Asset)] = body
	}

	// Each table the query reads maps to the fixture CTE that replaces it. The
	// map is keyed by the normalized read name, but ref is the name exactly as
	// the query wrote it (from used): RenameTables matches case-sensitively, so a
	// mock declared as analytics.Orders must still rewrite a FROM analytics.orders.
	fixtures := make(map[string]fixtureCTE)
	for _, t := range used {
		key := normalizeName(t)
		if _, ok := fixtures[key]; ok {
			continue // a table can be read more than once
		}
		if body, ok := mockedBodies[key]; ok {
			fixtures[key] = fixtureCTE{ref: t, body: body}
			continue
		}
		cols, ok := normalizedSchemas[key]
		if !ok {
			return "", fmt.Errorf("the query reads %q which is not mocked and declares no columns; unit tests must substitute every read, so mock it in the test or add columns: to its asset", t)
		}
		body, err := emptySelect(cols)
		if err != nil {
			return "", fmt.Errorf("cannot stub %q: %w", t, err)
		}
		fixtures[key] = fixtureCTE{ref: t, body: body}
	}

	if len(fixtures) == 0 {
		return renderedSQL, nil // nothing the query reads needs substituting
	}

	// Build the rename mapping and CTE list in a deterministic order.
	keys := make([]string, 0, len(fixtures))
	for key := range fixtures {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	mapping := make(map[string]string, len(fixtures))
	ctes := make([]sqlparser.CTE, 0, len(fixtures))
	for _, key := range keys {
		f := fixtures[key]
		name := cteName(f.ref)
		mapping[f.ref] = name
		ctes = append(ctes, sqlparser.CTE{Name: name, Query: f.body})
	}

	rewritten, err := p.RenameTables(renderedSQL, dialect, mapping)
	if err != nil {
		return "", fmt.Errorf("failed to point the query at the fixture CTEs: %w", err)
	}
	return p.PrependCTEs(rewritten, dialect, ctes)
}

// fixtureSelect builds the CTE body for a mocked input, written in the asset's
// source dialect: each row is a SELECT and they are combined with UNION ALL. The
// first SELECT carries the column names; a UNION ALL takes its column names from
// that first branch, so later rows are positional. Declared columns are wrapped
// in a CAST on every row, because DuckDB's UNION ALL widens mixed branch types
// (such as DATE and VARCHAR) to VARCHAR. This shape avoids the
// `VALUES … AS t(cols)` table-alias form, which BigQuery rejects.
//
// BigQuery cannot CAST a string to JSON, so declared JSON columns are built
// with PARSE_JSON on every row there.
func fixtureSelect(input pipeline.UnitTestInput, schema []pipeline.Column, dialect string) (string, error) {
	if len(input.Rows) == 0 {
		return "", fmt.Errorf("input %q has no rows", input.Asset)
	}
	cols := collectColumns(input.Rows)
	declared := declaredTypes(schema)
	preserveTZ := make(map[string]bool, len(cols))
	for _, c := range cols {
		preserveTZ[c] = preservesFixtureTimezone(dialect, declared[c])
	}

	// Column identifiers are emitted unquoted so they case-fold the same way the
	// asset query's (conventionally unquoted) references do. Quoting would pin a
	// case and break, for example, Snowflake folding unquoted refs to upper case.
	selects := make([]string, len(input.Rows))
	for i, row := range input.Rows {
		exprs := make([]string, len(cols))
		for j, c := range cols {
			var expr string
			if row[c] != nil && isBigQueryJSON(dialect, declared[c]) {
				expr = "PARSE_JSON(" + bigQueryStringLiteral(jsonText(row[c])) + ")"
			} else {
				expr = sqlLiteral(row[c], preserveTZ[c])
				if declared[c] != "" {
					expr = fmt.Sprintf("CAST(%s AS %s)", expr, declared[c])
				}
			}
			if i == 0 {
				expr += " AS " + c
			}
			exprs[j] = expr
		}
		selects[i] = "SELECT " + strings.Join(exprs, ", ")
	}

	return strings.Join(selects, " UNION ALL "), nil
}

// emptySelect builds the CTE body for an unmocked read: a typed, zero-row
// SELECT, so the query binds but the upstream contributes nothing.
func emptySelect(schema []pipeline.Column) (string, error) {
	proj := make([]string, 0, len(schema))
	seen := make(map[string]struct{}, len(schema))
	for _, c := range schema {
		if c.Name == "" {
			continue
		}
		if _, dup := seen[c.Name]; dup {
			continue
		}
		seen[c.Name] = struct{}{}
		typ := strings.TrimSpace(c.Type)
		if typ == "" {
			typ = "VARCHAR"
		}
		proj = append(proj, fmt.Sprintf("CAST(NULL AS %s) AS %s", typ, c.Name))
	}
	if len(proj) == 0 {
		return "", errors.New("no usable columns")
	}
	// Typed columns, zero rows: wrap the typed projection in a subquery so the
	// WHERE has a FROM source on every dialect (a bare SELECT … WHERE is not
	// portable), and alias it since Postgres requires a subquery alias.
	return fmt.Sprintf("SELECT * FROM (SELECT %s) AS t WHERE 1 = 0", strings.Join(proj, ", ")), nil
}

// cteName derives a single, valid CTE identifier from a (possibly qualified)
// asset name. The prefix avoids collisions with real identifiers.
func cteName(asset string) string {
	var b strings.Builder
	b.WriteString("__bruin_ut_")
	for _, r := range asset {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

func declaredTypes(schema []pipeline.Column) map[string]string {
	out := make(map[string]string, len(schema))
	for _, c := range schema {
		if c.Name == "" {
			continue
		}
		if typ := strings.TrimSpace(c.Type); typ != "" {
			out[c.Name] = typ
		}
	}
	return out
}

func isBigQueryJSON(dialect, typ string) bool {
	return dialect == "bigquery" && strings.EqualFold(typ, "JSON")
}

// jsonText renders a fixture value for a JSON column: a string is taken as JSON
// text already, and anything else (an object, list, number, or boolean) is
// marshaled, so a scalar becomes PARSE_JSON('1') rather than PARSE_JSON(1).
func jsonText(v interface{}) string {
	if s, ok := v.(string); ok {
		return s
	}
	if b, err := json.Marshal(v); err == nil {
		return string(b)
	}
	return fmt.Sprintf("%v", v)
}

// bigQueryStringLiteral quotes s for BigQuery, which treats a backslash in a
// quoted string as an escape: JSON's \" must reach PARSE_JSON intact.
func bigQueryStringLiteral(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return "'" + strings.ReplaceAll(s, "'", `\'`) + "'"
}

func collectColumns(rows []map[string]interface{}) []string {
	set := make(map[string]struct{})
	for _, row := range rows {
		for k := range row {
			set[k] = struct{}{}
		}
	}
	cols := make([]string, 0, len(set))
	for k := range set {
		cols = append(cols, k)
	}
	sort.Strings(cols)
	return cols
}

func normalizeName(s string) string {
	return strings.ToLower(strings.ReplaceAll(s, `"`, ""))
}

// sqlLiteral renders a fixture value as a SQL literal.
func sqlLiteral(v interface{}, preserveTZ bool) string {
	switch val := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if val {
			return "TRUE"
		}
		return "FALSE"
	case int:
		return strconv.Itoa(val)
	case int32:
		return strconv.FormatInt(int64(val), 10)
	case int64:
		return strconv.FormatInt(val, 10)
	case uint:
		return strconv.FormatUint(uint64(val), 10)
	case uint32:
		return strconv.FormatUint(uint64(val), 10)
	case uint64:
		return strconv.FormatUint(val, 10)
	case float32:
		return floatLiteral(float64(val))
	case float64:
		return floatLiteral(val)
	case time.Time:
		return quoteStringLiteral(formatTimeLiteral(val))
	case pipeline.FixtureTimestamp:
		if val.HasTimezone() && preserveTZ {
			return quoteStringLiteral(val.Format(time.RFC3339Nano))
		}
		return quoteStringLiteral(formatTimeLiteral(val.Time))
	case string:
		return quoteStringLiteral(val)
	case map[string]interface{}, []interface{}:
		// Nested YAML (an object or a list) is written as JSON text, so it can
		// fill a JSON column instead of rendering in Go's map syntax.
		if b, err := json.Marshal(val); err == nil {
			return quoteStringLiteral(string(b))
		}
		return quoteStringLiteral(fmt.Sprintf("%v", val))
	default:
		return quoteStringLiteral(fmt.Sprintf("%v", val))
	}
}

func floatLiteral(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return quoteStringLiteral(strconv.FormatFloat(f, 'g', -1, 64))
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func formatTimeLiteral(t time.Time) string {
	if t.Hour() == 0 && t.Minute() == 0 && t.Second() == 0 && t.Nanosecond() == 0 {
		return t.Format("2006-01-02")
	}
	return t.Format("2006-01-02 15:04:05")
}

func quoteStringLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// preservesFixtureTimezone reports whether a fixture timestamp's UTC offset must
// be kept: when the column's declared type, read in the asset's dialect, becomes
// DuckDB TIMESTAMPTZ (such as Snowflake TIMESTAMP_TZ/LTZ, T-SQL DATETIMEOFFSET,
// or BigQuery and Spark TIMESTAMP), or when a DuckDB asset declares no type and
// leaves the interpretation to the query. Other columns get the wall-clock time.
func preservesFixtureTimezone(dialect, typ string) bool {
	if typ == "" {
		return dialect == "duckdb"
	}
	return sqlengine.IsTimestampTZType(dialect, typ)
}
