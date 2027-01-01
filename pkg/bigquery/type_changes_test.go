package bigquery

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPlanTypeChangeMatchesMatrix checks the rules against the tested matrix: every table column type (23 types and
// 7 sized ones) against every query type, each cell tested end to end on BigQuery with edge values. A cell is
// [what, new column type, safe|lossy]: "=" and "no change" change nothing, "cast" converts the query's value, "ALTER"
// changes the column (a struct's new fields are added), "rebuild" rebuilds the table.
func TestPlanTypeChangeMatchesMatrix(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("testdata/type_changes_matrix.json")
	require.NoError(t, err)
	var matrix map[string][3]string
	require.NoError(t, json.Unmarshal(raw, &matrix))
	require.Len(t, matrix, 690)
	for cell, want := range matrix {
		from, to, _ := strings.Cut(cell, "||")
		ch, ok, err := PlanTypeChange("v", from, to)
		require.NoError(t, err, cell)
		switch want[0] {
		case "=", "no change":
			assert.False(t, ok, cell)
			continue
		case "cast":
			assert.Equal(t, byname.ChangeCast, ch.Action, cell)
			assert.Equal(t, want[2] == "lossy", ch.Lossy, cell)
		case "ALTER":
			if strings.HasPrefix(from, "STRUCT") {
				assert.Equal(t, byname.ChangeAddFields, ch.Action, cell)
			} else {
				assert.Equal(t, byname.ChangeAlter, ch.Action, cell)
			}
			assert.Equal(t, want[2] == "lossy", ch.Lossy, cell)
			assert.Equal(t, parseBQType(want[1]).String(), ch.To, cell)
		case "rebuild":
			assert.Equal(t, byname.ChangeRebuild, ch.Action, cell)
			assert.Equal(t, parseBQType(want[1]).String(), ch.To, cell)
		default:
			t.Fatalf("%s: unknown cell %v", cell, want)
		}
		assert.True(t, ok, cell)
	}
}

func TestParseBQType(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"INT64":                                "INT64",
		"integer":                              "INT64",
		"NUMERIC(10, 2)":                       "NUMERIC(10, 2)",
		"DECIMAL(10,2)":                        "NUMERIC(10, 2)",
		"STRING(10)":                           "STRING(10)",
		"ARRAY<STRING(10)>":                    "ARRAY<STRING(10)>",
		"RANGE<DATE>":                          "RANGE<DATE>",
		"STRUCT<a INT64, b STRING>":            "STRUCT<`a` INT64, `b` STRING>",
		"STRUCT<`a b` INT64, `c` ARRAY<DATE>>": "STRUCT<`a b` INT64, `c` ARRAY<DATE>>",
		"ARRAY<STRUCT<`a` INT64>>":             "ARRAY<STRUCT<`a` INT64>>",
	} {
		got := parseBQType(in)
		require.NotNil(t, got, in)
		assert.Equal(t, want, got.String(), in)
	}
	for _, bad := range []string{"", "ARRAY<", "NUMERIC(10,", "STRUCT<>", "INT64 extra"} {
		assert.Nil(t, parseBQType(bad), bad)
	}
}

func TestPlanTypeChangeBeyondTheMatrix(t *testing.T) {
	t.Parallel()
	tests := []struct {
		from, to string
		ok       bool
		action   byname.ChangeAction
		want     string
		lossy    bool
	}{
		{from: "NUMERIC(30, 9)", to: "INT64", ok: false},                                             // holds every INT64
		{from: "NUMERIC(20, 2)", to: "INT64", ok: true, action: byname.ChangeAlter, want: "NUMERIC"}, // 18 digits don't
		{from: "STRING(5)", to: "STRING", ok: true, action: byname.ChangeAlter, want: "STRING"},
		{from: "STRUCT<a INT64>", to: "STRUCT<a INT64, b STRING, c DATE>", ok: true, action: byname.ChangeAddFields, want: "STRUCT<`a` INT64, `b` STRING, `c` DATE>"},
		{from: "STRUCT<a INT64, b STRING, c DATE>", to: "STRUCT<a INT64, c DATE>", ok: true, action: byname.ChangeCast, want: "STRUCT<`a` INT64, `b` STRING, `c` DATE>"},
		{from: "STRUCT<a INT64, b STRING>", to: "STRUCT<b STRING, a INT64>", ok: true, action: byname.ChangeRebuild, want: "JSON"}, // order differs
		{from: "STRUCT<a INT64>", to: "STRUCT<b INT64, a INT64>", ok: true, action: byname.ChangeRebuild, want: "JSON"},            // new field first
	}
	for _, tt := range tests {
		ch, ok, err := PlanTypeChange("v", tt.from, tt.to)
		require.NoError(t, err)
		assert.Equal(t, tt.ok, ok, tt.from+" <- "+tt.to)
		if tt.ok {
			assert.Equal(t, tt.action, ch.Action, tt.from+" <- "+tt.to)
			assert.Equal(t, tt.want, ch.To, tt.from+" <- "+tt.to)
		}
	}
	_, _, err := PlanTypeChange("v", "INT64", "WHATEVER<")
	require.ErrorContains(t, err, "can't read the types of column v")
}

func TestPlanTypeChangeConverts(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		from, to string
		convert  bool
	}{
		{"INT64", "NUMERIC", false},
		{"NUMERIC(10, 2)", "INT64", false}, // the insert takes an INT64 into NUMERIC
		{"STRING(10)", "STRING", false},
		{"STRING(10)", "INT64", true},
		{"BYTES(10)", "STRING", true},
		{"INT64", "STRING", false}, // rebuilt as STRING, the query's own type
	} {
		ch, ok, err := PlanTypeChange("v", tt.from, tt.to)
		require.NoError(t, err)
		require.True(t, ok)
		assert.Equal(t, tt.convert, ch.Convert, tt.from+" <- "+tt.to)
	}
}

func TestGuardTypeChanges(t *testing.T) {
	t.Parallel()
	k := keyColumns{fixed: map[string]string{"day": "partitions the table", "id": "is in the table's primary key"}, cluster: map[string]bool{"amount": true}}
	alter := func(col, from, to string) []byname.TypeChange {
		return []byname.TypeChange{{Column: col, From: from, Query: to, To: to, Action: byname.ChangeAlter}}
	}
	require.ErrorContains(t, guardTypeChanges(alter("Day", "DATE", "TIMESTAMP"), k), "BigQuery can't change its type: the column partitions the table")
	require.ErrorContains(t, guardTypeChanges(alter("id", "INT64", "NUMERIC"), k), "the column is in the table's primary key")
	require.ErrorContains(t, guardTypeChanges(alter("amount", "INT64", "FLOAT64"), k), "BigQuery can't cluster on it as FLOAT64")
	require.NoError(t, guardTypeChanges(alter("amount", "INT64", "NUMERIC"), k), "a cluster column can become NUMERIC")
	require.NoError(t, guardTypeChanges(alter("other", "INT64", "FLOAT64"), k))
	cast := []byname.TypeChange{{Column: "day", From: "TIMESTAMP", Query: "DATE", To: "TIMESTAMP", Action: byname.ChangeCast}}
	require.NoError(t, guardTypeChanges(cast, k), "a cast leaves the table as it is")
	require.NoError(t, guardTypeChanges(alter("x", "INT64", "NUMERIC"), tableKeys(nil)))
}

func TestPlanTypeChangesValues(t *testing.T) {
	t.Parallel()
	d := &Client{}
	for _, tt := range []struct{ from, query, value string }{
		{"STRING", "INT64", "CAST(`v` AS STRING)"},
		{"STRING", "GEOGRAPHY", "ST_ASTEXT(`v`)"},
		{"STRING", "JSON", "TO_JSON_STRING(`v`)"},
		{"JSON", "NUMERIC", "TO_JSON(`v`, stringify_wide_numbers=>TRUE)"},
		{"INT64", "BOOL", "CAST(`v` AS INT64)"},
		{"TIMESTAMP", "DATE", "CAST(`v` AS TIMESTAMP)"},
		{"BYTES", "STRING", "CAST(`v` AS BYTES)"},
		{"ARRAY<STRING>", "ARRAY<DATE>", "ARRAY(SELECT CAST(x AS STRING) FROM UNNEST(`v`) AS x WITH OFFSET AS o ORDER BY o)"},
		{"ARRAY<FLOAT64>", "ARRAY<INT64>", "ARRAY(SELECT CAST(x AS FLOAT64) FROM UNNEST(`v`) AS x WITH OFFSET AS o ORDER BY o)"},
		{"STRING(10)", "INT64", "CAST(`v` AS STRING)"}, // ALTER to STRING, then the value converted
		{"INT64", "NUMERIC", ""},                       // ALTER: the insert takes the value as it is
	} {
		changes, err := d.PlanTypeChanges(t.Context(), "", []byname.TypeChange{{Column: "v", From: tt.from, Query: tt.query}})
		if err != nil {
			// the table read needs a connection; the plan before it is what's tested
			changes = planOnly(t, tt.from, tt.query)
		}
		require.Len(t, changes, 1, tt.from+" <- "+tt.query)
		assert.Equal(t, tt.value, changes[0].Value, tt.from+" <- "+tt.query)
	}
}

// planOnly is PlanTypeChanges without the table read.
func planOnly(t *testing.T, from, query string) []byname.TypeChange {
	t.Helper()
	ch, ok, err := PlanTypeChange("v", from, query)
	require.NoError(t, err)
	require.True(t, ok)
	ch.Query = query
	if ch.Action == byname.ChangeCast || ch.Convert {
		ch.Value = valueOf(ch)
	}
	return []byname.TypeChange{ch}
}

func TestConvertQuery(t *testing.T) {
	t.Parallel()
	q := "SELECT id, v FROM src -- note\n;"
	assert.Equal(t, q, ConvertQuery(q, nil))
	assert.Equal(t, q, ConvertQuery(q, []byname.TypeChange{{Column: "v", Action: byname.ChangeAlter}}), "an ALTER converts nothing")
	got := ConvertQuery(q, []byname.TypeChange{{Column: "v", Value: "CAST(`v` AS STRING)"}, {Column: "order", Value: "TO_JSON(`order`, stringify_wide_numbers=>TRUE)"}})
	assert.Equal(t, "SELECT * REPLACE (CAST(`v` AS STRING) AS `v`, TO_JSON(`order`, stringify_wide_numbers=>TRUE) AS `order`) FROM (\nSELECT id, v FROM src -- note\n)", got)
}

func TestFillFields(t *testing.T) {
	t.Parallel()
	ch := planOnly(t, "STRUCT<a INT64, b STRING, c DATE>", "STRUCT<a INT64, c DATE>")
	assert.Equal(t, "IF(`v` IS NULL, NULL, STRUCT(`v`.`a` AS `a`, CAST(NULL AS STRING) AS `b`, `v`.`c` AS `c`))", ch[0].Value)
}

func TestWithStructFields(t *testing.T) {
	t.Parallel()
	schema := bigquery.Schema{
		{Name: "id", Type: bigquery.IntegerFieldType, Required: true},
		{Name: "s", Type: bigquery.RecordFieldType, Schema: bigquery.Schema{
			{Name: "a", Type: bigquery.IntegerFieldType, Required: true},
			{Name: "b", Type: bigquery.StringFieldType, Required: true},
		}},
	}
	got, err := withStructFields(schema, []byname.TypeChange{{Column: "S", Query: "STRUCT<a INT64, b STRING, c ARRAY<NUMERIC(10, 2)>, d STRUCT<x DATE>>", Action: byname.ChangeAddFields, Fields: true}})
	require.NoError(t, err)
	s := got[1].Schema
	require.Len(t, s, 4)
	assert.True(t, s[0].Required && s[1].Required, "the fields the query has keep NOT NULL")
	assert.Equal(t, &bigquery.FieldSchema{Name: "c", Type: bigquery.NumericFieldType, Repeated: true, Precision: 10, Scale: 2}, s[2])
	assert.Equal(t, bigquery.RecordFieldType, s[3].Type)
	assert.Equal(t, "x", s[3].Schema[0].Name)
	assert.Len(t, schema[1].Schema, 2, "the table's schema itself is left as it is")

	got, err = withStructFields(schema, []byname.TypeChange{{Column: "s", Query: "STRUCT<a INT64>", Action: byname.ChangeCast, Fields: true}})
	require.NoError(t, err)
	assert.True(t, got[1].Schema[0].Required)
	assert.False(t, got[1].Schema[1].Required, "the field the query leaves out drops NOT NULL")

	_, err = withStructFields(schema, []byname.TypeChange{{Column: "id", Query: "STRUCT<a INT64>", Action: byname.ChangeAddFields, Fields: true}})
	require.ErrorContains(t, err, "it isn't a struct in the table")
}

func TestLeavesOutRequired(t *testing.T) {
	t.Parallel()
	meta := &bigquery.TableMetadata{Schema: bigquery.Schema{{Name: "s", Type: bigquery.RecordFieldType, Schema: bigquery.Schema{
		{Name: "a", Type: bigquery.IntegerFieldType}, {Name: "b", Type: bigquery.StringFieldType, Required: true},
	}}}}
	cast := func(q string) byname.TypeChange {
		return byname.TypeChange{Column: "s", Query: q, Action: byname.ChangeCast}
	}
	assert.True(t, leavesOutRequired(cast("STRUCT<a INT64>"), meta))
	assert.False(t, leavesOutRequired(cast("STRUCT<b STRING>"), meta), "the NOT NULL field is in the query")
	assert.False(t, leavesOutRequired(cast("STRUCT<a INT64>"), nil))
}
