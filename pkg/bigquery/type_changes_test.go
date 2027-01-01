package bigquery

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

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
