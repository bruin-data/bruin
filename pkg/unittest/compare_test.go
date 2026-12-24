package unittest

import (
	"database/sql/driver"
	"math"
	"math/big"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/require"
)

func i64(v int64) *int64 { return &v }

func TestCompareExpectation(t *testing.T) {
	t.Parallel()

	oneRow := []map[string]interface{}{{"revenue": int64(100)}}
	twoRows := []map[string]interface{}{{"x": int64(1)}, {"x": int64(2)}}

	t.Run("subset passes with int(yaml) vs int64(engine)", func(t *testing.T) {
		t.Parallel()
		res := compareExpectation(pipeline.UnitTestExpected{
			Rows: []map[string]interface{}{{"revenue": 100}},
		}, oneRow)
		require.True(t, res.Passed, res.Message)
	})

	t.Run("subset fails and shows expected + actual rows", func(t *testing.T) {
		t.Parallel()
		res := compareExpectation(pipeline.UnitTestExpected{
			Rows: []map[string]interface{}{{"revenue": 999}},
		}, oneRow)
		require.False(t, res.Passed)
		require.Contains(t, res.Message, "999")
		require.Contains(t, res.Message, "100")
		require.Contains(t, res.Message, "actual rows")
	})

	t.Run("count matches", func(t *testing.T) {
		t.Parallel()
		require.True(t, compareExpectation(pipeline.UnitTestExpected{Count: i64(1)}, oneRow).Passed)
		require.False(t, compareExpectation(pipeline.UnitTestExpected{Count: i64(2)}, oneRow).Passed)
	})

	t.Run("count and rows are both enforced when both set", func(t *testing.T) {
		t.Parallel()
		require.True(t, compareExpectation(pipeline.UnitTestExpected{
			Count: i64(2),
			Rows:  []map[string]interface{}{{"x": 1}},
		}, twoRows).Passed)

		countWrong := compareExpectation(pipeline.UnitTestExpected{
			Count: i64(1),
			Rows:  []map[string]interface{}{{"x": 1}},
		}, twoRows)
		require.False(t, countWrong.Passed)
		require.Contains(t, countWrong.Message, "expected 1 row(s), got 2")

		rowWrong := compareExpectation(pipeline.UnitTestExpected{
			Count: i64(2),
			Rows:  []map[string]interface{}{{"x": 99}},
		}, twoRows)
		require.False(t, rowWrong.Passed)
		require.Contains(t, rowWrong.Message, "expected row not found")
	})

	t.Run("dates compare by instant across forms", func(t *testing.T) {
		t.Parallel()
		actual := []map[string]interface{}{{"d": "2024-01-15T00:00:00Z"}}
		require.True(t, compareExpectation(pipeline.UnitTestExpected{
			Rows: []map[string]interface{}{{"d": "2024-01-15"}},
		}, actual).Passed)
		require.True(t, compareExpectation(pipeline.UnitTestExpected{
			Rows: []map[string]interface{}{{"d": time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)}},
		}, actual).Passed)
		require.False(t, compareExpectation(pipeline.UnitTestExpected{
			Rows: []map[string]interface{}{{"d": "2024-01-16"}},
		}, actual).Passed)

		// BigQuery returns a datetime T-separated with no zone; it must still
		// match a space-separated expected value by instant.
		require.True(t, compareExpectation(pipeline.UnitTestExpected{
			Rows: []map[string]interface{}{{"ts": "2024-01-15 09:30:00"}},
		}, []map[string]interface{}{{"ts": "2024-01-15T09:30:00"}}).Passed)
	})

	t.Run("float comparison tolerates representation noise", func(t *testing.T) {
		t.Parallel()
		actual := []map[string]interface{}{{"v": 0.1 + 0.2}} // 0.30000000000000004
		res := compareExpectation(pipeline.UnitTestExpected{
			Rows: []map[string]interface{}{{"v": 0.3}},
		}, actual)
		require.True(t, res.Passed, res.Message)
	})

	t.Run("subset ignores extra actual rows; exact does not", func(t *testing.T) {
		t.Parallel()
		expected := pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"x": 1}}}
		require.True(t, compareExpectation(expected, twoRows).Passed)

		exact := pipeline.UnitTestExpected{Match: "exact", Rows: []map[string]interface{}{{"x": 1}}}
		require.False(t, compareExpectation(exact, twoRows).Passed)
	})

	t.Run("ordered strict respects row order", func(t *testing.T) {
		t.Parallel()
		expected := pipeline.UnitTestExpected{
			Order: "strict",
			Rows:  []map[string]interface{}{{"x": 2}, {"x": 1}},
		}
		require.False(t, compareExpectation(expected, twoRows).Passed)

		ok := pipeline.UnitTestExpected{
			Order: "strict",
			Rows:  []map[string]interface{}{{"x": 1}, {"x": 2}},
		}
		require.True(t, compareExpectation(ok, twoRows).Passed)
	})

	t.Run("overlapping partial rows match via maximum matching, not greedily", func(t *testing.T) {
		t.Parallel()
		// A broad expected row {id:1} and a narrower {id:1, status:paid}. Greedy
		// binding lets {id:1} consume the paid row, leaving the narrower one with
		// only the refunded row and a false miss. A maximum matching pairs them.
		actual := []map[string]interface{}{
			{"id": int64(1), "status": "paid"},
			{"id": int64(1), "status": "refunded"},
		}
		res := compareExpectation(pipeline.UnitTestExpected{
			Rows: []map[string]interface{}{{"id": 1}, {"id": 1, "status": "paid"}},
		}, actual)
		require.True(t, res.Passed, res.Message)

		// But two expected rows that both need the single paid row still fail:
		// there is no assignment to distinct actual rows.
		res = compareExpectation(pipeline.UnitTestExpected{
			Rows: []map[string]interface{}{{"status": "paid"}, {"status": "paid"}},
		}, actual)
		require.False(t, res.Passed)
	})
}

// stringValuer mimics a driver type (like pgtype.Numeric) whose Value() returns
// a numeric string.
type stringValuer struct{ s string }

func (v stringValuer) Value() (driver.Value, error) { return v.s, nil }

func TestCompareResult(t *testing.T) {
	t.Parallel()

	t.Run("case-insensitive columns + numeric string from the engine", func(t *testing.T) {
		t.Parallel()
		// Engine returns upper-cased column and a numeric-as-string value.
		res := CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"revenue": 5}}},
			[]string{"REVENUE"},
			[][]interface{}{{"5.000000"}},
		)
		require.True(t, res.Passed, res.Message)
	})

	t.Run("driver.Valuer values are unwrapped and compared numerically", func(t *testing.T) {
		t.Parallel()
		res := CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"avg_unit": 12.48}}},
			[]string{"avg_unit"},
			[][]interface{}{{stringValuer{"12.48"}}},
		)
		require.True(t, res.Passed, res.Message)
	})

	t.Run("BigQuery NUMERIC as *big.Rat is compared numerically", func(t *testing.T) {
		t.Parallel()
		res := CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"amount": 45.5, "total": 900}}},
			[]string{"amount", "total"},
			[][]interface{}{{big.NewRat(91, 2), big.NewRat(900, 1)}},
		)
		require.True(t, res.Passed, res.Message)
		require.Equal(t, "-0.125", ratString(big.NewRat(-1, 8)))
	})

	t.Run("[]byte text is decoded to string", func(t *testing.T) {
		t.Parallel()
		res := CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"name": "alice"}}},
			[]string{"name"},
			[][]interface{}{{[]byte("alice")}},
		)
		require.True(t, res.Passed, res.Message)
	})

	t.Run("exact uint64 and high-precision decimals avoid float rounding bugs", func(t *testing.T) {
		t.Parallel()
		maxU64 := uint64(18446744073709551615)
		require.True(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"id": "18446744073709551615"}}},
			[]string{"id"},
			[][]interface{}{{maxU64}},
		).Passed)
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"id": -1}}},
			[]string{"id"},
			[][]interface{}{{maxU64}},
		).Passed)
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"amt": 1000000000.01}}},
			[]string{"amt"},
			[][]interface{}{{1000000000.99}},
		).Passed)
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"amt": "1000000000.01"}}},
			[]string{"amt"},
			[][]interface{}{{"1000000000.99"}},
		).Passed)
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"id": int64(9007199254740993)}}},
			[]string{"id"},
			[][]interface{}{{int64(9007199254740992)}},
		).Passed)
		// Fraction strings and "NaN" text stay strings rather than becoming numeric matches/mismatches.
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"ratio": 0.5}}},
			[]string{"ratio"},
			[][]interface{}{{"1/2"}},
		).Passed)
		require.True(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"label": "NaN"}}},
			[]string{"label"},
			[][]interface{}{{"NaN"}},
		).Passed)
		// Large exact integers (and integer decimal strings) must not match rounded float64 values.
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"id": maxU64}}},
			[]string{"id"},
			[][]interface{}{{float64(18446744073709551616)}},
		).Passed)
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"id": float64(9007199254740992)}}},
			[]string{"id"},
			[][]interface{}{{"9007199254740993"}},
		).Passed)
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"v": "9007199254740992.5"}}},
			[]string{"v"},
			[][]interface{}{{float64(9007199254740992)}},
		).Passed)
		// Non-finite floats must never match finite expectations.
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"ratio": 0}}},
			[]string{"ratio"},
			[][]interface{}{{math.Inf(1)}},
		).Passed)
		require.False(t, CompareResult(
			pipeline.UnitTestExpected{Rows: []map[string]interface{}{{"ratio": 0}}},
			[]string{"ratio"},
			[][]interface{}{{math.NaN()}},
		).Passed)
	})
}
