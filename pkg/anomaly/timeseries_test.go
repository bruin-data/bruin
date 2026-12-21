package anomaly

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func date(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }

func TestRegularizeFillsMissingBucketsWithZero(t *testing.T) {
	t.Parallel()
	times := []time.Time{date(2026, 1, 4), date(2026, 1, 1), date(2026, 1, 2)}
	values := []float64{40, 10, 20}

	step, err := InferStep([]time.Time{date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 4)})
	require.NoError(t, err)
	assert.Equal(t, Step{Duration: 24 * time.Hour}, step)

	grid, out, filled, err := Regularize(times, values, step)
	require.NoError(t, err)
	assert.Equal(t, []time.Time{date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3), date(2026, 1, 4)}, grid)
	assert.Equal(t, []float64{10, 20, 0, 40}, out)
	assert.Equal(t, 1, filled)
}

func TestRegularizeMonthsFollowTheCalendar(t *testing.T) {
	t.Parallel()
	// Month lengths vary, so a fixed 30-day step would drift off these.
	times := []time.Time{date(2025, 11, 1), date(2025, 12, 1), date(2026, 3, 1)}
	step, err := InferStep(times)
	require.NoError(t, err)
	assert.Equal(t, Step{Months: 1}, step)

	grid, out, filled, err := Regularize(times, []float64{1, 2, 5}, step)
	require.NoError(t, err)
	assert.Equal(t, []time.Time{date(2025, 11, 1), date(2025, 12, 1), date(2026, 1, 1), date(2026, 2, 1), date(2026, 3, 1)}, grid)
	assert.Equal(t, []float64{1, 2, 0, 0, 5}, out)
	assert.Equal(t, 2, filled)
}

func TestRegularizeToleratesDaylightSavingDays(t *testing.T) {
	t.Parallel()
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Skip("no time zone database")
	}
	// Clocks move forward on 2026-03-29, so that day is 23 hours long.
	var times []time.Time
	for d := 27; d <= 31; d++ {
		times = append(times, time.Date(2026, 3, d, 0, 0, 0, 0, berlin))
	}
	grid, _, filled, err := Regularize(times, []float64{1, 2, 3, 4, 5}, Step{Duration: 24 * time.Hour})
	require.NoError(t, err)
	assert.Len(t, grid, 5)
	assert.Zero(t, filled)
}

func TestRegularizeRejectsIrregularAndDuplicateBuckets(t *testing.T) {
	t.Parallel()
	day := Step{Duration: 24 * time.Hour}
	_, _, _, err := Regularize([]time.Time{date(2026, 1, 1), date(2026, 1, 2).Add(12 * time.Hour)}, []float64{1, 2}, day)
	require.ErrorContains(t, err, "not a whole number")

	_, _, _, err = Regularize([]time.Time{date(2026, 1, 1), date(2026, 1, 1)}, []float64{1, 2}, day)
	require.ErrorContains(t, err, "appears more than once")

	_, _, _, err = Regularize([]time.Time{date(1700, 1, 1), date(2026, 1, 1)}, []float64{1, 2}, day)
	require.ErrorContains(t, err, "more than the limit")
}
