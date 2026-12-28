package anomaly

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShapeScoresTheLatestDayOfAMonth(t *testing.T) {
	t.Parallel()
	// Each weekday has a different baseline and each week adds 10.
	week := []float64{90, 75, 100, 105, 120, 65, 40}
	values := make([]float64, 30)
	for i := range values {
		values[i] = week[i%7] + 10*float64(i/7)
	}
	values[29] = 0
	result, err := Detect(MethodShape, values, Options{Period: 7})
	require.NoError(t, err)
	require.False(t, result.Points[28].Anomaly)
	latest := result.Points[29]
	require.False(t, latest.Warmup)
	require.InDelta(t, 115.0, latest.Expected, 1e-9)
	require.True(t, latest.Anomaly)
	require.Negative(t, latest.Score)
}

func TestShapeLearnsRecurrencesFromHistoryOnly(t *testing.T) {
	t.Parallel()
	// No calendar hint. The abrupt change in the second half must not
	// affect which earlier subsequence matches the first half.
	pattern := []float64{-4, 8, 5, 1, -6}
	values := make([]float64, 1024)
	for i := range values {
		values[i] = pattern[i%len(pattern)]
		if i > 512 {
			values[i] = float64(i%17) * 100
		}
	}
	full, err := Detect(MethodShape, values, Options{})
	require.NoError(t, err)
	for _, i := range []int{64, 128, 256, 512} {
		prefix, err := Detect(MethodShape, values[:i+1], Options{})
		require.NoError(t, err)
		got := prefix.Points[i].Expected
		require.InDelta(t, pattern[i%len(pattern)], got, 1e-9)
		require.Equal(t, prefix.Points[i], full.Points[i])
	}
}
