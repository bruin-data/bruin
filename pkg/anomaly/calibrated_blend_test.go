package anomaly

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCalibratedForecastsScoreNineDaysInAMonth(t *testing.T) {
	t.Parallel()
	week := []float64{100, 110, 105, 120, 130, 75, 70}
	values := make([]float64, 30)
	for i := range values {
		values[i] = week[i%7] + float64(i%3)
	}
	values[23], values[29] = 10000, 40
	for _, m := range []Method{MethodCalibratedAR, MethodCalibratedBlend} {
		t.Run(string(m), func(t *testing.T) {
			t.Parallel()
			result, err := Detect(m, values, Options{Period: 7})
			require.NoError(t, err)
			for i, p := range result.Points {
				require.Equal(t, i < 21, p.Warmup, "day %d", i+1)
			}
			spike, drop := result.Points[23], result.Points[29]
			require.True(t, spike.Anomaly)
			require.Greater(t, spike.Value, spike.Upper)
			require.True(t, drop.Anomaly)
			require.Less(t, drop.Value, drop.Lower)
			require.InDelta(t, 110, drop.Expected, 10)
		})
	}
}

func TestCalibratedBlendDistinguishesSparseCountsFromBursts(t *testing.T) {
	t.Parallel()
	values := make([]float64, 600)
	values[512], values[599] = 2, 50
	result, err := Detect(MethodCalibratedBlend, values, Options{Period: 1})
	require.NoError(t, err)
	require.False(t, result.Points[512].Warmup)
	require.False(t, result.Points[512].Anomaly)
	require.True(t, result.Points[599].Anomaly)
}
