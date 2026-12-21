package anomaly

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTailWintersDoesNotMaskADropAfterOneSpike(t *testing.T) {
	t.Parallel()
	// Thirty days of counts with quieter weekends, a promotion and then
	// an outage. A raw rolling RMS would hide the outage after this spike.
	week := []float64{100, 110, 105, 120, 130, 75, 70}
	values := make([]float64, 30)
	for i := range values {
		values[i] = week[i%7] + float64(i%3)
	}
	values[23], values[29] = 10000, 40
	opts := Options{Period: 7}
	result, err := Detect(MethodTailWinters, values, opts)
	require.NoError(t, err)
	spike, drop := result.Points[23], result.Points[29]
	assert.True(t, spike.Anomaly)
	assert.Greater(t, spike.Value, spike.Upper)
	assert.True(t, drop.Anomaly)
	assert.Less(t, drop.Value, drop.Lower)
	assert.InDelta(t, 110, drop.Expected, 10)

	// Future fractional or negative values cannot change the transform,
	// the scores, or the prediction intervals in the original count units.
	longer, err := Detect(MethodTailWinters, slices.Concat(values, []float64{-0.5}), opts)
	require.NoError(t, err)
	assert.Equal(t, result.Points, longer.Points[:len(values)])
	scores, err := Scores(MethodTailWinters, values, opts.Period)
	require.NoError(t, err)
	assert.InDelta(t, spike.Score, scores[23], 1e-12)
	assert.InDelta(t, drop.Score, scores[29], 1e-12)
}
