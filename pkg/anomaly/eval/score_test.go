package eval

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func flags(n int, at ...int) []float64 {
	scores := make([]float64, n)
	for _, i := range at {
		scores[i] = 10
	}
	return scores
}

func TestScoreCountsEventsNotPoints(t *testing.T) {
	t.Parallel()
	s := &Series{
		Values:    make([]float64, 100),
		ScoreFrom: 10,
		Windows:   []Window{{Start: 30, End: 30}, {Start: 60, End: 66}, {Start: 90, End: 90}},
	}
	scores := flags(
		100,
		5,          // before ScoreFrom: ignored
		20, 22, 24, // one alert outside any window: one false positive
		30, 31, 32, 33, 34, // starts in a window and runs past it: no false positive
		64,     // inside the second window
		80, 85, // two alerts more than mergeGap apart: two false positives
	)
	scores[50] = math.NaN()

	c := Score(s, scores, 3)
	assert.Equal(t, Counts{TP: 2, FN: 1, FP: 3, Points: 90}, c)
	assert.InDelta(t, 2.0/5, c.Precision(), 1e-9)
	assert.InDelta(t, 2.0/3, c.Recall(), 1e-9)
	assert.InDelta(t, 1000*3.0/90, c.FalseAlarmsPer1k(), 1e-9)

	// Negative scores are drops and count the same as spikes.
	scores[90] = -10
	assert.Equal(t, 3, Score(s, scores, 3).TP)
}

func TestNABScoreMatchesNABSweeper(t *testing.T) {
	t.Parallel()
	// 100 points, the first 15 probationary, one labeled window of 10 points.
	s := &Series{Values: make([]float64, 100), ScoreFrom: 15, Windows: []Window{{Start: 50, End: 59}}}
	score := func(at ...int) float64 {
		return prepareNAB(s, flags(100, at...)).raw(3)
	}

	// Values from NAB's scaledSigmoid: S(-1) = 0.98661 is the most a window
	// can earn and is normalized to 1; S(-0.1) = 0.244919 at the last point.
	assert.InDelta(t, -1, score(), 1e-9, "missed window")
	assert.InDelta(t, 1, score(50), 1e-9, "detected at the start")
	assert.InDelta(t, 0.244919/0.986614, score(59), 1e-5, "detected at the end")
	assert.InDelta(t, 1, score(50, 55, 59), 1e-9, "only the earliest detection counts")
	assert.InDelta(t, -1, score(10), 1e-9, "probationary points are not scored")
	// A false positive before any window costs the full 0.11.
	assert.InDelta(t, -1-0.11, score(20), 1e-9)
	// One point after a 10-point window: S((60-59)/9) = -0.270796, times 0.11.
	assert.InDelta(t, 1-0.270796*0.11, score(50, 60), 1e-5)

	prepared := []nabPrepared{prepareNAB(s, flags(100, 50))}
	require.InDelta(t, 100, nabScore(prepared, 3), 1e-9)
	prepared = []nabPrepared{prepareNAB(s, flags(100))}
	require.InDelta(t, 0, nabScore(prepared, 3), 1e-9)
}

func TestSyntheticIsReproducibleAndLabeled(t *testing.T) {
	t.Parallel()
	a := Synthetic("tune", []uint64{1})
	b := Synthetic("tune", []uint64{1})
	require.Equal(t, a, b)
	require.Len(t, a, len(FamilyNames()))
	for _, s := range a {
		for _, w := range s.Windows {
			assert.GreaterOrEqual(t, w.Start, s.ScoreFrom, s.Name)
			assert.Less(t, w.End, len(s.Values), s.Name)
		}
		for i, v := range s.Values {
			assert.GreaterOrEqual(t, v, 0.0, "%s[%d]", s.Name, i)
		}
	}
	assert.NotEqual(t, a[0].Values, Synthetic("tune", []uint64{2})[0].Values)
}
