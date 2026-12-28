package anomaly

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// weeklySeries is daily data with a weekly cycle, a trend, and 3% noise.
func weeklySeries(n int, seed uint64) []float64 {
	r := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // test data
	shape := []float64{0.95, 1.0, 1.0, 1.05, 1.15, 0.8, 0.7}
	values := make([]float64, n)
	for i := range values {
		base := (1000 + 2*float64(i)) * shape[i%7]
		values[i] = base * (1 + 0.03*r.NormFloat64())
	}
	return values
}

func TestDetectFlagsSpikesAndDropsWithTheirDirection(t *testing.T) {
	t.Parallel()
	for _, m := range Methods() {
		t.Run(string(m), func(t *testing.T) {
			t.Parallel()
			values := weeklySeries(140, 7)
			// A spike on a weekend and a drop on a Friday: methods that ignore
			// the weekly cycle cannot tell these from normal days.
			values[96] *= 1.25 // Sunday
			values[116] *= 0.6 // Friday

			res, err := Detect(m, values, Options{Period: 7})
			require.NoError(t, err)
			if m == MethodZScore || m == MethodMAD || m == MethodIQR || m == MethodEWMA {
				// These ignore the weekly cycle, so the Friday drop to a
				// Sunday level looks normal to them; a collapse does not.
				values[116] *= 0.2
				res, err := Detect(m, values, Options{Period: 7})
				require.NoError(t, err)
				assert.True(t, res.Points[116].Anomaly, "drop at 116, score %.2f", res.Points[116].Score)
				assert.Negative(t, res.Points[116].Score)
				return
			}
			assert.True(t, res.Points[96].Anomaly, "spike at 96, score %.2f", res.Points[96].Score)
			assert.Positive(t, res.Points[96].Score)
			assert.True(t, res.Points[116].Anomaly, "drop at 116, score %.2f", res.Points[116].Score)
			assert.Negative(t, res.Points[116].Score)
			assert.Greater(t, res.Points[96].Value, res.Points[96].Upper)
			assert.Less(t, res.Points[116].Value, res.Points[116].Lower)
		})
	}
}

func TestDetectFiltersByDirectionAndSize(t *testing.T) {
	t.Parallel()
	values := weeklySeries(140, 7)
	values[96] *= 1.25 // a 25% spike
	values[116] *= 0.6 // a 40% drop
	flagged := func(opts Options) []int {
		opts.Period = 7
		res, err := Detect(MethodHoltWinters, values, opts)
		require.NoError(t, err)
		var out []int
		for i, p := range res.Points {
			if p.Anomaly {
				out = append(out, i)
			}
		}
		return out
	}
	assert.Equal(t, []int{96, 116}, flagged(Options{}))
	assert.Equal(t, []int{96}, flagged(Options{Direction: DirectionSpike}))
	assert.Equal(t, []int{116}, flagged(Options{Direction: "Drop"}))
	assert.Equal(t, []int{116}, flagged(Options{MinChange: 0.3}))
	assert.Empty(t, flagged(Options{MinDelta: 1e6}))
}

func TestMethodParams(t *testing.T) {
	t.Parallel()
	values := weeklySeries(140, 7)
	base, err := Detect(MethodHoltWinters, values, Options{Period: 7})
	require.NoError(t, err)
	tuned, err := Detect(MethodHoltWinters, values, Options{Period: 7, Params: map[string]float64{"alpha": 0.9}})
	require.NoError(t, err)
	assert.NotEqual(t, base.Points[100].Expected, tuned.Points[100].Expected, "alpha changes the forecast")

	defaults := map[string]float64{}
	for _, p := range Params(MethodHoltWinters) {
		defaults[p.Name] = p.Default
	}
	same, err := Detect(MethodHoltWinters, values, Options{Period: 7, Params: defaults})
	require.NoError(t, err)
	assert.Equal(t, base.Points, same.Points, "the listed defaults are the ones the method uses")

	for _, opts := range []Options{
		{Params: map[string]float64{"alpha": 1.5}},
		{Params: map[string]float64{"window": 7}},
		{Direction: "up"},
		{MinChange: -0.1},
	} {
		_, err := Detect(MethodHoltWinters, values, opts)
		require.Error(t, err, "%+v", opts)
	}
	require.Error(t, Validate(MethodCalibratedAR, Options{Params: map[string]float64{"alpha": 0.5}}))
}

func TestDetectDefaultMethodHasFewFalseAlarmsOnCleanSeasonalData(t *testing.T) {
	t.Parallel()
	flagged := 0
	scored := 0
	for seed := range uint64(10) {
		res, err := Detect(DefaultMethod, weeklySeries(200, seed), Options{PeriodCandidates: []int{7}})
		require.NoError(t, err)
		assert.Equal(t, 7, res.Period)
		for _, p := range res.Points {
			if !p.Warmup {
				scored++
			}
			if p.Anomaly {
				flagged++
			}
		}
	}
	// Gaussian noise passes a 3.5 sigma threshold at a rate of 0.05%; allow
	// for the spread estimate's error but not for a detector that ignores the
	// weekly cycle, which flags many weekends.
	assert.Less(t, float64(flagged)/float64(scored), 0.005, "%d of %d points flagged", flagged, scored)
}

// Every detector must score a point using only the points before it, so the
// latest value is judged the same whether or not later data exists.
func TestDetectorsAreCausal(t *testing.T) {
	t.Parallel()
	values := weeklySeries(120, 3)
	values[60] *= 2
	for _, m := range Methods() {
		full, err := Scores(m, values, 7)
		require.NoError(t, err)
		for _, n := range []int{40, 61, 90} {
			prefix, err := Scores(m, values[:n], 7)
			require.NoError(t, err)
			for i := range n {
				if math.IsNaN(full[i]) {
					assert.True(t, math.IsNaN(prefix[i]), "%s point %d of %d", m, i, n)
					continue
				}
				assert.InDelta(t, full[i], prefix[i], 1e-9, "%s point %d of %d", m, i, n)
			}
		}
	}
}

func TestDetectRejectsNonFiniteValues(t *testing.T) {
	t.Parallel()
	_, err := Detect(DefaultMethod, []float64{1, math.NaN(), 3}, Options{})
	require.ErrorContains(t, err, "value 1 is not a finite number")
}

func TestDetectPeriod(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 7, DetectPeriod(weeklySeries(120, 1), []int{7}))

	hourly := make([]float64, 24*21)
	r := rand.New(rand.NewPCG(5, 5)) //nolint:gosec // test data
	for i := range hourly {
		hourly[i] = 100 + 40*math.Sin(2*math.Pi*float64(i%24)/24) + 5*r.NormFloat64()
	}
	assert.Equal(t, 24, DetectPeriod(hourly, PeriodCandidates(time.Hour)))

	noise := make([]float64, 200)
	for i := range noise {
		noise[i] = 100 + r.NormFloat64()
	}
	assert.Equal(t, 1, DetectPeriod(noise, []int{7}))

	// One extreme day must not hide the weekly cycle.
	withSpike := weeklySeries(120, 1)
	withSpike[40] *= 6
	assert.Equal(t, 7, DetectPeriod(withSpike, []int{7}))

	// Three full cycles are needed before a period counts.
	assert.Equal(t, 1, DetectPeriod(weeklySeries(20, 1), []int{7}))
}

func TestPeriodCandidates(t *testing.T) {
	t.Parallel()
	day := 24 * time.Hour
	assert.Equal(t, []int{24, 168}, PeriodCandidates(time.Hour))
	assert.Equal(t, []int{7}, PeriodCandidates(day))
	assert.Equal(t, []int{52}, PeriodCandidates(7*day))
	assert.Equal(t, []int{12}, PeriodCandidates(30*day))
	assert.Equal(t, []int{4}, PeriodCandidates(90*day))
}

func TestParseMethod(t *testing.T) {
	t.Parallel()
	m, err := ParseMethod("")
	require.NoError(t, err)
	assert.Equal(t, DefaultMethod, m)
	m, err = ParseMethod(" STL ")
	require.NoError(t, err)
	assert.Equal(t, MethodSTL, m)
	_, err = ParseMethod("prophet")
	require.ErrorContains(t, err, `unknown anomaly detection method "prophet"`)
}
