package anomaly

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRecurringIncidentsStayVisible(t *testing.T) {
	t.Parallel()
	flat := slices.Repeat([]float64{0.5}, 389)
	for _, i := range []int{31, 63, 95, 127, 159, 388} {
		flat[i] += 6
	}
	r, err := Detect(DefaultMethod, flat, Options{Period: 1})
	require.NoError(t, err)
	require.True(t, r.Points[388].Anomaly)

	noise := rand.New(rand.NewPCG(17, 99)) //nolint:gosec // test data
	x := make([]float64, 16384)
	for i := range x {
		x[i] = 16 + 4*math.Sin(2*math.Pi*float64(i)/7) + noise.NormFloat64()
		if i%256 == 255 {
			x[i] += 6 * float64(1-2*((i/256)%2))
		}
	}
	r, err = Detect(DefaultMethod, x, Options{Period: 7})
	require.NoError(t, err)
	var hits, falseAlarms int
	for i, p := range r.Points {
		if p.Anomaly {
			if i%256 == 255 {
				hits++
			} else {
				falseAlarms++
			}
		}
	}
	require.GreaterOrEqual(t, hits, 54, "of 64 impulses")
	require.Less(t, falseAlarms, 32)
}

func TestCountResolutionAndCounterIncrements(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		values []float64
		flag   bool
	}{
		{append(slices.Repeat([]float64{3, 1}, 7), 0), false},
		{append(slices.Repeat([]float64{3.01, 1.01}, 7), 0), false},
		{append(slices.Repeat([]float64{300, 100}, 7), 0), true},
		{append(slices.Repeat([]float64{19}, 10), 20, 20, 20, 22, 23), false},
		{append(slices.Repeat([]float64{19}, 10), 20, 20, 20, 22, 50), true},
	} {
		r, err := Detect(DefaultMethod, tc.values, Options{Period: 1})
		require.NoError(t, err)
		last := r.Points[14]
		require.False(t, last.Warmup)
		require.Equal(t, tc.flag, last.Anomaly, "%+v", last)
	}
}

func TestCountsAfterBusyStart(t *testing.T) {
	t.Parallel()
	for _, unit := range []float64{1, 0.01} {
		x := slices.Repeat([]float64{9, 11, 10, 12}, 12)
		x = append(x, slices.Repeat([]float64{1, 3, 4, 2, 0, 0, 2, 4}, 100)...)
		x = append(x, 0, 0, 500, 0, 0, 25)
		spike := len(x) - 1
		x = append(x, slices.Repeat([]float64{98, 102}, 100)...)
		x = append(x, 0)
		for i := range x {
			x[i] *= unit
		}
		r, err := Detect(DefaultMethod, x, Options{Period: 1})
		require.NoError(t, err)
		for _, p := range r.Points[100 : spike-3] {
			require.False(t, p.Warmup)
			require.False(t, p.Anomaly, "%+v", p)
			require.Less(t, p.Upper, 25*unit)
		}
		require.True(t, r.Points[spike-3].Anomaly)
		require.False(t, r.Points[spike-2].Anomaly)
		require.False(t, r.Points[spike-1].Anomaly)
		require.True(t, r.Points[spike].Anomaly)
		require.True(t, r.Points[len(x)-1].Anomaly)
		short, err := Detect(DefaultMethod, x[:spike], Options{Period: 1})
		require.NoError(t, err)
		require.Equal(t, short.Points, r.Points[:spike])
	}
}

func TestRecurringBurstsOnQuantizedMetric(t *testing.T) {
	t.Parallel()
	// A quantized utilization rate alternates between idle and busy.
	x := make([]float64, 2048)
	for i := range x {
		x[i] = 0.1 + 0.002*float64(i%3)
		if i%32 >= 6 && i%32 < 11 {
			x[i] = 80 + float64(i%11)
		}
	}
	r, err := Detect(DefaultMethod, slices.Concat(x, []float64{700}), Options{Period: 1})
	require.NoError(t, err)
	for _, p := range r.Points[512:len(x)] {
		require.False(t, p.Anomaly, "%+v", p)
	}
	require.True(t, r.Points[len(x)].Anomaly)
}

func TestChangingUnitsPreservesCountAlerts(t *testing.T) {
	t.Parallel()
	for _, sparse := range []bool{false, true} {
		noise := rand.New(rand.NewPCG(12345, 2)) //nolint:gosec // test data
		x := make([]float64, 2048)
		for i := range x {
			if sparse {
				if noise.Float64() < 0.1 {
					x[i] = 1
				}
			} else {
				x[i] = math.Round(16 + noise.NormFloat64())
			}
			if i%256 == 255 {
				x[i] += 6
			}
		}
		base, err := Detect(DefaultMethod, x, Options{Period: 1})
		require.NoError(t, err)
		for _, factor := range []float64{0.01, 1e6} {
			y := slices.Clone(x)
			for i := range y {
				y[i] *= factor
			}
			r, err := Detect(DefaultMethod, y, Options{Period: 1})
			require.NoError(t, err)
			for i, p := range r.Points {
				require.Equal(t, base.Points[i].Anomaly, p.Anomaly, "point %d, factor %g", i, factor)
				if sparse {
					require.Equal(t, i%256 == 255, p.Anomaly)
				}
			}
		}
	}
}

func TestQuietBaselinesAndLargeOffsets(t *testing.T) {
	t.Parallel()
	for _, level := range []float64{0.5, 1e9 + 0.5, 100} {
		x := append(slices.Repeat([]float64{level}, 14), level+6)
		r, err := Detect(DefaultMethod, x, Options{Period: 1})
		require.NoError(t, err)
		p := r.Points[14]
		require.True(t, p.Anomaly)
		require.Less(t, p.Score, 100.0)
		require.Greater(t, p.Value, p.Upper)
		scores, err := Scores(DefaultMethod, x, 1)
		require.NoError(t, err)
		require.InDelta(t, p.Score, scores[14], 1e-12)
		// The inverse of the compressed tail also applies to custom bands.
		wide, err := Detect(DefaultMethod, x, Options{Period: 1, Threshold: p.Score + 1})
		require.NoError(t, err)
		require.False(t, wide.Points[14].Anomaly)
		require.Greater(t, wide.Points[14].Upper, p.Value)
	}
}

func TestBoundsAfterOrdersOfMagnitudeChange(t *testing.T) {
	t.Parallel()
	for _, prefix := range [][]float64{slices.Repeat([]float64{1}, 14), slices.Repeat([]float64{90, 110}, 7)} {
		r, err := Detect(DefaultMethod, append(prefix, slices.Repeat([]float64{1e9}, 8)...), Options{Period: 7})
		require.NoError(t, err)
		p := r.Points[21]
		require.False(t, p.Warmup)
		require.Less(t, p.Lower, p.Expected)
		require.Greater(t, p.Upper, p.Expected)
		require.Less(t, p.Upper, 1e10)
	}
}

func TestSpikesInSmallSalesSegment(t *testing.T) {
	t.Parallel()
	// Daily sales in market 499, command stress suite's tail case, seed 0.
	values := []float64{
		898, 826, 1196, 571, 976, 385, 672, 299, 982, 1305, 1208, 1165, 1375, 662, 1238,
		572, 204, 1129, 956, 834, 1661, 978, 1549, 1037, 1162, 989, 1552, 1025, 1574, 1051,
		791, 1454, 1318, 878, 633, 1151, 509, 1100, 974, 794, 1593, 1042, 1292, 1236, 1411,
		1401, 693, 890, 1079, 1103, 1157, 514, 1787, 887, 1149, 742, 784, 583, 659, 1171,
		1793, 1819, 572, 1612, 826, 1213, 894, 1619, 1386, 985, 907, 2195, 937, 1038, 875,
		1108, 727, 1024, 1529, 770, 1028, 1555, 1078, 976, 1047, 681, 1520, 792, 1454, 1292,
		825, 1158, 945, 1058, 1331, 1043, 328, 607, 1793, 1433, 1182, 1024, 470, 1211, 916,
		507, 910, 830, 518, 621, 1173, 1657, 1356, 1177, 987, 305, 813, 763, 1693, 943,
		1504, 1263, 1160, 1121, 1021, 644, 719, 511, 938, 1616, 800, 2054, 1090, 1354, 672,
		535, 1199, 704, 666, 548, 1101, 777, 1016, 728, 1238, 1449, 691, 884, 823, 1440,
	}
	var upper, score float64
	for _, extra := range []float64{0, 3500, 15000, 300000} {
		values[149] = 1440 + extra
		r, err := Detect(DefaultMethod, values, Options{PeriodCandidates: []int{7}})
		require.NoError(t, err)
		require.Equal(t, 1, r.Period)
		p := r.Points[149]
		if extra == 0 {
			upper = p.Upper
		}
		require.InDelta(t, upper, p.Upper, 1e-12)
		require.Equal(t, extra > 0, p.Anomaly, "%+v", p)
		require.Greater(t, p.Score, score)
		score = p.Score
	}
}

func TestHourlyOutagesOnFractionalTraffic(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(43, 1)) //nolint:gosec // test data
	x := make([]float64, 24*70)
	for i := range x {
		phase := float64(i) * 2 * math.Pi
		x[i] = 0.1 * math.Exp(0.8*math.Sin(phase/24)+0.5*math.Sin(phase/168)+0.25*rng.NormFloat64())
	}
	for i := 600; i < len(x); i += 120 {
		x[i] = 0
	}
	for _, period := range []int{24, 168} {
		r, err := Detect(DefaultMethod, x, Options{Period: period})
		require.NoError(t, err)
		for i := 600; i < len(x); i += 120 {
			require.True(t, r.Points[i].Anomaly)
			require.Positive(t, r.Points[i].Lower)
		}
	}
}

func TestPeriodChangeNeverRestartsWarmup(t *testing.T) {
	t.Parallel()
	x := make([]float64, 60)
	for i := range x {
		x[i] = 100 + 20*math.Sin(2*math.Pi*float64(i)/12)
	}
	for _, m := range Methods() {
		r, err := Detect(m, x, Options{PeriodCandidates: []int{12}})
		require.NoError(t, err)
		require.Equal(t, 12, r.Period)
		for i, p := range r.Points[30:] {
			require.False(t, p.Warmup, "%s restarted warmup at %d", m, i+30)
		}
	}
}

func TestPeriodSearchUsesOnlyPastCycles(t *testing.T) {
	t.Parallel()
	day := 24 * time.Hour
	x := make([]float64, 210)
	for i := range x {
		x[i] = math.Sin(2 * math.Pi * float64(i) / 52)
	}
	opts := Options{PeriodCandidates: PeriodCandidates(7 * day)}
	full, err := Detect(DefaultMethod, x, opts)
	require.NoError(t, err)
	require.Equal(t, 52, full.Period)
	short, err := Detect(DefaultMethod, x[:155], opts)
	require.NoError(t, err)
	require.Equal(t, 1, short.Period)
	require.Equal(t, short.Points, full.Points[:155])

	opts.PeriodCandidates = PeriodCandidates(day)
	x = slices.Repeat([]float64{21.5, 19.5}, 11)
	for _, i := range []int{0, 7, 14} {
		x[i] += 6
	}
	peak, err := Detect(DefaultMethod, x, opts)
	require.NoError(t, err)
	require.Equal(t, 7, peak.Period)
	require.True(t, peak.Points[21].Anomaly)

	// The short white-noise control from the calendar stress suite.
	rng := rand.New(rand.NewPCG(9, 8101)) //nolint:gosec // test data
	rng.Float64()
	rng.Float64()
	x = make([]float64, 25)
	for i := range x {
		x[i] = 16 + rng.NormFloat64()
	}
	noise, err := Detect(DefaultMethod, x, opts)
	require.NoError(t, err)
	require.Equal(t, 1, noise.Period)
}

func TestAdjacentSpikesAreScoredIndependently(t *testing.T) {
	t.Parallel()
	x := append(slices.Repeat([]float64{21.5, 19.5}, 7), 31.5, 25.5)
	r, err := Detect(DefaultMethod, x, Options{Period: 1})
	require.NoError(t, err)
	require.True(t, r.Points[14].Anomaly)
	require.True(t, r.Points[15].Anomaly)
}

func TestShortCalendarHistories(t *testing.T) {
	t.Parallel()
	day := 24 * time.Hour
	for _, tc := range []struct {
		step    time.Duration
		n       int
		cycles  []int
		minHits int
	}{
		{day, 22, []int{7}, 80},
		{day, 25, []int{7}, 80},
		{time.Hour, 128, []int{24, 168}, 75},
		{time.Hour, 512, []int{24, 168}, 75},
		{7 * day, 128, []int{52}, 65},
		{7 * day, 512, []int{52}, 80},
	} {
		var hits, alerts int
		for seed := range uint64(100) {
			rng := rand.New(rand.NewPCG(71, seed)) //nolint:gosec // test data
			x := make([]float64, tc.n)
			for i := range x {
				x[i] = 20 + rng.NormFloat64()
			}
			for _, cycle := range tc.cycles {
				phase := rng.Float64() * 2 * math.Pi
				for i := range x {
					x[i] += 4 * math.Sin(phase+2*math.Pi*float64(i)/float64(cycle))
				}
			}
			x[tc.n-1] += 6 * float64(1-2*int(seed%2))
			r, err := Detect(DefaultMethod, x, Options{PeriodCandidates: PeriodCandidates(tc.step)})
			require.NoError(t, err)
			if r.Points[tc.n-1].Anomaly {
				hits++
			}
			for _, p := range r.Points[:tc.n-1] {
				if p.Anomaly {
					alerts++
				}
			}
		}
		require.GreaterOrEqual(t, hits, tc.minHits, "%+v", tc)
		require.Less(t, alerts, tc.n/3, "%+v", tc)
	}
}

func TestRandomWalkIsNotARamp(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(153, 79)) //nolint:gosec // test data
	x := make([]float64, 10000)
	x[0] = 1000
	for i := 1; i < len(x); i++ {
		x[i] = x[i-1] + rng.NormFloat64()
	}
	r, err := Detect(DefaultMethod, x, Options{Period: 1})
	require.NoError(t, err)
	var alerts int
	for _, p := range r.Points {
		if p.Anomaly {
			alerts++
		}
	}
	require.Less(t, alerts, 30)
}

func TestGradualRisesAgainstMatchedControls(t *testing.T) {
	t.Parallel()
	flagged := func(x []float64) bool {
		r, err := Detect(DefaultMethod, x, Options{Period: 1})
		require.NoError(t, err)
		return slices.ContainsFunc(r.Points[84:], func(p Point) bool { return p.Anomaly })
	}
	for _, width := range []int{7, 28} {
		var hits, controls int
		for seed := range uint64(100) {
			rng := rand.New(rand.NewPCG(12345, seed)) //nolint:gosec // test data
			x := make([]float64, 84+width)
			for i := range x {
				x[i] = 20 + rng.NormFloat64()
			}
			if flagged(x) {
				controls++
			}
			for j := range width {
				x[84+j] += 6 * float64(j+1) / float64(width)
			}
			if flagged(x) {
				hits++
			}
		}
		require.Greater(t, hits, 70)
		require.Less(t, controls, 10)
	}
}
