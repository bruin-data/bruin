// Package eval benchmarks the anomaly detectors in pkg/anomaly on labeled
// time series: synthetic business metrics, Wikipedia, TSB-AD-U, EON and NAB.
package eval

import (
	"math"
	"math/rand/v2"
	"time"
)

// Window is a labeled anomaly: the inclusive range of point indices in which
// a detection counts as finding it.
type Window struct {
	Start int    `json:"start"`
	End   int    `json:"end"`
	Kind  string `json:"kind"`
}

// Series is one labeled time series.
type Series struct {
	Set     string
	Family  string
	Name    string
	Step    time.Duration
	Values  []float64
	Windows []Window
	// ScoreFrom is the first index that is scored. Earlier points are history
	// the detectors learn from, like NAB's probationary period.
	ScoreFrom int
}

const (
	day  = 24 * time.Hour
	hour = time.Hour
)

// Anomaly kinds injected into the synthetic series.
const (
	kindSpike      = "spike"
	kindDrop       = "drop"
	kindDip        = "dip"
	kindOutage     = "outage"
	kindLevelShift = "level_shift"
)

// family describes one kind of business metric. base returns the expected
// value and the noise standard deviation of every point; sample draws a noisy
// value around them.
type family struct {
	name      string
	n         int
	step      time.Duration
	scoreFrom int
	period    int // spacing used to keep injected anomalies apart
	// gap is the minimum number of points between injected anomalies; zero
	// means max(14, 2*period).
	gap    int
	kinds  []string
	count  int
	nonneg bool
	base   func(r *rand.Rand, n int) (expected, sigma []float64)
	sample func(r *rand.Rand, expected, sigma float64) float64
}

var weekdayShape = []float64{0.95, 1.0, 1.0, 1.05, 1.15, 0.8, 0.7}

func gaussian(r *rand.Rand, expected, sigma float64) float64 {
	return expected + sigma*r.NormFloat64()
}

func poisson(r *rand.Rand, mean, _ float64) float64 {
	if mean > 30 {
		return math.Max(0, math.Round(mean+math.Sqrt(mean)*r.NormFloat64()))
	}
	limit, k, p := math.Exp(-mean), 0.0, 1.0
	for {
		p *= r.Float64()
		if p <= limit {
			return k
		}
		k++
	}
}

// studentT3 is heavy-tailed noise with the given standard deviation.
func studentT3(r *rand.Rand, expected, sigma float64) float64 {
	chi := 0.0
	for range 3 {
		z := r.NormFloat64()
		chi += z * z
	}
	t := r.NormFloat64() / math.Sqrt(chi/3)
	// Var(t3) = 3, so divide by sqrt(3) to get unit variance.
	return expected + sigma*t/math.Sqrt(3)
}

var families = []family{
	{
		name: "daily_revenue", n: 365, step: day, scoreFrom: 42, period: 7, nonneg: true,
		kinds: []string{kindSpike, kindDrop, kindDip, kindOutage, kindLevelShift}, count: 4,
		base: func(_ *rand.Rand, n int) ([]float64, []float64) {
			e, s := make([]float64, n), make([]float64, n)
			for i := range n {
				e[i] = 10000 * math.Pow(1.0008, float64(i)) * weekdayShape[i%7]
				s[i] = 0.04 * e[i]
			}
			return e, s
		},
		sample: gaussian,
	},
	{
		name: "daily_signups", n: 300, step: day, scoreFrom: 42, period: 7, nonneg: true,
		kinds: []string{kindSpike, kindDrop, kindDip, kindLevelShift}, count: 3,
		base: func(_ *rand.Rand, n int) ([]float64, []float64) {
			e, s := make([]float64, n), make([]float64, n)
			for i := range n {
				e[i] = 200 * math.Exp(0.003*float64(i)) * weekdayShape[(i+3)%7]
				s[i] = math.Sqrt(e[i] + 0.05*e[i]*0.05*e[i])
			}
			return e, s
		},
		sample: func(r *rand.Rand, e, s float64) float64 { return math.Max(0, math.Round(gaussian(r, e, s))) },
	},
	{
		name: "hourly_traffic", n: 24 * 7 * 8, step: hour, scoreFrom: 24 * 7 * 3, period: 24, nonneg: true,
		kinds: []string{kindSpike, kindDrop, kindDip, kindOutage}, count: 5,
		base: func(_ *rand.Rand, n int) ([]float64, []float64) {
			e, s := make([]float64, n), make([]float64, n)
			for i := range n {
				h, d := i%24, (i/24)%7
				daily := 1 + 0.6*math.Sin(2*math.Pi*float64(h-9)/24)
				weekly := 1.0
				if d >= 5 {
					weekly = 0.75
				}
				e[i] = 1000 * daily * weekly
				s[i] = 0.06*e[i] + 5
			}
			return e, s
		},
		sample: gaussian,
	},
	{
		name: "sparse_refunds", n: 365, step: day, scoreFrom: 42, period: 7, nonneg: true,
		kinds: []string{kindSpike}, count: 3,
		base: func(_ *rand.Rand, n int) ([]float64, []float64) {
			e, s := make([]float64, n), make([]float64, n)
			for i := range n {
				e[i] = 1.5
				if i%7 >= 5 {
					e[i] = 0.9
				}
				s[i] = math.Sqrt(e[i])
			}
			return e, s
		},
		sample: poisson,
	},
	{
		name: "weekly_orders", n: 156, step: 7 * day, scoreFrom: 26, period: 4, nonneg: true,
		kinds: []string{kindSpike, kindDrop, kindLevelShift}, count: 3,
		base: func(r *rand.Rand, n int) ([]float64, []float64) {
			e, s := make([]float64, n), make([]float64, n)
			level := 5000.0
			for i := range n {
				level *= 1 + 0.01*r.NormFloat64()
				e[i], s[i] = level, 0.05*level
			}
			return e, s
		},
		sample: gaussian,
	},
	{
		name: "monthly_bookings", n: 96, step: 30 * day, scoreFrom: 36, period: 4, nonneg: true,
		kinds: []string{kindSpike, kindDrop}, count: 2,
		base: func(_ *rand.Rand, n int) ([]float64, []float64) {
			shape := []float64{0.8, 0.85, 1.0, 1.05, 1.1, 1.2, 1.3, 1.25, 1.05, 0.95, 0.85, 1.2}
			e, s := make([]float64, n), make([]float64, n)
			for i := range n {
				e[i] = 50000 * math.Pow(1.01, float64(i)) * shape[i%12]
				s[i] = 0.04 * e[i]
			}
			return e, s
		},
		sample: gaussian,
	},
	{
		name: "conversion_rate", n: 365, step: day, scoreFrom: 42, period: 7, nonneg: true,
		kinds: []string{kindSpike, kindDrop, kindDip, kindLevelShift}, count: 3,
		base: func(_ *rand.Rand, n int) ([]float64, []float64) {
			e, s := make([]float64, n), make([]float64, n)
			for i := range n {
				p := 0.03
				if i%7 >= 5 {
					p = 0.034
				}
				sessions := 5000 * weekdayShape[i%7]
				e[i], s[i] = p, math.Sqrt(p*(1-p)/sessions)
			}
			return e, s
		},
		sample: gaussian,
	},
	{
		name: "seasonality_drift", n: 365, step: day, scoreFrom: 42, period: 7, nonneg: true,
		kinds: []string{kindSpike, kindDrop}, count: 3,
		base: func(_ *rand.Rand, n int) ([]float64, []float64) {
			e, s := make([]float64, n), make([]float64, n)
			for i := range n {
				amplitude := 0.1 + 0.3*float64(i)/float64(n)
				e[i] = 3000 * (1 + amplitude*math.Sin(2*math.Pi*float64(i%7)/7))
				s[i] = 0.04 * e[i]
			}
			return e, s
		},
		sample: gaussian,
	},
	{
		// Incidents a few days apart, such as an outage soon after a promo
		// spike: a detector whose bands widen after the first one misses the
		// next.
		name: "clustered_incidents", n: 365, step: day, scoreFrom: 42, period: 7, gap: 3, nonneg: true,
		kinds: []string{kindSpike, kindDrop, kindOutage}, count: 8,
		base: func(_ *rand.Rand, n int) ([]float64, []float64) {
			e, s := make([]float64, n), make([]float64, n)
			for i := range n {
				e[i] = 6000 * math.Pow(1.0005, float64(i)) * weekdayShape[i%7]
				s[i] = 0.04 * e[i]
			}
			return e, s
		},
		sample: gaussian,
	},
	{
		// No anomalies, heavy-tailed noise: every flag is a false alarm.
		name: "clean_heavy_tail", n: 365, step: day, scoreFrom: 42, period: 7, nonneg: true,
		base: func(_ *rand.Rand, n int) ([]float64, []float64) {
			e, s := make([]float64, n), make([]float64, n)
			for i := range n {
				e[i] = 8000 * weekdayShape[i%7]
				s[i] = 0.04 * e[i]
			}
			return e, s
		},
		sample: studentT3,
	},
}

// FamilyNames returns the names of the synthetic metric families.
func FamilyNames() []string {
	names := make([]string, len(families))
	for i, f := range families {
		names[i] = f.name
	}
	return names
}

// Synthetic generates one series per family for each seed. The same seed
// always produces the same series.
func Synthetic(set string, seeds []uint64) []Series {
	out := make([]Series, 0, len(families)*len(seeds))
	for _, seed := range seeds {
		for fi, f := range families {
			r := rand.New(rand.NewPCG(seed, uint64(fi)+1)) //nolint:gosec // reproducible benchmark data
			out = append(out, f.generate(r, set, seed))
		}
	}
	return out
}

// magnitude draws an anomaly size in units of the noise standard deviation:
// a third are subtle, the rest clear.
func magnitude(r *rand.Rand) float64 {
	if r.Float64() < 0.3 {
		return 3 + 1.5*r.Float64()
	}
	return 4.5 + 4.5*r.Float64()
}

func (f family) generate(r *rand.Rand, set string, seed uint64) Series {
	expected, sigma := f.base(r, f.n)
	values := make([]float64, f.n)
	for i := range values {
		values[i] = f.sample(r, expected[i], sigma[i])
	}

	return Series{
		Set:       set,
		Family:    f.name,
		Name:      f.name + "_" + itoa(seed),
		Step:      f.step,
		Values:    values,
		Windows:   f.injectWindows(r, values, expected, sigma),
		ScoreFrom: f.scoreFrom,
	}
}

func (f family) injectWindows(r *rand.Rand, values, expected, sigma []float64) []Window {
	var windows []Window
	gap := f.gap
	if gap == 0 {
		gap = max(14, 2*f.period)
	}
	for attempts := 0; len(windows) < f.count && attempts < 1000; attempts++ {
		kind := f.kinds[r.IntN(len(f.kinds))]
		start := f.scoreFrom + r.IntN(f.n-f.scoreFrom-5)
		length := 1
		switch kind {
		case kindDip:
			length = 3 + r.IntN(3)
		case kindOutage:
			length = 1 + r.IntN(3)
			if f.step < day {
				length = 3 + r.IntN(4)
			}
		case kindLevelShift:
			length = max(7, f.period)
		}
		end := min(start+length-1, f.n-1)
		if overlaps(windows, start-gap, end+gap) {
			continue
		}
		windows = append(windows, Window{Start: start, End: end, Kind: kind})
		inject(r, kind, values, expected, sigma, start, end, f.nonneg)
	}
	return windows
}

func overlaps(windows []Window, start, end int) bool {
	for _, w := range windows {
		if start <= w.End && w.Start <= end {
			return true
		}
	}
	return false
}

func inject(r *rand.Rand, kind string, values, expected, sigma []float64, start, end int, nonneg bool) {
	switch kind {
	case kindSpike:
		values[start] += magnitude(r) * sigma[start]
	case kindDrop:
		values[start] -= magnitude(r) * sigma[start]
	case kindDip:
		k := 3 + 2*r.Float64()
		for i := start; i <= end; i++ {
			values[i] -= k * sigma[i]
		}
	case kindOutage:
		for i := start; i <= end; i++ {
			values[i] = 0.02 * expected[i] * r.Float64()
		}
	case kindLevelShift:
		k := 4 + 4*r.Float64()
		if r.IntN(2) == 0 {
			k = -k
		}
		for i := start; i < len(values); i++ {
			values[i] += k * sigma[i]
		}
	}
	if nonneg {
		for i := start; i < len(values); i++ {
			values[i] = math.Max(0, values[i])
		}
	}
}

func itoa(v uint64) string {
	const digits = "0123456789"
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = digits[v%10]
		v /= 10
	}
	return string(buf[i:])
}
