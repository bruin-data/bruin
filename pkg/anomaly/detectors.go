package anomaly

import (
	"math"
)

const (
	// minResiduals is how many forecast errors a detector needs before its
	// spread estimate is trusted.
	minResiduals = 7
	// minWindow is the shortest history the spread is estimated from once
	// that much data exists: eight weeks of daily data.
	minWindow = 56
	// maxWindow caps the history a detector looks at, which bounds memory and
	// time on long, high-frequency series.
	maxWindow = 1000
	// maxSeasons is how many past cycles the seasonal detectors combine.
	maxSeasons = 4
	// minSeasons is how many past cycles they need before scoring.
	minSeasons = 2
)

// window is the trailing history used for spread and level estimates.
func window(period int) int { return min(max(3*period, minWindow), maxWindow) }

var windowParams = []Param{{
	Name: "window", Auto: true, Min: 0, Max: MaxPoints, Integer: true,
	Description: "trailing buckets the expected value and spread come from; 0 uses three cycles, between 56 and 1,000",
}}

// windowOr returns the window parameter, or the default window for period
// when it is zero.
func windowOr(params map[string]float64, period int) int {
	if w := int(params["window"]); w > 0 {
		return max(w, minResiduals)
	}
	return window(period)
}

// warmup is the number of leading points that are never scored.
func warmup(period int) int { return max(14, 2*period) }

func nanSlice(n int) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = math.NaN()
	}
	return out
}

// scaleFloor keeps scores finite on series that are perfectly predictable.
func scaleFloor(scale, expected float64) float64 {
	return max(scale, 1e-6*math.Abs(expected), 1e-9)
}

// residualScaler tracks the root mean square of the most recent forecast
// errors. It is deliberately not robust: a series whose normal behavior
// includes bursts, such as request counts or CPU load, gets bands wide enough
// to contain them, while a single anomaly only widens the bands for one
// window. The benchmark found median-based spreads raise several times more
// false alarms on such series. The cost is that an extreme outlier, such as a
// day at five times the usual value, widens the bands enough to hide smaller
// anomalies until it leaves the window. Clipping outliers before they enter
// the spread fixes that but cost 6 to 50 points of NAB score without
// improving F1 on the synthetic set, including its clustered incidents.
type residualScaler struct {
	width int
	ring  []float64
	next  int
	sumSq float64
}

func newResidualScaler(width int) *residualScaler {
	return &residualScaler{width: width}
}

func (s *residualScaler) add(r float64) {
	if len(s.ring) < s.width {
		s.ring = append(s.ring, r)
	} else {
		old := s.ring[s.next]
		s.sumSq -= old * old
		s.ring[s.next] = r
		s.next = (s.next + 1) % s.width
		if s.next == 0 {
			// Subtracting large squares loses precision, so resum once per cycle.
			s.sumSq = 0
			for _, v := range s.ring {
				s.sumSq += v * v
			}
			return
		}
	}
	s.sumSq += r * r
}

func (s *residualScaler) count() int { return len(s.ring) }

func (s *residualScaler) scale() float64 {
	return math.Sqrt(max(s.sumSq, 0) / float64(len(s.ring)))
}

// forecaster predicts each value from the values before it.
type forecaster interface {
	// forecast returns the expected value of point i, or NaN when there is
	// not enough history yet.
	forecast(i int) float64
	// observe updates the state with the value of point i. expected and scale
	// are what the runner scored the point with; either may be NaN.
	observe(i int, value, expected, scale float64)
}

func runForecaster(values []float64, period int, f forecaster) (expected, scale []float64) {
	n := len(values)
	expected, scale = nanSlice(n), nanSlice(n)
	warm := warmup(period)
	scaler := newResidualScaler(window(period))
	for i, v := range values {
		e := f.forecast(i)
		sc := math.NaN()
		if !math.IsNaN(e) && scaler.count() >= minResiduals {
			sc = scaleFloor(scaler.scale(), e)
			if i >= warm {
				expected[i], scale[i] = e, sc
			}
		}
		f.observe(i, v, e, sc)
		if !math.IsNaN(e) {
			scaler.add(v - e)
		}
	}
	return expected, scale
}

// clip limits how far an outlier can pull a forecaster's state.
func clip(value, expected, scale, k float64) float64 {
	if math.IsNaN(expected) || math.IsNaN(scale) {
		return value
	}
	return min(max(value, expected-k*scale), expected+k*scale)
}

// --- zscore: trailing mean and standard deviation ---

func runZScore(values []float64, period int) (expected, scale []float64) {
	return zscore(values, period, window(period))
}

func configureZScore(params map[string]float64) func([]float64, int) ([]float64, []float64) {
	return func(values []float64, period int) ([]float64, []float64) {
		return zscore(values, period, windowOr(params, period))
	}
}

func zscore(values []float64, period, w int) (expected, scale []float64) {
	n := len(values)
	expected, scale = nanSlice(n), nanSlice(n)
	warm := warmup(period)
	sum, sumSq := 0.0, 0.0
	for i, v := range values {
		count := min(i, w)
		if i >= warm && count >= minResiduals {
			mu := sum / float64(count)
			variance := max(0, (sumSq-float64(count)*mu*mu)/float64(count-1))
			expected[i], scale[i] = mu, scaleFloor(math.Sqrt(variance), mu)
		}
		sum += v
		sumSq += v * v
		if i >= w {
			old := values[i-w]
			sum -= old
			sumSq -= old * old
		}
		if i%w == 0 {
			// Subtracting large squares loses precision, so resum once per cycle.
			sum, sumSq = 0, 0
			for _, x := range values[max(0, i+1-w) : i+1] {
				sum += x
				sumSq += x * x
			}
		}
	}
	return expected, scale
}

// --- mad and iqr: trailing median with a robust spread ---

func runMAD(values []float64, period int) (expected, scale []float64) {
	return trailingRobust(values, period, window(period), robustScale)
}

func runIQR(values []float64, period int) (expected, scale []float64) {
	return trailingRobust(values, period, window(period), iqrScale)
}

// configureRobust returns the trailing median detector with the given spread
// and window parameter.
func configureRobust(spread func(sorted []float64, center float64) float64) func(map[string]float64) func([]float64, int) ([]float64, []float64) {
	return func(params map[string]float64) func([]float64, int) ([]float64, []float64) {
		return func(values []float64, period int) ([]float64, []float64) {
			return trailingRobust(values, period, windowOr(params, period), spread)
		}
	}
}

func iqrScale(sorted []float64, center float64) float64 {
	// The interquartile range of a normal distribution is 1.349 sigma.
	if iqr := quantile(sorted, 0.75) - quantile(sorted, 0.25); iqr > 0 {
		return iqr / 1.349
	}
	return robustScale(sorted, center)
}

func trailingRobust(values []float64, period, width int, spread func(sorted []float64, center float64) float64) (expected, scale []float64) {
	n := len(values)
	expected, scale = nanSlice(n), nanSlice(n)
	warm := max(warmup(period), minResiduals)
	trailingWindows(values, width, warm, func(i int, sorted []float64) {
		center := sortedMedian(sorted)
		expected[i], scale[i] = center, scaleFloor(spread(sorted, center), center)
	})
	return expected, scale
}

// --- ewma: exponentially weighted level ---

type ewma struct {
	alpha float64
	level float64
	ready bool
}

func (f *ewma) forecast(int) float64 {
	if !f.ready {
		return math.NaN()
	}
	return f.level
}

func (f *ewma) observe(_ int, v, expected, scale float64) {
	if !f.ready {
		f.level, f.ready = v, true
		return
	}
	v = clip(v, expected, scale, 4)
	f.level += f.alpha * (v - f.level)
}

func runEWMA(values []float64, period int) (expected, scale []float64) {
	return runForecaster(values, period, &ewma{alpha: 0.1})
}

var ewmaParams = []Param{
	{Name: "alpha", Default: 0.1, Min: 0.001, Max: 1, Description: "weight of the newest bucket in the level; higher follows changes faster"},
}

func configureEWMA(params map[string]float64) func([]float64, int) ([]float64, []float64) {
	return func(values []float64, period int) ([]float64, []float64) {
		return runForecaster(values, period, &ewma{alpha: params["alpha"]})
	}
}

// --- holt_winters: additive triple exponential smoothing, damped trend ---

type holtWinters struct {
	values                  []float64
	period                  int
	alpha, beta, gamma, phi float64
	level, trend            float64
	season                  []float64
	ready                   bool
}

func (f *holtWinters) initAt() int { return 2 * f.period }

func (f *holtWinters) init() {
	p := f.period
	first, second := mean(f.values[:p]), mean(f.values[p:2*p])
	f.level = second
	f.trend = (second - first) / float64(p)
	f.season = make([]float64, p)
	for j := range p {
		f.season[j] = ((f.values[j] - first) + (f.values[p+j] - second)) / 2
	}
	// The second cycle's mean is the level at its middle; move it to its end.
	f.level += f.trend * float64(p-1) / 2
	f.ready = true
}

func (f *holtWinters) forecast(i int) float64 {
	if i < f.initAt() {
		return math.NaN()
	}
	if !f.ready {
		f.init()
	}
	return f.level + f.phi*f.trend + f.season[i%f.period]
}

func (f *holtWinters) observe(i int, v, expected, scale float64) {
	if !f.ready {
		return
	}
	v = clip(v, expected, scale, 3)
	phase := i % f.period
	level := f.alpha*(v-f.season[phase]) + (1-f.alpha)*(f.level+f.phi*f.trend)
	f.trend = f.beta*(level-f.level) + (1-f.beta)*f.phi*f.trend
	f.season[phase] = f.gamma*(v-level) + (1-f.gamma)*f.season[phase]
	f.level = level
}

func runHoltWinters(values []float64, period int) (expected, scale []float64) {
	return runForecaster(values, period, &holtWinters{
		values: values, period: max(period, 1),
		alpha: 0.2, beta: 0.02, gamma: 0.1, phi: 0.98,
	})
}

var holtWintersParams = []Param{
	{Name: "alpha", Default: 0.2, Min: 0.001, Max: 1, Description: "smoothing of the level; higher follows changes faster"},
	{Name: "beta", Default: 0.02, Min: 0, Max: 1, Description: "smoothing of the trend"},
	{Name: "gamma", Default: 0.1, Min: 0, Max: 1, Description: "smoothing of the seasonal pattern"},
	{Name: "phi", Default: 0.98, Min: 0, Max: 1, Description: "damping of the trend; 1 keeps it undamped"},
}

func configureHoltWinters(params map[string]float64) func([]float64, int) ([]float64, []float64) {
	return func(values []float64, period int) ([]float64, []float64) {
		return runForecaster(values, period, &holtWinters{
			values: values, period: max(period, 1),
			alpha: params["alpha"], beta: params["beta"], gamma: params["gamma"], phi: params["phi"],
		})
	}
}

// --- seasonal_naive: median of the same phase in recent cycles ---

type seasonalNaive struct {
	values []float64
	period int
}

func (f *seasonalNaive) forecast(i int) float64 {
	lags := seasonalLags(i, f.period, 0)
	if lags == nil {
		return math.NaN()
	}
	past := make([]float64, len(lags))
	for k, j := range lags {
		past[k] = f.values[j]
	}
	return median(past)
}

func (f *seasonalNaive) observe(int, float64, float64, float64) {}

func runSeasonalNaive(values []float64, period int) (expected, scale []float64) {
	return runForecaster(values, period, &seasonalNaive{values: values, period: period})
}

// seasonalLags returns the indices of the same phase as i in up to maxSeasons
// earlier cycles, all at or after first, or nil when fewer than minSeasons
// are available. A non-seasonal series uses the last week of points instead.
func seasonalLags(i, period, first int) []int {
	step, most, least := period, maxSeasons, minSeasons
	if period <= 1 {
		step, most, least = 1, 7, 7
	}
	var lags []int
	for k := 1; k <= most && i-k*step >= first; k++ {
		lags = append(lags, i-k*step)
	}
	if len(lags) < least {
		return nil
	}
	return lags
}

// --- stl: robust level plus seasonal offset ---

// stl splits each value into a level, the median of the last cycle, and a
// seasonal offset, the median gap between value and level at the same phase
// in recent cycles. A trailing median lags a trend by the same amount at every
// point, so the seasonal offset absorbs that lag and the forecast stays
// unbiased on linear trends. On non-seasonal series the offset is the median
// gap over the last week, which corrects the same lag.
type stl struct {
	values []float64
	width  int
	period int
	levels []float64
	recent sortedWindow
}

func (f *stl) forecast(i int) float64 {
	f.levels[i] = math.NaN()
	if i >= f.width {
		f.levels[i] = f.recent.median()
	}
	lags := seasonalLags(i, f.period, f.width)
	if lags == nil {
		return math.NaN()
	}
	gaps := make([]float64, len(lags))
	for k, j := range lags {
		gaps[k] = f.values[j] - f.levels[j]
	}
	return f.levels[i] + median(gaps)
}

func (f *stl) observe(i int, v, _, _ float64) {
	f.recent.add(v)
	if i >= f.width {
		f.recent.remove(f.values[i-f.width])
	}
}

func runSTL(values []float64, period int) (expected, scale []float64) {
	return runForecaster(values, period, &stl{
		values: values, period: period, width: max(period, 7),
		levels: make([]float64, len(values)),
	})
}

// --- ensemble: median of the seasonal forecasters ---

func runEnsemble(values []float64, period int) (expected, scale []float64) {
	runs := []func([]float64, int) ([]float64, []float64){runSTL, runHoltWinters, runSeasonalNaive}
	expectations := make([][]float64, len(runs))
	scales := make([][]float64, len(runs))
	for k, run := range runs {
		expectations[k], scales[k] = run(values, period)
	}
	n := len(values)
	expected, scale = nanSlice(n), nanSlice(n)
	e := make([]float64, len(runs))
	s := make([]float64, len(runs))
	for i := range n {
		ready := true
		for k := range runs {
			e[k], s[k] = expectations[k][i], scales[k][i]
			ready = ready && !math.IsNaN(e[k])
		}
		if ready {
			expected[i], scale[i] = median(e), median(s)
		}
	}
	return expected, scale
}
