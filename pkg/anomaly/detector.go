// Package anomaly detects anomalies in metric time series. Every detector is
// causal: the score of a point only uses the points before it, so the latest
// point of a series is judged exactly as a monitoring job would judge it.
//
// Detectors forecast an expected value for each point and measure the spread
// of their recent forecast errors. Scores measure distance in units of that
// spread. Calibrated AR uses a logarithmic tail beyond ten units. Positive
// scores are spikes and negative scores are drops. A point is an anomaly
// when |score| reaches the threshold.
package anomaly

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
)

// Method names a detection model.
type Method string

const (
	MethodZScore          Method = "zscore"
	MethodMAD             Method = "mad"
	MethodIQR             Method = "iqr"
	MethodEWMA            Method = "ewma"
	MethodHoltWinters     Method = "holt_winters"
	MethodSeasonalNaive   Method = "seasonal_naive"
	MethodSTL             Method = "stl"
	MethodEnsemble        Method = "ensemble"
	MethodTailWinters     Method = "tail_winters"
	MethodChangePoint     Method = "change_point"
	MethodCalibratedAR    Method = "calibrated_ar"
	MethodCalibratedBlend Method = "calibrated_blend"
)

// DefaultMethod is the method with the best tuning F1 in pkg/anomaly/eval
// when business metrics and server KPIs count equally.
const DefaultMethod = MethodCalibratedAR

// Options configures a detection run.
type Options struct {
	// Period is the seasonal period in points. Zero detects it from
	// PeriodCandidates; one disables seasonality.
	Period int
	// PeriodCandidates are the seasonal periods to try when Period is zero,
	// such as 7 for daily data with a weekly cycle. See PeriodCandidates.
	PeriodCandidates []int
	// Threshold is the minimum |score| of an anomaly. Zero uses the method's
	// default threshold.
	Threshold float64
	// Direction limits anomalies to spikes or drops. Empty means both.
	Direction Direction
	// MinChange is the smallest |value - expected| / |expected| of an
	// anomaly, such as 0.1 for 10%. A point whose expected value is zero
	// passes.
	MinChange float64
	// MinDelta is the smallest |value - expected| of an anomaly, in the
	// metric's units.
	MinDelta float64
	// Params sets the method's parameters by name. See Params.
	Params map[string]float64
}

// Direction is the kind of deviation that counts as an anomaly.
type Direction string

const (
	DirectionBoth  Direction = "both"
	DirectionSpike Direction = "spike"
	DirectionDrop  Direction = "drop"
)

// ParseDirection returns the direction with the given name; an empty name is
// both directions.
func ParseDirection(name string) (Direction, error) {
	switch d := Direction(strings.TrimSpace(strings.ToLower(name))); d {
	case "", DirectionBoth:
		return DirectionBoth, nil
	case DirectionSpike, DirectionDrop:
		return d, nil
	}
	return "", fmt.Errorf("unknown anomaly direction %q; valid directions: both, spike, drop", name)
}

// Param is a tunable parameter of a detection method.
type Param struct {
	Name        string  `json:"name"`
	Description string  `json:"description"`
	Default     float64 `json:"default"`
	// Auto is true when the default depends on the series, such as a window
	// of three seasonal cycles. Default is then zero.
	Auto     bool    `json:"auto,omitempty"`
	Min, Max float64 `json:"-"`
	// Integer parameters only accept whole numbers.
	Integer bool `json:"-"`
}

// Params returns the parameters a method accepts in Options.Params.
func Params(m Method) []Param {
	return methods[m].params
}

func (m method) runner(params map[string]float64) func(values []float64, period int) (expected, scale []float64) {
	if len(params) == 0 || m.configure == nil {
		return m.run
	}
	values := make(map[string]float64, len(m.params))
	for _, p := range m.params {
		values[p.Name] = p.Default
		if v, ok := params[p.Name]; ok {
			values[p.Name] = v
		}
	}
	return m.configure(values)
}

// Validate reports whether opts are valid for method m, without data.
func Validate(m Method, opts Options) error {
	if _, ok := methods[m]; !ok {
		return fmt.Errorf("unknown anomaly detection method %q", m)
	}
	if _, err := ParseDirection(string(opts.Direction)); err != nil {
		return err
	}
	switch {
	case opts.Threshold < 0:
		return errors.New("the threshold of an anomaly must be positive")
	case opts.Period < 0:
		return errors.New("the seasonal period cannot be negative")
	case opts.MinChange < 0 || opts.MinDelta < 0:
		return errors.New("the minimum change and delta of an anomaly cannot be negative")
	}
	return validateParams(m, opts.Params)
}

func validateParams(m Method, params map[string]float64) error {
	accepted := methods[m].params
	for name, v := range params {
		i := slices.IndexFunc(accepted, func(p Param) bool { return p.Name == name })
		if i < 0 {
			if len(accepted) == 0 {
				return fmt.Errorf("method %s takes no parameters, got %q", m, name)
			}
			names := make([]string, len(accepted))
			for j, p := range accepted {
				names[j] = p.Name
			}
			return fmt.Errorf("unknown parameter %q for method %s; valid parameters: %s", name, m, strings.Join(names, ", "))
		}
		p := accepted[i]
		switch {
		case math.IsNaN(v) || v < p.Min || v > p.Max:
			return fmt.Errorf("parameter %s of method %s must be between %g and %g, got %g", name, m, p.Min, p.Max, v)
		case p.Integer && v != math.Trunc(v):
			return fmt.Errorf("parameter %s of method %s must be a whole number, got %g", name, m, v)
		}
	}
	return nil
}

// Point is the detection result for one input value.
type Point struct {
	Value    float64 `json:"value"`
	Expected float64 `json:"expected"`
	Lower    float64 `json:"lower"`
	Upper    float64 `json:"upper"`
	Score    float64 `json:"score"`
	Anomaly  bool    `json:"anomaly"`
	// Warmup is true for the first points, which have too little history to
	// score. Their Expected, Lower, Upper, and Score are zero.
	Warmup bool `json:"warmup,omitempty"`
}

// Result is the detection result for a whole series.
type Result struct {
	Method    Method  `json:"method"`
	Period    int     `json:"period"`
	Threshold float64 `json:"threshold"`
	Points    []Point `json:"points"`
}

type method struct {
	threshold float64
	run       func(values []float64, period int) (expected, scale []float64)
	transform func(values []float64) (transformed []float64, inverse func(float64) float64)
	// params lists what configure accepts. configure returns run with the
	// given parameters, which always include every one of params.
	params    []Param
	configure func(params map[string]float64) func(values []float64, period int) (expected, scale []float64)
}

// Keep scores in model units. Only Detect needs the inverse to report
// predictions and bounds in the metric's original units.
type forecast struct {
	model, expected, down, up []float64
	inverse                   func(float64) float64
	linear                    []bool // points forecast directly in the metric's units
}

func (f *forecast) ready(i int) bool {
	return !math.IsNaN(f.expected[i]) && !math.IsNaN(f.down[i])
}

// Above this point the ratio can be dominated by roundoff in a nearly
// constant baseline. Keep the ordering without suggesting millions of
// meaningful standard deviations, or tying the band to an arbitrary offset.
const scoreKnee = 10

func (m Method) score(f forecast, i int) float64 {
	d := f.model[i] - f.expected[i]
	sd := f.up[i]
	if d < 0 {
		sd = f.down[i]
	}
	z := d / sd
	if m == MethodCalibratedAR && math.Abs(z) > scoreKnee {
		return math.Copysign(scoreKnee+math.Log1p(math.Abs(z)-scoreKnee), z)
	}
	return z
}

func (m Method) fit(values []float64, period int, params map[string]float64) forecast {
	if m == MethodCalibratedAR {
		return runCalibratedAR(values, period)
	}
	spec := methods[m]
	f := forecast{model: values}
	if spec.transform != nil {
		f.model, f.inverse = spec.transform(values)
	}
	f.expected, f.down = spec.runner(params)(f.model, period)
	f.up = f.down
	return f
}

// methods holds each method and its default threshold.
var methods = map[Method]method{
	MethodZScore:          {threshold: 3, run: runZScore, params: windowParams, configure: configureZScore},
	MethodMAD:             {threshold: 3.5, run: runMAD, params: windowParams, configure: configureRobust(robustScale)},
	MethodIQR:             {threshold: 3.5, run: runIQR, params: windowParams, configure: configureRobust(iqrScale)},
	MethodEWMA:            {threshold: 2.5, run: runEWMA, params: ewmaParams, configure: configureEWMA},
	MethodHoltWinters:     {threshold: 3.5, run: runHoltWinters, params: holtWintersParams, configure: configureHoltWinters},
	MethodSeasonalNaive:   {threshold: 3.5, run: runSeasonalNaive},
	MethodSTL:             {threshold: 3.5, run: runSTL},
	MethodEnsemble:        {threshold: 3, run: runEnsemble},
	MethodTailWinters:     {threshold: 3.5, run: runTailWinters, transform: transformCounts},
	MethodShape:           {threshold: 4, run: runShape},
	MethodChangePoint:     {threshold: 3.5, run: runChangePoint, transform: transformCounts},
	MethodCalibratedAR:    {threshold: 3.5},
	MethodCalibratedBlend: {threshold: 4, run: runCalibratedBlend, transform: transformCounts},
}

// Methods returns every method name, sorted.
func Methods() []Method {
	names := make([]Method, 0, len(methods))
	for name := range methods {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool { return names[i] < names[j] })
	return names
}

// ParseMethod returns the method with the given name; an empty name is the
// default method.
func ParseMethod(name string) (Method, error) {
	name = strings.TrimSpace(strings.ToLower(name))
	if name == "" || name == "auto" {
		return DefaultMethod, nil
	}
	if _, ok := methods[Method(name)]; ok {
		return Method(name), nil
	}
	valid := make([]string, 0, len(methods))
	for _, m := range Methods() {
		valid = append(valid, string(m))
	}
	return "", fmt.Errorf("unknown anomaly detection method %q; valid methods: auto, %s", name, strings.Join(valid, ", "))
}

// DefaultThreshold returns the default |score| threshold of a method.
func DefaultThreshold(m Method) float64 {
	return methods[m].threshold
}

// Detect scores every value of a series with the given method. Values must be
// finite and evenly spaced in time.
func Detect(m Method, values []float64, opts Options) (*Result, error) {
	spec, ok := methods[m]
	if !ok {
		return nil, fmt.Errorf("unknown anomaly detection method %q", m)
	}
	for i, v := range values {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("value %d is not a finite number", i)
		}
	}
	if err := Validate(m, opts); err != nil {
		return nil, err
	}
	direction, _ := ParseDirection(string(opts.Direction))
	threshold := opts.Threshold
	if threshold <= 0 {
		threshold = spec.threshold
	}
	width := threshold
	if m == MethodCalibratedAR && threshold > scoreKnee {
		width = scoreKnee + math.Expm1(threshold-scoreKnee)
	}

	period := max(1, opts.Period)
	f := m.fit(values, period, opts.Params)
	var pending forecast
	result := &Result{Method: m, Threshold: threshold, Points: make([]Point, len(values))}
	// Reconsider seasonality when a candidate first has three cycles and
	// whenever that history doubles. Never rescore earlier observations
	// with a period inferred from their future.
	var checkpoints []int
	if opts.Period <= 0 {
		for _, p := range opts.PeriodCandidates {
			if p >= 2 && p <= len(values)/3 {
				for n := 3 * p; n < len(values); n *= 2 {
					checkpoints = append(checkpoints, n)
				}
			}
		}
		sort.Ints(checkpoints)
	}
	for i, v := range values {
		if len(checkpoints) > 0 && checkpoints[0] == i {
			for len(checkpoints) > 0 && checkpoints[0] == i {
				checkpoints = checkpoints[1:]
			}
			if next := DetectPeriod(values[:i], opts.PeriodCandidates); next != period {
				period = next
				pending = m.fit(values, period, opts.Params)
			}
		}
		// Some methods need more than three cycles for their error
		// history. Keep scoring with the previous fit until then.
		if pending.expected != nil && (result.Points[i-1].Warmup || pending.ready(i)) {
			f, pending = pending, forecast{}
		}
		p := Point{Value: v}
		if !f.ready(i) {
			p.Warmup = true
		} else {
			p.Expected = f.expected[i]
			p.Score = m.score(f, i)
			p.Lower = p.Expected - width*f.down[i]
			p.Upper = p.Expected + width*f.up[i]
			if f.inverse != nil && (f.linear == nil || !f.linear[i]) {
				p.Expected = f.inverse(p.Expected)
				p.Lower = f.inverse(p.Lower)
				p.Upper = f.inverse(p.Upper)
			}
			// A custom threshold deep in the log tail can expand beyond
			// the representable range of the metric.
			p.Lower = max(-math.MaxFloat64, p.Lower)
			p.Upper = min(math.MaxFloat64, p.Upper)
			deviation := math.Abs(p.Value - p.Expected)
			p.Anomaly = math.Abs(p.Score) >= threshold &&
				(direction == DirectionBoth || (direction == DirectionSpike) == (p.Score > 0)) &&
				deviation >= opts.MinDelta &&
				(p.Expected == 0 || deviation >= opts.MinChange*math.Abs(p.Expected))
		}
		result.Points[i] = p
	}
	result.Period = period
	return result, nil
}

// Scores returns the signed score of every value, with NaN for warm-up
// points. The benchmark uses it to sweep thresholds without rerunning.
func Scores(m Method, values []float64, period int) ([]float64, error) {
	_, ok := methods[m]
	if !ok {
		return nil, fmt.Errorf("unknown anomaly detection method %q", m)
	}
	f := m.fit(values, max(1, period), nil)
	scores := make([]float64, len(values))
	for i := range scores {
		scores[i] = m.score(f, i)
	}
	return scores, nil
}

// PeriodCandidates returns the seasonal periods worth testing for a series
// with the given spacing between points: the daily and weekly cycles, and the
// yearly cycle for weekly, monthly and quarterly data.
func PeriodCandidates(step time.Duration) []int {
	const day = 24 * time.Hour
	switch {
	case step <= 0:
		return nil
	case step == 7*day:
		return []int{52}
	case step >= 85*day && step <= 95*day: // quarter
		return []int{4}
	case step >= 28*day && step <= 31*day: // month
		return []int{12}
	}
	var out []int
	for _, cycle := range []time.Duration{day, 7 * day} {
		if cycle%step == 0 && cycle/step >= 2 {
			out = append(out, int(cycle/step))
		}
	}
	return out
}

// minSeasonalStrength is the autocorrelation a candidate period needs, after
// removing the trend, to count as seasonal.
const minSeasonalStrength = 0.3

// DetectPeriod returns the candidate period with the strongest
// autocorrelation once the trend is removed, or 1 when none is seasonal. A
// period needs at least three full cycles of data.
func DetectPeriod(values []float64, candidates []int) int {
	// A few dozen independent observations can easily have a sample
	// correlation of 0.3 by chance.
	best, bestStrength := 1, max(minSeasonalStrength, 2.3/math.Sqrt(float64(len(values))))
	for _, p := range candidates {
		if p < 2 || p > len(values)/3 {
			continue
		}
		// A centered median over one full cycle follows the trend but not the
		// cycle itself, so subtracting it leaves the seasonal pattern.
		trend := centeredRollingMedian(values, p|1)
		detrended := make([]float64, len(values))
		for i, v := range values {
			detrended[i] = v - trend[i]
		}
		// Clip outliers, so a single extreme day cannot dominate the
		// autocorrelation and hide the cycle.
		center := median(detrended)
		limit := 3 * robustScale(detrended, center)
		var energy float64
		for i, d := range detrended {
			detrended[i] = min(max(d, center-limit), center+limit)
			energy += (detrended[i] - center) * (detrended[i] - center)
		}
		if strength := autocorrelation(detrended, p); strength > bestStrength {
			best, bestStrength = p, strength
		}
		// With only a few cycles, the unpaired ends dilute the lag
		// correlation. Check how well phase means explain the data.
		if best == 1 && len(values) < 6*p {
			mu := mean(values)
			var explained, total float64
			for j := range p {
				var sum, n float64
				for i := j; i < len(values); i += p {
					d := values[i] - mu
					total += d * d
					sum += d
					n++
				}
				explained += sum * sum / n
			}
			if explained > 0.74*total {
				best = p
			}
		}
		// Anticorrelation on other days can hide a weekly peak. Accept
		// one phase if its mean alone explains most of the variation.
		if best == 1 && p >= 5 {
			for j := range p {
				var sum float64
				var n int
				for i := j; i < len(values); i += p {
					sum += detrended[i] - center
					n++
				}
				if sum*sum > 0.55*energy*float64(n) {
					best = p
					break
				}
			}
		}
	}
	return best
}
