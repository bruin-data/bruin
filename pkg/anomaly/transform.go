package anomaly

import (
	"math"
	"slices"
)

// Infer the count resolution before transforming. Small counts need a
// linear model: log-like distances make the last step to zero enormous.
func transformMetric(values []float64, period int) ([]float64, func(float64) float64, float64) {
	if len(values) < 14 {
		return values, nil, 0
	}
	prefix := slices.Clone(values[:14])
	slices.Sort(prefix)
	level := sortedMedian(prefix)
	if prefix[0] <= 0 || prefix[13]-prefix[0] < 1e-5*level || slices.IsSorted(values[:14]) {
		return values, nil, 0
	}
	step := math.Inf(1)
	last := 0.0
	for _, v := range prefix {
		if v > last {
			step = min(step, v-last)
		}
		last = v
	}
	counts, integers := true, true
	for _, v := range prefix {
		counts = counts && math.Abs(v/step-math.Round(v/step)) < 1e-7
		integers = integers && v == math.Round(v)
	}
	if integers && level < 6 {
		return values, nil, 0
	}
	hourly := (period == 24 || period == 168) && len(values) >= 2*period && slices.Min(values[:2*period]) > 0
	if hourly {
		history := values[:min(2*period, 168)]
		// Logging an additive weekly swing distorts the daily waveform.
		// Stay linear when the weekly component outweighs the noise and
		// the series stays well away from zero.
		_, sd, weights, smooth := fitHourly(history)
		weekly := math.Hypot(weights[2], weights[3]) / math.Sqrt(float64(len(history)))
		if smooth && weekly > sd && slices.Max(history) < 5*slices.Min(history) {
			return values, nil, 0
		}
	}
	if integers {
		step = 1
	} else if !counts || level/step < 6 || level/step >= 100 {
		if !hourly {
			return values, nil, 0
		}
		step = 0
	}
	// Continue along the tangent outside the observed regime. Extrapolating
	// a log interval exponentially through a level change can put the upper
	// bound orders of magnitude beyond anything the metric has ever seen.
	scale := 0.001 * level
	cut := 100 * level
	// If even the upper quartile is beyond the log region, the metric
	// routinely alternates between idle and busy. Fit both states linearly.
	if quantile(prefix, 0.75) > cut {
		return values, nil, 0
	}
	join := math.Asinh(cut / scale)
	slope := math.Hypot(cut, scale)
	model := make([]float64, len(values))
	for i, v := range values {
		if math.Abs(v) > cut {
			model[i] = math.Copysign(join+(math.Abs(v)-cut)/slope, v)
		} else {
			model[i] = math.Asinh(v / scale)
		}
	}
	return model, func(v float64) float64 {
		if math.Abs(v) > join {
			return math.Copysign(cut+(math.Abs(v)-join)*slope, v)
		}
		return scale * math.Sinh(v)
	}, step
}

// scaledAsinh behaves like a log far from zero but accepts zeros and negative
// metrics. Estimate its linear range only from the 14 unscored observations.
func scaledAsinh(fraction float64) func([]float64) ([]float64, func(float64) float64) {
	return func(values []float64) ([]float64, func(float64) float64) {
		if len(values) < 14 {
			return values, nil
		}
		scale := math.Abs(median(values[:14])) * fraction
		if scale == 0 {
			scale = 1
		}
		model := make([]float64, len(values))
		for i, v := range values {
			model[i] = math.Asinh(v / scale)
		}
		return model, func(v float64) float64 {
			return min(math.MaxFloat64, max(-math.MaxFloat64, scale*math.Sinh(v)))
		}
	}
}
