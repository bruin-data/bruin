package anomaly

import "math"

func runCalibratedAR(values []float64, period int) forecast {
	model, inverse, step := transformMetric(values, period)
	expected, initialScale := runTailWinters(model, period)
	if period == 7 && len(model) > 21 {
		// For week four, estimate each weekday from all three observed
		// weeks. Pool the 14 within-day degrees of freedom. Predicting a
		// new value adds the variance of its three-sample mean (1/3).
		var variance float64
		for j := range period {
			a, b, c := model[j], model[j+7], model[j+14]
			mu := (a + b + c) / 3
			variance += (a-mu)*(a-mu) + (b-mu)*(b-mu) + (c-mu)*(c-mu)
			if j+21 < len(expected) {
				expected[j+21] = mu
			}
		}
		initialScale[21] = max(1e-12, math.Sqrt(variance/14*4/3))
	}
	f := forecast{model: model, expected: expected, inverse: inverse}
	f.down = calibrate(model, expected, initialScale, period)
	f.up = f.down
	if period == 24 || period == 168 {
		f.hourlyCycle()
	}
	if period == 1 || period == 7 {
		f.checkDrift(period)
	}
	if inverse != nil {
		f.trafficBands(values, period)
		if step > 0 {
			f.smallCounts(values, step)
		}
	} else if period == 1 {
		// A nondecreasing counter has noise in its increments, even
		// when its level has been flat for most of the warmup.
		var increases int
		for i, v := range values {
			if v < 0 || math.Trunc(v) != v || (i > 0 && values[i-1] > v) {
				break
			}
			if i > 0 && v > values[i-1] {
				increases++
			}
			if i+1 < len(values) && i >= 13 && increases >= 2 {
				rate := (v - values[i-7]) / 7
				expected[i+1] = v + rate
				f.down[i+1] = max(f.down[i+1], math.Sqrt(rate)+0.5)
			}
		}
	}
	return f
}

// A busy prefix can give way to ordinary single-digit counts. Below eight
// events per bucket a Poisson zero is more likely than a 3.5σ lower tail.
// Recheck the rate and count resolution before scoring each bucket.
func (f *forecast) smallCounts(values []float64, step float64) {
	trailingWindows(values, 32, 14, func(i int, past []float64) {
		// One isolated spike should not switch the forecast back to log
		// units for the rest of the window.
		last := len(past) - 1
		if past[last] > 4*max(step, past[last-1]) {
			past = past[:last]
		}
		mu := mean(past)
		if mu >= 8*step || past[0] < 0 || !f.ready(i) {
			return
		}
		var ss float64
		for _, v := range past {
			if math.Abs(v/step-math.Round(v/step)) > 1e-7 {
				return
			}
			ss += (v - mu) * (v - mu)
		}
		// Allow extra spread for bursty counts, but never less than the
		// count-noise floor used for an initially quiet metric.
		floor := step * (math.Sqrt(max(mu/step, 1)) + 0.5)
		sd := max(1.5*math.Sqrt(ss/float64(len(past))), floor)
		if f.linear == nil {
			f.linear = make([]bool, len(values))
		}
		f.linear[i] = true
		f.model[i], f.expected[i] = values[i], mu
		f.down[i], f.up[i] = sd, sd
	})
}

// A one-step forecast follows a ramp. Pull it back toward the preceding
// four weeks only when at least six days agree on the direction and there
// was no isolated shock that could explain the change in weekly means.
func (f *forecast) checkDrift(period int) {
	for i := 56; i < len(f.model); i++ {
		// In a persistent series the latest level is itself a good
		// predictor, unless it was an isolated shock.
		if period == 1 && autocorrelation(f.model[i-56:i-7], 1) > 0.55 {
			if math.Abs(f.model[i-1]-f.expected[i-1]) < 3.5*f.down[i-1] {
				f.expected[i] = (f.expected[i] + f.model[i-1]) / 2
			}
			continue
		}
		shift := mean(f.model[i-7:i]) - mean(f.model[i-35:i-7])
		if math.Abs(shift) <= 2*f.down[i-7] || math.Abs(shift) >= 5*f.down[i-7] {
			continue
		}
		var agree int
		for j := i - 35; j < i; j++ {
			if math.Abs(f.model[j]-f.expected[j]) > 3.5*f.down[j] {
				agree = 0
				break
			}
			if j >= i-7 && (f.model[j]-f.model[j-14])*shift > 0 {
				agree++
			}
		}
		if agree < 6 {
			continue
		}
		// A random walk often moves by several one-step errors in a
		// week. Only test for drift against a stable earlier baseline.
		var changes [35]float64
		for k := range changes {
			changes[k] = f.model[i-49+k] - f.model[i-56+k]
		}
		if autocorrelation(changes[:], 1) < 0.4 {
			f.expected[i] -= 0.7 * shift
		}
	}
}

// Bursty traffic has a longer upper tail. Widen the upper band above
// about 11% log spread, while keeping outages visible on the lower side.
func (f *forecast) trafficBands(values []float64, period int) {
	f.up = nanSlice(len(f.model))
	var typical float64
	var seen int
	lastZero := -128
	for i, sd := range f.down {
		if math.IsNaN(sd) {
			continue
		}
		f.up[i] = max(sd, min(1, 4*sd-0.33))
		// Low days can dominate the log spread. For independent sales
		// without extreme highs, estimate the upward move in the original
		// units and convert one standard deviation to a log distance.
		if period == 1 && sd > 0.15 && i >= 64 && i-lastZero >= 64 {
			x := values[max(0, i-128):i]
			mu := mean(x)
			var ss, high float64
			for _, v := range x {
				ss += (v - mu) * (v - mu)
				high = max(high, v-mu)
			}
			sigma := math.Sqrt(ss / float64(len(x)))
			if mu > 0 && high < 4*sigma && math.Abs(autocorrelation(x, 1)) < 0.35 {
				f.up[i] = min(sd, max(0.15, math.Log1p(sigma/mu)))
			}
		}
		if f.expected[i] > 4 {
			f.down[i] = min(sd, 1)
			// If zeros recur amid large relative errors, require a
			// second empty bucket before treating this as an outage.
			if i-lastZero < 128 && typical > 0.3 && f.model[i-1] > 0 {
				f.down[i] = max(sd, f.expected[i]/3)
			}
		}
		if f.model[i] == 0 {
			lastZero = i
		}
		seen++
		typical += (min(1, math.Abs(f.model[i]-f.expected[i])) - typical) / float64(min(seen, 64))
	}
}

// Blend predictions rather than scores: each detector has a different
// notion of surprise. Use the AR forecast alone until all three are ready.
func runCalibratedBlend(values []float64, period int) ([]float64, []float64) {
	expected, initialScale := runTailWinters(values, period)
	shape, _ := runShape(values, period)
	level := changeForecast(values, period)
	for i, e := range expected {
		if !math.IsNaN(shape[i]) && !math.IsNaN(level[i]) {
			expected[i] += 0.1*(level[i]-e) + 0.1*(shape[i]-e)
		}
	}
	return expected, calibrate(values, expected, initialScale, 0)
}
