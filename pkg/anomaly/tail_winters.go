package anomaly

import "math"

// Traffic counts often vary by a factor rather than by a fixed amount.
// Only infer dense counts from the unscored prefix. Leave signed metrics,
// sparse counts and fractional rates in their original units.
func transformCounts(values []float64) ([]float64, func(float64) float64) {
	for _, v := range values[:min(14, len(values))] {
		if v <= 0 || v != math.Trunc(v) {
			return values, nil
		}
	}
	return scaledAsinh(0.001)(values)
}

// runTailWinters pairs a damped seasonal forecast with two estimates of
// surprise: clipped RMS for ordinary noise and block maxima for recurring
// bursts. One large spike alone cannot widen the latter band.
func runTailWinters(values []float64, period int) (expected, scale []float64) {
	expected, scale = nanSlice(len(values)), nanSlice(len(values))
	p := max(1, period)
	if p > len(values)/2 {
		return expected, scale
	}
	f := holtWinters{values: values, period: p}
	f.init()
	if p == 1 {
		f.trend = 0
	}
	// Remove within-cycle growth from the initial seasonal profile.
	for j := range f.season {
		f.season[j] -= f.trend * (float64(j) - float64(p-1)/2)
	}

	var tail residualPeaks
	var ar residualAR
	var weekly [7]float64
	var cycleSum, variance float64
	var streak int
	for i := 2 * p; i < len(values); i++ {
		n, phase, day := i-2*p, i%p, (i/p)%7
		f.trend *= 0.95
		f.level += f.trend
		forecast := f.level + f.season[phase]
		// A busy hour tends to vary more in absolute units. Shrink the
		// ratio toward one and bound it for levels close to zero.
		unit := 1.0
		if f.level > 0 {
			unit = 0.2 + 0.8*min(max(forecast/f.level, 0.3), 2)
		}
		forecast += weekly[day] * unit
		correction := ar.predict()
		rms := max(math.Sqrt(variance), 1e-14*math.Abs(forecast), 1e-12)
		if n >= minResiduals && i >= warmup(p) {
			expected[i] = forecast + unit*correction
			scale[i] = unit * max(rms, tail.floor(n, p))
		}

		r := (values[i]-forecast)/unit - correction
		tail.add(n, math.Abs(r))
		// Clip isolated excursions, but let the model catch up when a
		// series leaves a flat stretch or changes level permanently.
		if math.Abs(r) > 3*rms {
			streak++
		} else {
			streak = 0
		}
		if streak >= 4 {
			rms = max(rms, math.Abs(r)/2.5)
		}
		if n >= minResiduals {
			if p < 24 && streak == 1 && math.Abs(r) > 5*rms {
				r = 0
			}
			r = clip(r, 0, rms, 2.5)
			ar.learn(r, rms)
		}
		variance += (r*r - variance) / float64(min(n+1, 64))
		// Learn seasonality from the original (clipped) deviation, not
		// just the part the short-term predictor could not explain.
		r += correction
		copy(ar.lags[1:], ar.lags[:])
		ar.lags[0] = r
		if p >= 24 {
			// For subdaily traffic, learn a shared offset across all hours
			// of each weekday instead of fitting 168 independent hours.
			cycleSum += r
			if phase == p-1 {
				weekly[day] += 0.75 * cycleSum / float64(p)
				cycleSum = 0
			}
			f.level += 0.25 * r / float64(p)
		} else {
			f.level += 0.1 * r
			f.trend += 0.01 * r
		}
		if p > 1 {
			f.season[phase] += 0.15 * r * unit
		}
	}
	return expected, scale
}

// residualAR learns short-term structure left over after removing trend
// and seasonality. Normalized LMS scales the update by the energy of the
// predictor inputs, with a noise floor to keep quiet stretches stable.
type residualAR struct {
	lags, weights [16]float64
	energy        float64
}

func (a *residualAR) predict() float64 {
	var prediction, limit float64
	a.energy = 0
	for j, x := range a.lags {
		prediction += a.weights[j] * x
		a.energy += x * x
		limit = max(limit, math.Abs(x))
	}
	return min(max(prediction, -limit), limit)
}

func (a *residualAR) learn(err, rms float64) {
	gain := 0.1 * err / (a.energy + float64(len(a.lags))*rms*rms)
	for j, x := range a.lags {
		a.weights[j] = 0.9999*a.weights[j] + gain*x
	}
}

// residualPeaks keeps the four largest peaks of non-overlapping blocks.
// Group neighboring errors so a single outage counts as one burst in a
// block. Older peaks decay as new blocks arrive.
type residualPeaks struct {
	block float64
	top   [4]float64
}

func (t *residualPeaks) add(n int, magnitude float64) {
	t.block = max(t.block, magnitude)
	if (n+1)%16 != 0 {
		return
	}
	for i, old := range t.top {
		old *= 0.999
		t.top[i], t.block = max(old, t.block), min(old, t.block)
	}
	t.block = 0
}

func (t *residualPeaks) floor(n, period int) float64 {
	// Trust the empirical tail gradually as independent cycles accumulate.
	weight := math.Sqrt(float64(n) / (float64(n) + 1024*float64(period)))
	return 0.55 * weight * t.top[len(t.top)-1]
}
