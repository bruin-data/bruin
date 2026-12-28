package anomaly

import (
	"math"
	"slices"
)

func runChangePoint(values []float64, period int) ([]float64, []float64) {
	expected := changeForecast(values, period)
	return expected, calibrate(values, expected, nil, 0)
}

// changeForecast tracks the seasonal level with clipped innovations. A pair
// of one-sided cumulative sums distinguishes a new level from a single spike.
func changeForecast(values []float64, period int) []float64 {
	n, p := len(values), max(1, period)
	expected := nanSlice(n)
	if p > n/2 || n <= warmup(p) {
		return expected
	}
	f := holtWinters{values: values, period: p}
	f.init()
	if p == 1 {
		f.trend = 0
	}
	history := values[:warmup(p)]
	anchor := max(1e-9, mean(history)/4)
	positive := slices.Min(history) > 0
	counts := true
	for _, v := range history {
		counts = counts && v >= 0 && v == math.Round(v)
	}
	for j := range f.season {
		f.season[j] -= f.trend * (float64(j) - float64(p-1)/2)
		if positive {
			f.season[j] /= max(anchor, f.level)
		}
	}

	start := max(warmup(p), 2*p+minResiduals)
	var variance, rise, fall float64
	var recent [3]float64
	for i := 2 * p; i < n; i++ {
		f.level += f.trend
		f.trend *= 0.98
		unit, noise := 1.0, 1.0
		if positive {
			unit = max(anchor, f.level)
		}
		e := f.level + unit*f.season[i%p]
		if positive {
			noise = math.Sqrt(max(anchor, e, f.level/4))
		}
		sd := scaleFloor(math.Sqrt(variance)*noise, e)
		if counts && e < 6 {
			sd = max(sd, math.Sqrt(max(1, e))+0.5)
		}
		err := values[i] - e
		if i >= start {
			expected[i] = e
			// Cap each contribution so an isolated outlier cannot reset
			// the level or inflate the estimated variance arbitrarily.
			z := err / sd
			rise = max(0, rise+min(3, z)-1.5)
			fall = max(0, fall+min(3, -z)-1.5)
			recent[i%3] = f.level + err
			err = clip(err, 0, sd, 2.5)
			if max(rise, fall) >= 4.5 {
				f.level = median(recent[:])
				f.trend, rise, fall, err = 0, 0, 0, 0
			}
		}
		r := err / noise
		variance += (r*r - variance) / float64(min(i-2*p+1, 64))
		f.level += 0.3 * err
		if p > 1 {
			f.season[i%p] += max(0.15, 1/float64(i/p+1)) * err / unit
		}
		if positive && values[i] < 0 {
			positive = false
			for j := range f.season {
				f.season[j] *= unit
			}
			variance *= noise * noise
		}
	}
	return expected
}
