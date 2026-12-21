package anomaly

import (
	"math"
	"slices"
)

const (
	MethodShape Method = "shape"
	shapeWidth         = 14
)

// runShape aligns earlier copies of a repeating pattern to the last 14
// observations. Each copy votes for the next value. Neither alignment nor
// the band uses the observation being judged.
func runShape(values []float64, period int) (expected, scale []float64) {
	expected, scale = nanSlice(len(values)), nanSlice(len(values))
	lag := max(1, period)
	errors := newResidualScaler(window(period))
	var peak float64
	for i, v := range values {
		if period <= 1 && i >= 64 && i&(i-1) == 0 {
			lag = shapeLag(values[:i])
		}
		if i-shapeWidth < lag {
			continue
		}
		e := shapeForecast(values[:i], lag)
		d := math.Abs(v - e)
		// After the first 256 points, allow the envelope to grow by at
		// most 10% per point so one outage can't set the bar indefinitely.
		update := d
		if i >= 256 && peak > 0 {
			update = min(update, 1.1*peak)
		}
		if errors.count() >= minResiduals {
			// On long, bursty series a local RMS alone flags each burst after
			// a quiet stretch. Phase in a floor from the past error envelope.
			ramp := min(1.0, float64(i)/768)
			rms := errors.scale()
			expected[i] = e
			scale[i] = scaleFloor(max(rms, 0.35*ramp*ramp*peak), e)
			if errors.count() >= 10 && rms > 0 {
				d = min(d, 3*rms)
			}
		}
		peak = max(0.99995*peak, update)
		errors.add(d)
	}
	return expected, scale
}

func shapeForecast(history []float64, lag int) float64 {
	n := len(history)
	var shifts [shapeWidth]float64
	if lag == 1 {
		// Without a recurring shape, use a local level with extra weight
		// on the most recent observation.
		copy(shifts[:7], history[n-7:])
		slices.Sort(shifts[:7])
		return 0.75*shifts[3] + 0.25*history[n-1]
	}
	var votes [8]float64
	count := min(len(votes), (n-shapeWidth)/lag)
	for h := range count {
		j := n - (h+1)*lag
		for t := range shifts {
			shifts[t] = history[n-shapeWidth+t] - history[j-shapeWidth+t]
		}
		slices.Sort(shifts[:])
		votes[h] = history[j] + sortedMedian(shifts[:])
	}
	slices.Sort(votes[:count])
	return sortedMedian(votes[:count])
}

// shapeLag compares a suffix with left-shifted copies of itself when no
// calendar period is available. Recheck only when history doubles. Prefer
// shorter matches and reject weak ones in noisy series.
func shapeLag(history []float64) int {
	n := len(history)
	limit := min(n/3, 336)
	best, total := math.Inf(1), 0.0
	lag := 1
	for k := 1; k <= limit; k++ {
		var distance float64
		for i := max(limit, n-1024); i < n; i++ {
			distance += math.Abs(history[i] - history[i-k])
		}
		total += distance
		if distance < 0.9*best {
			lag, best = k, distance
		}
	}
	if best*float64(limit) < 0.5*total {
		return lag
	}
	return 1
}
