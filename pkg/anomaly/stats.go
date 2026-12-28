package anomaly

import (
	"math"
	"sort"
)

// madToSigma converts a median absolute deviation into a normal-consistent
// standard deviation estimate.
const madToSigma = 1.4826

func median(values []float64) float64 {
	if len(values) == 0 {
		return math.NaN()
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	return sortedMedian(sorted)
}

func sortedMedian(sorted []float64) float64 {
	n := len(sorted)
	if n == 0 {
		return math.NaN()
	}
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func mean(values []float64) float64 {
	if len(values) == 0 {
		return math.NaN()
	}
	sum := 0.0
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

// robustScale estimates the standard deviation of values around center
// without letting outliers inflate it. It falls back from the MAD to the mean
// absolute deviation when more than half of the values equal the center (as
// in sparse or flat series), and finally to a tiny floor relative to the data
// so that scores stay finite.
func robustScale(values []float64, center float64) float64 {
	if len(values) == 0 {
		return 1
	}
	dev := make([]float64, len(values))
	sumAbs, maxAbs := 0.0, 0.0
	for i, v := range values {
		dev[i] = math.Abs(v - center)
		sumAbs += dev[i]
		maxAbs = math.Max(maxAbs, math.Abs(v))
	}
	if s := madToSigma * median(dev); s > 0 {
		return s
	}
	if s := 1.2533 * sumAbs / float64(len(dev)); s > 0 {
		return s
	}
	return math.Max(1e-9, 1e-6*maxAbs)
}

// quantile returns the q-quantile of sorted values with linear interpolation.
func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	pos := q * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	return sorted[lo] + (sorted[hi]-sorted[lo])*(pos-float64(lo))
}

// sortedWindow keeps a sorted copy of a sliding window so medians are cheap.
type sortedWindow struct{ values []float64 }

func (w *sortedWindow) add(v float64) {
	i := sort.SearchFloat64s(w.values, v)
	w.values = append(w.values, 0)
	copy(w.values[i+1:], w.values[i:])
	w.values[i] = v
}

func (w *sortedWindow) remove(v float64) {
	i := sort.SearchFloat64s(w.values, v)
	if i < len(w.values) && w.values[i] == v {
		w.values = append(w.values[:i], w.values[i+1:]...)
	}
}

func (w *sortedWindow) median() float64 { return sortedMedian(w.values) }

// centeredRollingMedian returns, for each index, the median of the window of
// the given width centered on it. Windows shrink at the edges.
func centeredRollingMedian(values []float64, width int) []float64 {
	n := len(values)
	out := make([]float64, n)
	if n == 0 {
		return out
	}
	half := width / 2
	w := &sortedWindow{}
	lo, hi := 0, -1 // current window is values[lo..hi]
	for i := range n {
		wantLo, wantHi := max(0, i-half), min(n-1, i+half)
		for hi < wantHi {
			hi++
			w.add(values[hi])
		}
		for lo < wantLo {
			w.remove(values[lo])
			lo++
		}
		out[i] = w.median()
	}
	return out
}

// trailingWindows calls fn for each index i >= minHistory with the sorted
// values of the trailing window values[i-width..i-1].
func trailingWindows(values []float64, width, minHistory int, fn func(i int, sorted []float64)) {
	w := &sortedWindow{}
	for i := range values {
		if i > 0 {
			w.add(values[i-1])
		}
		if i-width-1 >= 0 {
			w.remove(values[i-width-1])
		}
		if i >= minHistory {
			fn(i, w.values)
		}
	}
}

// autocorrelation returns the sample autocorrelation of values at lag.
func autocorrelation(values []float64, lag int) float64 {
	n := len(values)
	if lag <= 0 || lag >= n {
		return 0
	}
	mu := mean(values)
	num, den := 0.0, 0.0
	for i, v := range values {
		d := v - mu
		den += d * d
		if i+lag < n {
			num += d * (values[i+lag] - mu)
		}
	}
	if den == 0 {
		return 0
	}
	return num / den
}
