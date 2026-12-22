package eval

import (
	"math"
	"slices"
	"sort"
)

// SlidingWindow ports TSB_AD/utils/slidingWindows.py find_length_rank(rank=1).
// The largest strict local maximum of the biased ACF wins. The normalization
// is constant across lags. This full-series statistic is for evaluation only.
func SlidingWindow(values []float64) int {
	x := slices.Clone(values[:min(20000, len(values))])
	var mean float64
	for _, v := range x {
		mean += v
	}
	mean /= float64(len(x))
	for i := range x {
		x[i] -= mean
	}
	var acf [401]float64
	last := min(400, len(x)-1)
	for lag := 3; lag <= last; lag++ {
		var sum float64
		for i, v := range x[lag:] {
			sum += v * x[i]
		}
		acf[lag] = sum
	}
	best := 0
	for lag := 4; lag < last; lag++ {
		if acf[lag] > acf[lag-1] && acf[lag] > acf[lag+1] && (best == 0 || acf[lag] >= acf[best]) { //nolint:gosec // lag < last <= 400, and acf has 401 entries
			best = lag
		}
	}
	// The published leaderboard checks the peak's index in acf[3:],
	// before adding the offset back (TSB-AD revision 9a63823). The newer
	// cd66bc1 changed this cutoff, changing scores on the same predictions.
	if best-3 < 3 || best-3 > 300 {
		return 125
	}
	return best
}

const ranks = 250

// VUSPR ports TSB_AD/evaluation/basic_metrics.py RangeAUC_volume_opt. Events
// are ordered inclusive runs of positive labels. Like TSB, use the entire
// series. Both signs count; NaN warm-up scores have zero anomaly strength.
func VUSPR(events []Window, scores []float64, window int) float64 {
	if len(events) == 0 {
		return 0
	}
	// Bin each point by the first descending threshold that includes it.
	// Prefix sums then replace 250 full-length prediction masks per width.
	ordered := make([]float64, len(scores))
	for i, v := range scores {
		if !math.IsNaN(v) {
			ordered[i] = -math.Abs(v)
		}
	}
	slices.Sort(ordered)
	var thresholds, predicted, actual [ranks]float64
	step := float64(len(scores)-1) / (ranks - 1)
	for i := range thresholds {
		thresholds[i] = ordered[int(float64(i)*step)]
	}
	thresholds[ranks-1] = ordered[len(scores)-1]
	bins := make([]int, len(scores))
	for i, v := range scores {
		if math.IsNaN(v) {
			v = 0
		}
		bins[i] = sort.SearchFloat64s(thresholds[:], -math.Abs(v))
		predicted[bins[i]]++
	}
	var positives float64
	for _, e := range events {
		for _, bin := range bins[e.Start : e.End+1] {
			actual[bin]++
			positives++
		}
	}
	weights := make([]float64, len(scores))
	var volume float64
	for width := 0; width <= window; width++ {
		// Overlapping extensions add, capped at one. At each width, merge
		// intersecting (not merely adjacent) segments for existence credit.
		radius := width / 2
		var hits, mass [ranks]float64
		segments, start := 0, 0
		for i, e := range events {
			lo, hi := max(0, e.Start-radius), min(len(scores)-1, e.End+radius)
			if i == 0 || lo > events[i-1].End+radius {
				start = lo
			}
			for j := e.Start; j <= e.End; j++ {
				weights[j] = 1
			}
			for d := 1; d <= radius; d++ {
				weight := math.Sqrt(1 - float64(d)/float64(width))
				if e.Start-d >= lo {
					weights[e.Start-d] += weight
				}
				if e.End+d <= hi {
					weights[e.End+d] += weight
				}
			}
			if i+1 < len(events) && events[i+1].Start-radius <= hi {
				continue
			}
			// The loop covers at least e itself, so first ends at a real rank.
			first := ranks - 1
			for j := start; j <= hi; j++ {
				first = min(first, bins[j])
				mass[bins[j]] += min(1, weights[j])
				weights[j] = 0
			}
			hits[first]++
			segments++
		}
		var tp, core, flags, found, prev float64
		for i := range ranks {
			tp += mass[i]
			core += actual[i]
			flags += predicted[i]
			found += hits[i]
			// P_new averages original labels with original labels plus
			// predicted shoulder mass. TSB integrates at right endpoints.
			recall := min(1, tp/(positives+(tp-core)/2)) * found / float64(segments)
			volume += (recall - prev) * (tp / flags)
			prev = recall
		}
	}
	return volume / float64(window+1)
}
