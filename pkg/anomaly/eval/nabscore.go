package eval

import "math"

// NAB standard application profile weights.
const (
	nabTPWeight = 1.0
	nabFPWeight = 0.11
	nabFNWeight = 1.0
)

// nabSigmoid is NAB's scaledSigmoid: about 1 at the left edge of a window,
// 0 at its right edge, and approaching -1 for detections far after it.
func nabSigmoid(position float64) float64 {
	if position > 3 {
		return -1
	}
	return 2/(1+math.Exp(5*position)) - 1
}

// nabPrepared holds what NAB's sweeper precomputes for one series: the
// weighted score a detection at each point would earn and the window it is in.
type nabPrepared struct {
	scores  []float64
	sweep   []float64
	window  []int // index into the series' windows, or -1
	windows int
	scored  map[int]bool // windows with at least one scorable point
	from    int
}

func prepareNAB(s *Series, scores []float64) nabPrepared {
	n := len(s.Values)
	p := nabPrepared{scores: scores, sweep: make([]float64, n), window: make([]int, n), windows: len(s.Windows), scored: map[int]bool{}, from: s.ScoreFrom}
	maxTP := nabSigmoid(-1)
	prevRight, prevWidth := -1, 0.0
	w := 0
	for i := range n {
		p.window[i] = -1
		for w < len(s.Windows) && s.Windows[w].End < i {
			prevRight = s.Windows[w].End
			prevWidth = float64(s.Windows[w].End - s.Windows[w].Start + 1)
			w++
		}
		switch {
		case w < len(s.Windows) && i >= s.Windows[w].Start:
			width := float64(s.Windows[w].End - s.Windows[w].Start + 1)
			position := -float64(s.Windows[w].End-i+1) / width
			p.sweep[i] = nabSigmoid(position) * nabTPWeight / maxTP
			p.window[i] = w
			if i >= p.from {
				p.scored[w] = true
			}
		case prevRight < 0:
			p.sweep[i] = -nabFPWeight
		default:
			p.sweep[i] = nabSigmoid(float64(i-prevRight)/(prevWidth-1)) * nabFPWeight
		}
	}
	return p
}

// raw returns NAB's raw score of the series at a threshold: each window
// earns the best score of the detections in it, or -1 when it has none, and
// every detection outside a window adds its false positive penalty.
func (p nabPrepared) raw(threshold float64) float64 {
	best := map[int]float64{}
	fp := 0.0
	for i := p.from; i < len(p.scores); i++ {
		if math.IsNaN(p.scores[i]) || math.Abs(p.scores[i]) < threshold {
			continue
		}
		if w := p.window[i]; w >= 0 {
			if v, ok := best[w]; !ok || p.sweep[i] > v {
				best[w] = p.sweep[i]
			}
		} else {
			fp += p.sweep[i]
		}
	}
	total := fp
	for w := range p.scored {
		if v, ok := best[w]; ok {
			total += max(v, -nabFNWeight)
		} else {
			total -= nabFNWeight
		}
	}
	return total
}

// nabScore returns the normalized NAB standard-profile score of a corpus at a
// threshold: 0 for a detector that never fires, 100 for a perfect one.
func nabScore(prepared []nabPrepared, threshold float64) float64 {
	raw, null, perfect := 0.0, 0.0, 0.0
	for _, p := range prepared {
		raw += p.raw(threshold)
		null -= nabFNWeight * float64(len(p.scored))
		perfect += nabTPWeight * float64(p.windows)
	}
	return 100 * (raw - null) / (perfect - null)
}

// nabThresholds is the finer grid swept for the NAB score, which like NAB's
// own optimizer picks the one threshold that is best across the corpus.
func nabThresholds() []float64 {
	var out []float64
	for th := 2.0; th <= 30; th += 0.25 {
		out = append(out, th)
	}
	return out
}
