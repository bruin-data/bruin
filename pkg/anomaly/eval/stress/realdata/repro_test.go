//go:build realdata

package realdata

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/anomaly/eval"
)

type example struct {
	n    int
	text string
}

// For precision losses, find an unmodified background alert suppressed by
// blend. This is an unlabeled point, not necessarily a spurious real alert.
func (e *example) background(t *testing.T, s eval.Series, f flags) {
	a, b := anomaly.DefaultThreshold(methods[0]), anomaly.DefaultThreshold(methods[1])
	p := anomaly.DetectPeriod(s.Values[:s.ScoreFrom], anomaly.PeriodCandidates(s.Step))
	for i := s.ScoreFrom; i < len(s.Values); i++ {
		if math.Abs(f[0][i]) < a || math.Abs(f[1][i]) >= b {
			continue
		}
		for n := max(15, 2*p+8); n <= min(i+1, 96) && (e.n == 0 || n < e.n); n++ {
			v := s.Values[i+1-n : i+1]
			x, y := last(t, 0, v, p), last(t, 1, v, p)
			if math.Abs(x) >= a && math.Abs(y) < b {
				e.n = n
				e.text = fmt.Sprintf("%s index=%d period=%d full=%.4f/%.4f n=%d short=%.4f/%.4f %v", s.Name, i, p, f[0][i], f[1][i], n, x, y, v)
			}
		}
	}
}

func last(t *testing.T, index int, v []float64, period int) float64 {
	x, err := anomaly.Scores(methods[index], v, period)
	if err != nil {
		t.Fatal(err)
	}
	return x[len(x)-1]
}

// Keep the shortest contiguous suffix reproducing a miss at the original
// period. Both detectors must be past warmup throughout the incident.
func (e *example) find(t *testing.T, m, length int, base, s eval.Series, original, f flags, seed, stream uint64) {
	a, b := anomaly.DefaultThreshold(methods[0]), anomaly.DefaultThreshold(methods[m])
	peak := func(v []float64) float64 {
		var result float64
		for _, x := range v[len(v)-length:] {
			result = math.Max(result, math.Abs(x))
		}
		return result
	}
	for _, w := range s.Windows {
		end := w.End + 1
		if end-w.Start != length || (length > 1 && w.Kind != "outage") {
			continue
		}
		ar, other := peak(f[0][:end]), peak(f[m][:end])
		if ar >= a || other < b || peak(original[m][:end]) >= b || peak(original[0][:end]) >= a {
			continue
		}
		p := anomaly.DetectPeriod(s.Values[:s.ScoreFrom], anomaly.PeriodCandidates(s.Step))
		score := func(index int, v []float64) float64 {
			x, err := anomaly.Scores(methods[index], v, p)
			if err != nil {
				t.Fatal(err)
			}
			return peak(x)
		}
		for n := max(14, 2*p+7) + length; n <= min(end, 96) && (e.n == 0 || n < e.n); n++ {
			v := s.Values[end-n : end]
			before := base.Values[end-n : end]
			if !slices.Equal(v[:n-length], before[:n-length]) {
				break
			}
			x, y := score(0, v), score(m, v)
			if x < a && y >= b && score(m, before) < b && score(0, before) < a {
				e.n = n
				e.text = fmt.Sprintf("%s seed=%d stream=%d index=%d %s %v->%v period=%d full=%.4f/%.4f n=%d short=%.4f/%.4f %v", s.Name, seed, stream, w.Start, w.Kind, before[n-length:], v[n-length:], p, ar, other, n, x, y, v)
			}
		}
	}
}
