package eval

import "math"

// mergeGap is the number of unflagged points allowed inside one alert: flags
// closer together than this are one alert, the way an on-call person sees
// them.
const mergeGap = 3

// Counts tallies event-level detection results.
//
// TP counts labeled windows with at least one flagged point, FN labeled
// windows with none, and FP alerts (runs of nearby flags) that touch no
// labeled window. An alert that starts inside a window and runs past it, as
// after a level shift, is not a false positive.
type Counts struct { //nolint:recvcheck // Add needs a pointer; the read-only methods run on map values
	TP     int `json:"tp"`
	FN     int `json:"fn"`
	FP     int `json:"fp"`
	Points int `json:"points"`
}

func (c *Counts) Add(o Counts) {
	c.TP += o.TP
	c.FN += o.FN
	c.FP += o.FP
	c.Points += o.Points
}

func (c Counts) Precision() float64 {
	if c.TP+c.FP == 0 {
		return 0
	}
	return float64(c.TP) / float64(c.TP+c.FP)
}

func (c Counts) Recall() float64 {
	if c.TP+c.FN == 0 {
		return 0
	}
	return float64(c.TP) / float64(c.TP+c.FN)
}

func (c Counts) F1() float64 {
	p, r := c.Precision(), c.Recall()
	if p+r == 0 {
		return 0
	}
	return 2 * p * r / (p + r)
}

// FalseAlarmsPer1k is the number of false alerts per 1000 scored points.
func (c Counts) FalseAlarmsPer1k() float64 {
	if c.Points == 0 {
		return 0
	}
	return 1000 * float64(c.FP) / float64(c.Points)
}

// Score evaluates the signed scores of a series at a threshold. NaN scores
// are warm-up points and never flag.
func Score(s *Series, scores []float64, threshold float64) Counts {
	c := Counts{Points: max(0, len(s.Values)-s.ScoreFrom)}
	hit := make([]bool, len(s.Windows))

	runStart, runEnd := -1, -1
	closeRun := func() {
		if runStart < 0 {
			return
		}
		if !overlaps(s.Windows, runStart, runEnd) {
			c.FP++
		}
		runStart = -1
	}

	for i := s.ScoreFrom; i < len(scores); i++ {
		if math.IsNaN(scores[i]) || math.Abs(scores[i]) < threshold {
			continue
		}
		for wi, w := range s.Windows {
			if i >= w.Start && i <= w.End {
				hit[wi] = true
			}
		}
		if runStart >= 0 && i-runEnd > mergeGap+1 {
			closeRun()
		}
		if runStart < 0 {
			runStart = i
		}
		runEnd = i
	}
	closeRun()

	for i, h := range hit {
		if s.Windows[i].End < s.ScoreFrom {
			continue
		}
		if h {
			c.TP++
		} else {
			c.FN++
		}
	}
	return c
}
