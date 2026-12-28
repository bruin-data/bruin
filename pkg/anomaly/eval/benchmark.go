package eval

import (
	"math"
	"slices"
	"time"

	"github.com/bruin-data/bruin/pkg/anomaly"
)

// Thresholds is the grid of |score| thresholds the benchmark sweeps.
var Thresholds = []float64{2.5, 3, 3.5, 4, 4.5, 5, 5.5, 6, 7, 8, 10, 12, 15, 20}

// Seeds of the synthetic set. Tuning seeds pick each method's threshold and
// were used to choose the detectors' design; seeds 101-110 served as the
// validation set during that work. The holdout seeds were only scored once
// the design was final, so holdout results are not fitted to them.
var (
	TuneSeeds    = seedRange(1, 10)
	HoldoutSeeds = seedRange(201, 220)
)

func seedRange(from, to uint64) []uint64 {
	seeds := make([]uint64, 0, to-from+1)
	for s := from; s <= to; s++ {
		seeds = append(seeds, s)
	}
	return seeds
}

// scored holds a method's scores for every series of a set, so thresholds
// can be swept without rerunning the detector.
type scored struct {
	series  []Series
	scores  [][]float64
	elapsed time.Duration
}

func scoreSet(m anomaly.Method, series []Series) (scored, error) {
	out := scored{series: series, scores: make([][]float64, len(series))}
	start := time.Now()
	for i := range series {
		history := series[i].Values[:series[i].ScoreFrom]
		candidates := anomaly.PeriodCandidates(series[i].Step)
		if series[i].Step == 0 {
			// TSB omits timestamps. Test daily cycles at common KPI sampling
			// intervals, plus the weekly cycle of hourly data.
			candidates = []int{24, 48, 96, 144, 168, 288, 1440}
		}
		period := anomaly.DetectPeriod(history, candidates)
		s, err := anomaly.Scores(m, series[i].Values, period)
		if err != nil {
			return out, err
		}
		out.scores[i] = s
	}
	out.elapsed = time.Since(start)
	return out, nil
}

func (s scored) countsByFamily(threshold float64) map[string]Counts {
	out := map[string]Counts{}
	for i := range s.series {
		c := out[s.series[i].Family]
		c.Add(Score(&s.series[i], s.scores[i], threshold))
		out[s.series[i].Family] = c
	}
	return out
}

// BusinessSources fixes both the weighting and summation order. Synthetic
// families are pooled into one source, including flags on clean controls.
var BusinessSources = []string{"synthetic", "wikipedia", "YAHOO", "WSD", "IOPS", "NAB", "NEK"}

type Business struct {
	MacroF1 float64           `json:"macro_f1"`
	Pooled  Counts            `json:"pooled"`
	Sources map[string]Counts `json:"sources"`
}

func business(families map[string]Counts) Business {
	b := Business{Sources: make(map[string]Counts)}
	for _, name := range BusinessSources {
		c := families[name]
		if name == "synthetic" {
			for _, f := range FamilyNames() {
				c.Add(families[f])
			}
		}
		b.Sources[name] = c
		b.Pooled.Add(c)
		b.MacroF1 += c.F1()
	}
	b.MacroF1 /= float64(len(BusinessSources))
	return b
}

// BusinessTSB selects the same five TSB sources for tuning and evaluation.
func BusinessTSB(s Series) bool {
	return slices.Contains(BusinessSources[2:], s.Family)
}

func (s scored) points() int {
	n := 0
	for _, series := range s.series {
		n += len(series.Values)
	}
	return n
}

// MethodResult is the benchmark outcome of one method.
type MethodResult struct {
	Method    anomaly.Method `json:"method"`
	Threshold float64        `json:"threshold"`
	Tune      Business       `json:"tune"`
	Holdout   Business       `json:"holdout"`
	VUSPR     *float64       `json:"tsb_vus_pr,omitempty"`
	EON       *Counts        `json:"eon,omitempty"`
	// NABScore is the normalized NAB standard-profile score at the threshold
	// that is best across the NAB corpus, which is how the NAB scoreboard
	// ranks detectors. NABScoreAtThreshold uses Threshold instead.
	NABScore            *float64           `json:"nab_score,omitempty"`
	NABThreshold        float64            `json:"nab_threshold,omitempty"`
	NABScoreAtThreshold *float64           `json:"nab_score_at_threshold,omitempty"`
	HoldoutFamilies     map[string]Counts  `json:"holdout_families"`
	MicrosPerPoint      float64            `json:"micros_per_point"`
	Sweep               map[string]float64 `json:"tune_f1_by_threshold"`
}

// Suite keeps the threshold search separate from the evaluation corpora.
// Holdout contains synthetic and Wikipedia series; business TSB files also
// contribute to pooled event counts, using the same scores as VUS-PR.
type Suite struct {
	Tune, Holdout, TSB, NAB, EON []Series
}

// Run chooses thresholds on Tune alone, or uses the shipped defaults when
// measuring an existing baseline. Empty evaluation sets are skipped.
func (suite Suite) Run(methods []anomaly.Method, defaults bool) ([]MethodResult, error) {
	windows := make([]int, len(suite.TSB))
	for i, s := range suite.TSB {
		windows[i] = SlidingWindow(s.Values)
	}
	var results []MethodResult
	for _, m := range methods {
		t, err := scoreSet(m, suite.Tune)
		if err != nil {
			return nil, err
		}
		r := MethodResult{Method: m, Sweep: map[string]float64{}}
		best := math.Inf(-1)
		for _, th := range Thresholds {
			c := business(t.countsByFamily(th))
			r.Sweep[formatThreshold(th)] = c.MacroF1
			if c.MacroF1 > best {
				best, r.Threshold, r.Tune = c.MacroF1, th, c
			}
		}

		if defaults {
			r.Threshold = anomaly.DefaultThreshold(m)
			r.Tune = business(t.countsByFamily(r.Threshold))
		}
		h, err := scoreSet(m, suite.Holdout)
		if err != nil {
			return nil, err
		}
		r.HoldoutFamilies = h.countsByFamily(r.Threshold)
		elapsed, points := t.elapsed+h.elapsed, t.points()+h.points()

		if len(suite.TSB) > 0 {
			var total float64
			for i := range suite.TSB {
				s := &suite.TSB[i]
				batch, err := scoreSet(m, suite.TSB[i:i+1])
				if err != nil {
					return nil, err
				}
				elapsed += batch.elapsed
				points += len(s.Values)
				total += VUSPR(s.Windows, batch.scores[0], windows[i])
				if BusinessTSB(*s) {
					c := Score(s, batch.scores[0], r.Threshold)
					family := r.HoldoutFamilies[s.Family]
					family.Add(c)
					r.HoldoutFamilies[s.Family] = family
				}
			}
			mean := total / float64(len(suite.TSB))
			r.VUSPR = &mean
		}
		r.Holdout = business(r.HoldoutFamilies)
		if len(suite.EON) > 0 {
			e, err := scoreSet(m, suite.EON)
			if err != nil {
				return nil, err
			}
			counts := e.countsByFamily(r.Threshold)["EON"]
			r.EON = &counts
			elapsed += e.elapsed
			points += e.points()
		}
		if nab := suite.NAB; len(nab) > 0 {
			n, err := scoreSet(m, nab)
			if err != nil {
				return nil, err
			}
			prepared := make([]nabPrepared, len(nab))
			for i := range nab {
				prepared[i] = prepareNAB(&nab[i], n.scores[i])
			}
			atThreshold := nabScore(prepared, r.Threshold)
			r.NABScoreAtThreshold = &atThreshold
			best := math.Inf(-1)
			for _, th := range nabThresholds() {
				if score := nabScore(prepared, th); score > best {
					best, r.NABThreshold = score, th
				}
			}
			r.NABScore = &best
			elapsed += n.elapsed
			points += n.points()
		}
		r.MicrosPerPoint = float64(elapsed.Microseconds()) / float64(max(points, 1))
		results = append(results, r)
	}
	return results, nil
}

func formatThreshold(th float64) string {
	if th == math.Trunc(th) {
		return itoa(uint64(th))
	}
	return itoa(uint64(th)) + "." + itoa(uint64(math.Round((th-math.Trunc(th))*10)))
}
