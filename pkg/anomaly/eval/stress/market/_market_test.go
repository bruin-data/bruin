// Compiled in package eval by run.sh, so all competitors use the benchmark's
// private scoreSet, business and NAB routines without modifying the detector.
package eval

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/anomaly/eval/stress/market"
)

type marketInput struct {
	Group, Name, Family string
	N, Start, Seconds   int
}

type marketConfig struct {
	Default float64
	Grid    []float64
	Seconds float64
	Full    bool
	Alerts  bool
}

type marketRow struct {
	Threshold, Balanced, Macro, FA, NAB float64
	Business                            Business
	Series                              []Counts
}

func balanced(b Business) float64 {
	var f float64
	for i, name := range BusinessSources {
		weight := 0.1
		if i < 2 {
			weight = 0.25
		}
		f += weight * b.Sources[name].F1()
	}
	return f
}

func TestMarket(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	dir := os.Getenv("MARKET")
	cache, err := os.UserCacheDir()
	check(err)
	cache = filepath.Join(cache, "bruin-anomaly")
	wt, wh, err := LoadWikipedia(cache)
	check(err)
	tune := append(Synthetic("tune", TuneSeeds), wt...)
	hold := append(Synthetic("holdout", HoldoutSeeds), wh...)
	tsbTune, err := LoadTSB(cache, "Tuning")
	check(err)
	for _, s := range tsbTune {
		if BusinessTSB(s) {
			tune = append(tune, s)
		}
	}
	tsb, err := LoadTSB(cache, "Eva")
	check(err)
	var extra []Series
	for _, s := range tsb {
		if BusinessTSB(s) {
			hold = append(hold, s)
		} else {
			extra = append(extra, s)
		}
	}
	nabDir := filepath.Join(os.TempDir(), "bruin-nab-"+NABCommit[:7])
	check(FetchNAB(nabDir))
	nab, err := LoadNAB(nabDir)
	check(err)
	core := slices.Concat(tune, hold)
	all := slices.Concat(core, nab, extra)
	write := func(name string, data any) {
		raw, err := json.Marshal(data)
		check(err)
		check(os.WriteFile(filepath.Join(dir, name+".json"), raw, 0o600))
	}
	if os.Getenv("METHODS") == "" {
		var index []marketInput
		values, err := os.Create(filepath.Join(dir, "values.bin"))
		check(err)
		for i, s := range all {
			group := "tune"
			switch {
			case i >= len(core)+len(nab):
				group = "extra"
			case i >= len(core):
				group = "nab"
			case i >= len(tune):
				group = "eval"
			}
			index = append(index, marketInput{group, s.Name, s.Family, len(s.Values), s.ScoreFrom, int(s.Step.Seconds())})
			check(binary.Write(values, binary.LittleEndian, s.Values))
		}
		check(values.Close())
		write("index", index)
		return
	}
	for name := range strings.SplitSeq(os.Getenv("METHODS"), ",") {
		var cfg marketConfig
		var scores [][]float64
		lengths := make([]int, len(all))
		for i, s := range all {
			lengths[i] = len(s.Values)
		}
		if name == "gaussian" {
			cfg.Default, cfg.Full = 1, true
			cfg.Grid = []float64{0.975, 0.99, 0.995, 0.999, 0.9995, 0.9999, 0.99999, 0.999999, 0.9999999, 0.99999999, 0.999999999, 0.9999999999, 0.99999999999, 1}
			start := time.Now()
			for i, s := range all {
				if i == len(core) {
					cfg.Seconds = time.Since(start).Seconds()
				}
				scores = append(scores, windowedGaussian(s.Values))
			}
		} else if m, err := anomaly.ParseMethod(name); err == nil {
			b, err := scoreSet(m, core)
			check(err)
			cfg = marketConfig{Default: anomaly.DefaultThreshold(m), Grid: Thresholds, Seconds: b.elapsed.Seconds(), Full: true}
			other, err := scoreSet(m, all[len(core):])
			check(err)
			scores = append(b.scores, other.scores...)
		} else {
			raw, err := os.ReadFile(filepath.Join(dir, name+".config"))
			check(err)
			check(json.Unmarshal(raw, &cfg))
			if !cfg.Full {
				lengths = lengths[:len(core)+len(nab)]
			}
			scores, err = market.ReadScores(filepath.Join(dir, name+".bin"), lengths)
			check(err)
		}
		// Alarm suppression can make flags non-monotonic in sensitivity.
		// In that case replay the actual flags for each threshold separately.
		at := func(th float64) ([][]float64, float64) {
			if !cfg.Alerts {
				return scores, th
			}
			v, err := market.ReadScores(filepath.Join(dir, fmt.Sprintf("%s-%g.bin", name, th)), lengths)
			check(err)
			return v, 1
		}
		best, bestF := cfg.Default, math.Inf(-1)
		slices.Sort(cfg.Grid)
		sweep := map[float64]Business{}
		for _, th := range cfg.Grid {
			v, cut := at(th)
			train := scored{series: tune, scores: v[:len(tune)]}
			b := business(train.countsByFamily(cut))
			sweep[th] = b
			if b.MacroF1 > bestF {
				best, bestF = th, b.MacroF1
			}
		}
		rows := map[string]any{"config": cfg}
		for label, th := range map[string]float64{"default": cfg.Default, "tuned": best} {
			v, cut := at(th)
			test := scored{series: hold, scores: v[len(tune):len(core)]}
			prepared := make([]nabPrepared, len(nab))
			for i := range nab {
				prepared[i] = prepareNAB(&nab[i], v[len(core)+i])
			}
			b := business(test.countsByFamily(cut))
			r := marketRow{th, balanced(b), b.MacroF1, b.Pooled.FalseAlarmsPer1k(), nabScore(prepared, cut), b, nil}
			for i := range hold {
				r.Series = append(r.Series, Score(&hold[i], test.scores[i], cut))
			}
			rows[label] = r
			rows[label+"_train"] = sweep[th]
			fmt.Printf("%s %s th=%g train=%.6f balanced=%.6f macro=%.6f fa=%.3f nab=%.2f seconds=%.3f\n", name, label, th, sweep[th].MacroF1, r.Balanced, r.Macro, r.FA, r.NAB, cfg.Seconds)
		}
		var vus, common float64
		var files, matched int
		for i, v := range scores {
			if all[i].Set == "Eva" {
				width := SlidingWindow(all[i].Values)
				vus += VUSPR(all[i].Windows, v, width)
				files++
				if BusinessTSB(all[i]) {
					clear(v[:all[i].ScoreFrom])
					common += VUSPR(all[i].Windows, v, width)
					matched++
				}
			}
		}
		rows["common_vus"] = common / float64(matched)
		if cfg.Full {
			rows["vus"] = vus / float64(files)
		}
		write(name, rows)
	}
}
