// Command scale measures the shipped detectors without tuning them.
//
//	go run -tags no_duckdb_arrow ./pkg/anomaly/eval/stress/scale
package main

import (
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/anomaly/eval"
)

const day = 24 * time.Hour

var methods = []anomaly.Method{
	anomaly.DefaultMethod, anomaly.MethodCalibratedBlend, anomaly.MethodShape,
	anomaly.MethodChangePoint, anomaly.MethodHoltWinters,
}

type cycle struct {
	name   string
	step   time.Duration
	period int // fundamental, including when two cycles coexist
}

var (
	daily   = cycle{"day", day, 7}
	hourly  = cycle{"hour-both", time.Hour, 168}
	lengths = []int{25, 64, 128, 256, 512, 1024, 4096, 10000, 100000, 1000000}
)

// Reuse the same noise and phases across units and lengths.
func signal(c cycle, n, seed int) []float64 {
	r := rand.New(rand.NewPCG(uint64(seed), 8101)) //nolint:gosec // reproducible test data
	phase, second := 2*math.Pi*r.Float64(), 2*math.Pi*r.Float64()
	x := make([]float64, n)
	for i := range x {
		x[i] = 16 + r.NormFloat64()
		if c.period > 1 {
			x[i] += 4 * math.Sin(phase+2*math.Pi*float64(i%c.period)/float64(c.period))
		}
		if c == hourly {
			x[i] += 4 * math.Sin(second+2*math.Pi*float64(i%24)/24)
		}
	}
	return x
}

// One exact-bucket incident every 256 points, always including the final point.
// Keep events in warmup in the recall denominator: they really are missed.
func sample(c cycle, n, seed int, kind string) (clean, planted eval.Series) {
	x := signal(c, n, seed)
	if kind == "sparse" {
		r := rand.New(rand.NewPCG(uint64(seed), 8102)) //nolint:gosec // reproducible test data
		for i := range x {
			x[i] = 0
			if r.Float64() < 0.1 {
				x[i] = 1
			}
		}
	}
	clean = eval.Series{Values: x, Step: c.step}
	planted = eval.Series{Values: slices.Clone(x), Step: c.step}
	for i := (n - 1) % 256; i < n; i += 256 {
		delta := 6.0
		if (seed+i/256)%2 == 1 && kind != "sparse" {
			delta = -delta
		}
		planted.Values[i] += delta
		planted.Windows = append(planted.Windows, eval.Window{Start: i, End: i})
	}
	if kind == "integer" {
		for i := range x {
			x[i] = math.Round(x[i])
			planted.Values[i] = math.Round(planted.Values[i])
		}
	}
	return clean, planted
}

type units struct {
	name           string
	factor, offset float64
}

func (u units) convert(s eval.Series) eval.Series {
	s.Values = slices.Clone(s.Values)
	for i, x := range s.Values {
		s.Values[i] = u.factor*x + u.offset
		if u.name == "rate" && (s.Values[i] < 0 || s.Values[i] > 1) {
			panic("generated rate outside [0,1]")
		}
	}
	return s
}

func detect(m anomaly.Method, x []float64, opts anomaly.Options) *anomaly.Result {
	r, err := anomaly.Detect(m, x, opts)
	if err != nil {
		panic(err)
	}
	return r
}

type observation struct {
	period                           int
	falseRate, recall, f1            float64
	changed, flips, deltaF1, deltaFA float64
}

// Track non-finite, saturated, inverted, or contradictory results separately
// from valid but unusually wide bands. Warmup NaNs in Scores are intentional.
type audit struct {
	points, bad, saturated int
	maxBound               float64
}

func (a *audit) score(s eval.Series, m anomaly.Method, period int) (eval.Counts, int, []bool) {
	r := detect(m, s.Values, anomaly.Options{Period: period, PeriodCandidates: anomaly.PeriodCandidates(s.Step)})
	scores := make([]float64, len(s.Values))
	flags := make([]bool, len(s.Values))
	for i, p := range r.Points {
		if p.Warmup {
			if i != s.ScoreFrom {
				panic("warmup resumed")
			}
			s.ScoreFrom++
			scores[i] = math.NaN()
			continue
		}
		a.points++
		bound := max(math.Abs(p.Lower), math.Abs(p.Upper))
		a.maxBound = max(a.maxBound, bound)
		if bound == math.MaxFloat64 {
			a.saturated++
		}
		if !(bound < math.Inf(1) && math.Abs(p.Score) < math.Inf(1) && p.Lower < p.Expected && p.Expected < p.Upper) ||
			(p.Value != p.Lower && p.Value != p.Upper && p.Anomaly != (p.Value < p.Lower || p.Value > p.Upper)) {
			a.bad++
		}
		scores[i], flags[i] = p.Score, p.Anomaly
	}
	if len(s.Windows) > 0 {
		s.ScoreFrom = 0
	}
	return eval.Score(&s, scores, r.Threshold), r.Period, flags
}

func (a *audit) measure(clean, planted eval.Series, m anomaly.Method, period int) (observation, []bool) {
	control, p, _ := a.score(clean, m, period)
	counts, _, flags := a.score(planted, m, period)
	return observation{period: p, falseRate: control.FalseAlarmsPer1k(), recall: counts.Recall(), f1: counts.F1()}, flags
}

// Percentile bootstrap of the mean over independent series, not time buckets.
func interval(x []float64) string {
	var sum float64
	for _, v := range x {
		sum += v
	}
	r := rand.New(rand.NewPCG(8103, 0)) //nolint:gosec // reproducible test data
	var b [2000]float64
	for i := range b {
		for range x {
			b[i] += x[r.IntN(len(x))]
		}
		b[i] /= float64(len(x))
	}
	slices.Sort(b[:])
	return fmt.Sprintf("%.4g[%.4g,%.4g]", sum/float64(len(x)), b[50], b[1949])
}

func report(label string, rows []observation, paired bool) {
	periods := map[int]int{}
	column := func() []float64 { return make([]float64, 0, len(rows)) }
	fa, recall, f1, changed, flips, deltaF1, deltaFA := column(), column(), column(), column(), column(), column(), column()
	for _, o := range rows {
		periods[o.period]++
		fa, recall, f1 = append(fa, o.falseRate), append(recall, o.recall), append(f1, o.f1)
		changed, flips = append(changed, o.changed), append(flips, o.flips)
		deltaF1, deltaFA = append(deltaF1, o.deltaF1), append(deltaFA, o.deltaFA)
	}
	fmt.Printf("%s seeds=%d periods=%v cleanFA/k=%s recall=%s F1=%s", label, len(rows), periods, interval(fa), interval(recall), interval(f1))
	if paired {
		fmt.Printf(" changed=%s flips/k=%s dF1=%s dFA/k=%s", interval(changed), interval(flips), interval(deltaF1), interval(deltaFA))
	}
	fmt.Println()
}

func quality(c cycle, n, seeds int, kind string, variants []units, compare bool) {
	models := methods[:1]
	if compare {
		models = methods
	}
	var a audit
	for _, m := range models {
		rows := make([][]observation, 1+len(variants))
		for seed := 1; seed <= seeds; seed++ {
			clean, planted := sample(c, n, seed, kind)
			base, ref := a.measure(clean, planted, m, 0)
			rows[0] = append(rows[0], base)
			for j, u := range variants {
				o, flags := a.measure(u.convert(clean), u.convert(planted), m, 0)
				for i, flag := range flags {
					if flag != ref[i] {
						o.changed = 1
						o.flips++
					}
				}
				o.flips *= 1000 / float64(n)
				o.deltaF1, o.deltaFA = o.f1-base.f1, o.falseRate-base.falseRate
				rows[j+1] = append(rows[j+1], o)
			}
		}
		label := fmt.Sprintf("%s n=%d %s %s", c.name, n, m, kind)
		report(label, rows[0], false)
		for j, u := range variants {
			report(label+"/"+u.name, rows[j+1], true)
		}
	}
	fmt.Printf("audit %s n=%d %s %+v\n", c.name, n, kind, a)
}

// Isolate the effect of prior incidents on the same last point. Randomize
// their timing within each block to rule out forecasting a periodic spike.
func history() {
	const n = 16384
	for _, spacing := range []int{n, 4096, 1024, 256} {
		var hits, scores []float64
		for seed := 1; seed <= 256; seed++ {
			x := signal(daily, n, seed)
			r := rand.New(rand.NewPCG(uint64(seed), 8104)) //nolint:gosec // reproducible test data
			for i := 0; i < n-spacing; i += spacing {
				x[i+r.IntN(spacing)] += 6 * float64(2*r.IntN(2)-1)
			}
			x[n-1] += 6 * float64(2*(seed%2)-1)
			result := detect(anomaly.DefaultMethod, x, anomaly.Options{PeriodCandidates: anomaly.PeriodCandidates(day)})
			last := result.Points[n-1]
			scores = append(scores, math.Abs(last.Score))
			hit := 0.0
			if last.Anomaly {
				hit = 1
			}
			hits = append(hits, hit)
		}
		fmt.Printf("last n=%d prior=%d seeds=%d recall=%s |score|=%s\n", n, n/spacing-1, len(hits), interval(hits), interval(scores))
	}
}

func main() {
	suite := flag.String("suite", "all", "all, length, history, calendar, units, probes or cost")
	flag.Parse()
	if *suite == "all" || *suite == "probes" {
		probes()
	}
	if *suite == "all" || *suite == "length" {
		for _, n := range lengths {
			quality(daily, n, min(2048, max(24, 2000000/n)), "float", nil, false)
		}
	}
	if *suite == "all" || *suite == "history" {
		history()
		quality(daily, 16384, 64, "float", nil, true)
	}
	if *suite == "all" || *suite == "calendar" {
		for _, c := range []cycle{
			{"hour-day", time.Hour, 24},
			{"hour-week", time.Hour, 168},
			hourly, daily,
			{"week", 7 * day, 52},
			{"month", 30 * day, 12},
			{"quarter", 90 * day, 4},
			{"noise", day, 1},
		} {
			for _, n := range []int{25, 128, 512, 2048} {
				quality(c, n, 128, "float", nil, n == 2048)
			}
			if c.step == 7*day {
				var a audit
				var rows []observation
				for seed := 1; seed <= 128; seed++ {
					clean, planted := sample(c, 2048, seed, "float")
					o, _ := a.measure(clean, planted, anomaly.DefaultMethod, c.period)
					rows = append(rows, o)
				}
				report("week explicit p=52 n=2048 calibrated_ar", rows, false)
			}
		}
	}
	if *suite == "all" || *suite == "units" {
		quality(daily, 2048, 128, "float", []units{
			{"tiny", 0.00000625, 0},
			{"rate", 1.0 / 32, 0},
			{"large", 4e7, 0},
			{"negative", -1, 0},
			{"mixed", 1, -16},
			{"offset", 1, 1e9},
		}, true)
		quality(daily, 2048, 128, "integer", []units{{"large", 4e7, 0}, {"cents", 0.01, 0}}, true)
		quality(cycle{"sparse", day, 1}, 2048, 128, "sparse", []units{{"large", 1e6, 0}, {"cents", 0.01, 0}}, true)
	}
	if *suite == "all" || *suite == "cost" {
		cost()
	}
}
