package main

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"time"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/anomaly/eval"
)

func probes() {
	for _, level := range []float64{0, 1e-4, 0.5, 1, -1e9, 1e9} {
		x := slices.Repeat([]float64{level}, 4096)
		r := detect(anomaly.DefaultMethod, x, anomaly.Options{PeriodCandidates: anomaly.PeriodCandidates(day)})
		flags := 0
		for _, p := range r.Points {
			if p.Anomaly {
				flags++
			}
		}
		fmt.Printf("constant=%g period=%d flags=%d last=%+v\n", level, r.Period, flags, r.Points[len(x)-1])
	}
	for _, p := range []struct {
		prefix  []float64
		repeats int
		last    float64
		period  int
	}{
		{[]float64{2, 3}, 7, 1, 1},
		{[]float64{0.02, 0.03}, 7, 0.01, 1},
		{[]float64{1.5, 2.5}, 7, 0, 3},
		{[]float64{-1.5, -2.5}, 7, 0, 3},
		{[]float64{0}, 14, 6, 1},
		{[]float64{0}, 14, 24, 1},
		{[]float64{0.5}, 14, 6.5, 1},
		{[]float64{1e9 + 0.5}, 14, 1e9 + 6.5, 1},
		{[]float64{1}, 14, 1e9, 7},
	} {
		x := slices.Repeat(p.prefix, p.repeats)
		for len(x) <= max(14, 2*p.period+7) {
			x = append(x, p.last)
		}
		r := detect(anomaly.DefaultMethod, x, anomaly.Options{Period: p.period})
		fmt.Printf("p=%d %v x%d then %g x%d: %+v\n", p.period, p.prefix, p.repeats, p.last, len(x)-len(p.prefix)*p.repeats, r.Points[len(x)-1])
	}
	noise := signal(cycle{"noise", day, 1}, 25, 9)
	fmt.Printf("daily iid noise seed=9 n=25 p=%d\n", anomaly.DetectPeriod(noise, anomaly.PeriodCandidates(day)))
	for _, c := range []cycle{{"week", 7 * day, 52}, {"month", 30 * day, 12}, hourly} {
		x := make([]float64, 3*c.period)
		for i := range x {
			x[i] = math.Sin(2 * math.Pi * float64(i%c.period) / float64(c.period))
		}
		candidates := anomaly.PeriodCandidates(c.step)
		fmt.Printf("step=%s sine=%d candidates=%v p(n=%d)=%d p(n=%d)=%d\n", c.step, c.period, candidates, len(x)-1, anomaly.DetectPeriod(x[:len(x)-1], candidates), len(x), anomaly.DetectPeriod(x, candidates))
		if c == hourly {
			for i := range x {
				x[i] += math.Sin(2 * math.Pi * float64(i%24) / 24)
			}
			fmt.Printf("hourly sine=24+168 p(n=504)=%d\n", anomaly.DetectPeriod(x, candidates))
		}
	}
	for _, prior := range []int{4, 5} {
		x := slices.Repeat([]float64{0.5}, 389)
		for i := range prior {
			x[31+32*i] += 6
		}
		x[388] += 6
		r := detect(anomaly.DefaultMethod, x, anomaly.Options{Period: 1})
		fmt.Printf("prior=%d last=%+v\n", prior, r.Points[388])
	}
	// Force the count transform, then change sign and range and leave long
	// stretches of zeros to exercise inverse bounds at maximum widening.
	for _, p := range []int{1, 4, 7, 12, 24, 52, 168} {
		var a audit
		var peaks []float64
		for seed := 1; seed <= 256; seed++ {
			r := rand.New(rand.NewPCG(uint64(seed), 8105)) //nolint:gosec // reproducible test data
			x := make([]float64, 1100)
			for i := range x {
				switch {
				case i < 14:
					x[i] = []float64{1, 1, 1e9}[r.IntN(3)]
				case i < 2*p+7 || (i < 512 && r.IntN(10) == 0) || (i >= 512 && i < 526):
					x[i] = float64(r.IntN(3)-1) * 1e9
				}
			}
			a.maxBound = 0
			a.score(eval.Series{Values: x}, anomaly.DefaultMethod, p)
			peaks = append(peaks, math.Log10(a.maxBound))
		}
		fmt.Printf("extremes p=%d bad=%d saturated=%d log10(max|bound|)=%s worst=%.4g\n", p, a.bad, a.saturated, interval(peaks), slices.Max(peaks))
	}
}

// Time the full Detect API, including returned points and automatic period
// selection, excluding data generation. TotalAlloc measures allocation, not RSS.
func cost() {
	fmt.Printf("%s %s/%s GOMAXPROCS=%d\n", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0))
	for _, n := range lengths {
		for _, mode := range []struct {
			cycle  cycle
			period int
		}{{daily, 7}, {daily, 0}, {hourly, 0}} {
			opts := anomaly.Options{Period: mode.period, PeriodCandidates: anomaly.PeriodCandidates(mode.cycle.step)}
			var ns, bytes []float64
			for seed := 1; seed <= 12; seed++ {
				x := signal(mode.cycle, n, seed)
				reps := max(1, 20000/n)
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				start := time.Now()
				for range reps {
					detect(anomaly.DefaultMethod, x, opts)
				}
				elapsed := time.Since(start)
				runtime.ReadMemStats(&after)
				ns = append(ns, float64(elapsed.Nanoseconds())/float64(n*reps))
				bytes = append(bytes, float64(after.TotalAlloc-before.TotalAlloc)/float64(n*reps))
			}
			fmt.Printf("%s p=%d n=%d ns/pt=%s B/pt=%s\n", mode.cycle.name, mode.period, n, interval(ns), interval(bytes))
		}
	}
}
