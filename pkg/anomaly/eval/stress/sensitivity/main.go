// Command sensitivity measures detection probability and delay at the built-in
// thresholds. Run go run -tags no_duckdb_arrow ./pkg/anomaly/eval/stress/sensitivity.
package main

import (
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/anomaly/eval"
)

var methods = []anomaly.Method{anomaly.DefaultMethod, anomaly.MethodCalibratedBlend, anomaly.MethodShape, anomaly.MethodChangePoint, anomaly.MethodHoltWinters}

func main() {
	examples()
	grid := experiments()
	rows := make([]string, len(grid))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for i := range jobs {
				rows[i] = measure(grid[i])
			}
		})
	}
	for i := range grid {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	fmt.Println("cadence,kind,size,history,method,n,hit,lo,hi,delay50,delay90,last50,last90,clean_hit,fp1k,fp_lo,fp_hi,vs_default,delta_lo,delta_hi,scorable,counts,continuous,seasonal,flat_cycle,high_noise,low_noise,trend,no_trend")
	for _, row := range rows {
		fmt.Print(row)
	}
}

type tally struct {
	delays, last       []int
	scorable, cleanHit int
	falseRate, diff    sample
	groups             [8]sample
}

type sample struct{ n, sum, squares float64 } //nolint:recvcheck // add needs a pointer; interval runs on copies

func (a *sample) add(x float64) {
	a.n++
	a.sum += x
	a.squares += x * x
}

// Normal interval across independent seeds, pairing the same seed across
// detectors before estimating the uncertainty of a difference.
func (a sample) interval() (float64, float64, float64) {
	mean := a.sum / a.n
	half := 1.96 * math.Sqrt(max(0, a.squares/a.n-mean*mean)/(a.n-1))
	return mean, mean - half, mean + half
}

// Wilson limits remain informative even when no injected event is caught.
func proportion(hits int, n float64) (float64, float64, float64) {
	const z = 1.96
	p := float64(hits) / n
	center := (p + z*z/(2*n)) / (1 + z*z/n)
	half := z * math.Sqrt((p*(1-p)+z*z/(4*n))/n) / (1 + z*z/n)
	return p, max(0, center-half), min(1, center+half)
}

func quantiles(x []int) (int, int) {
	if len(x) == 0 {
		return -1, -1
	}
	slices.Sort(x)
	return x[(len(x)-1)/2], x[(9*len(x)-1)/10]
}

func measure(e experiment) string {
	n := 768
	if e.kind == "history" {
		n = 2048
	}
	stats := make([]tally, len(methods))
	for seed := 1; seed <= n; seed++ {
		s := generate(e, uint64(seed))
		var reference float64
		for i, m := range methods {
			a := &stats[i]
			hit := a.observe(e, s, m)
			if i == 0 {
				reference = hit
			}
			a.diff.add(hit - reference)
			for j, yes := range []bool{s.count, s.seasonal, s.noisy, s.trending} {
				index := 2 * j
				if !yes {
					index++
				}
				a.groups[index].add(hit)
			}
		}
	}
	var rows strings.Builder
	cadence := "daily"
	if e.step == time.Hour {
		cadence = "hourly"
	}
	for i, a := range stats {
		hit, lo, hi := proportion(len(a.delays), float64(n))
		d50, d90 := quantiles(a.delays)
		last50, last90 := quantiles(a.last)
		fp, fl, fh := a.falseRate.interval()
		delta, dl, dh := a.diff.interval()
		fmt.Fprintf(&rows, "%s,%s,%d,%d,%s,%d,%.6f,%.6f,%.6f,%d,%d,%d,%d,%.6f,%.5f,%.5f,%.5f,%.6f,%.6f,%.6f,%.6f", cadence, e.kind, e.size, e.history, methods[i], n, hit, lo, hi, d50, d90, last50, last90, float64(a.cleanHit)/float64(n), fp, max(0, fl), fh, delta, dl, dh, float64(a.scorable)/float64(n))
		for _, group := range a.groups {
			fmt.Fprintf(&rows, ",%.6f", group.sum/group.n)
		}
		rows.WriteByte('\n')
	}
	return rows.String()
}

func (a *tally) observe(e experiment, s series, m anomaly.Method) float64 {
	h := len(s.clean) - follow
	threshold := anomaly.DefaultThreshold(m)
	clean, err := anomaly.Scores(m, s.clean, s.period)
	if err != nil {
		panic(err)
	}
	start := h
	for start < len(clean) && math.IsNaN(clean[start]) {
		start++
	}
	if start == h {
		a.scorable++
	}
	control := eval.Score(&eval.Series{Values: s.clean, ScoreFrom: start}, clean, threshold)
	if control.Points > 0 {
		a.falseRate.add(control.FalseAlarmsPer1k())
	}
	if firstFlag(clean[h:h+s.width], threshold) >= 0 {
		a.cleanHit++
	}
	end := h + s.width
	shift := e.kind == "up" || e.kind == "down"
	if shift {
		end = len(s.injected)
	}
	scores, err := anomaly.Scores(m, s.injected[:end], s.period)
	if err != nil {
		panic(err)
	}
	delay := firstFlag(scores[h:h+s.width], threshold)
	if delay < 0 {
		return 0
	}
	a.delays = append(a.delays, delay)
	if shift {
		for t := follow - 1; t >= delay; t-- {
			if math.Abs(scores[h+t]) >= threshold {
				a.last = append(a.last, t)
				break
			}
		}
	}
	return 1
}

func firstFlag(scores []float64, threshold float64) int {
	for i, v := range scores {
		if math.Abs(v) >= threshold {
			return i
		}
	}
	return -1
}
