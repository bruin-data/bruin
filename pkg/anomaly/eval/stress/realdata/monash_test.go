//go:build realdata

package realdata

import (
	"bufio"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/anomaly/eval"
)

const day = 24 * time.Hour

type design struct {
	step                         time.Duration
	length, history, lag, events int
}

func TestMonash(t *testing.T) {
	daily := design{day, 365, 42, 7, 3}
	weekly := design{7 * day, 156, 26, 1, 1}
	monthly := design{30 * day, 120, 36, 12, 1}
	hourly := design{time.Hour, 126 * 24, 504, 24, 20}
	for i, ds := range []struct {
		name, file string
		design
	}{
		{"M4-D", "m4_daily_dataset", daily},
		{"M4-W", "m4_weekly_dataset", weekly},
		{"M4-M", "m4_monthly_dataset", monthly},
		{"Tourism-M", "tourism_monthly_dataset", monthly},
		{"Dominick-W", "dominick_dataset", weekly},
		{"NN5-D", "nn5_daily_dataset_without_missing_values", daily},
		{"COVID-D", "covid_deaths_dataset", design{day, 212, 84, 7, 1}},
		{"Electricity", "electricity_hourly_dataset", hourly},
		{"Traffic", "traffic_hourly_dataset", hourly},
	} {
		seed := uint64(3100 + 2*i)
		series := sample(t, ds.file, ds.design, seed)
		if ds.step != time.Hour {
			compare(t, ds.name, series, ds.design, seed)
			continue
		}
		// Compare the same sites and calendar dates at both resolutions.
		// Electricity is summed; traffic is a fractional occupancy, so average it.
		compare(t, ds.name+"-H", series, hourly, seed)
		sparse := hourly
		sparse.events = 1
		compare(t, ds.name+"-H1", series, sparse, seed+100)
		byDay := design{day, 126, 42, 7, 1}
		var aggregated []eval.Series
		for _, s := range series {
			v := dailyTotals(s.Values, ds.name == "Traffic")
			if noise(v, byDay.lag) == 0 {
				continue
			}
			s.Values, s.Step, s.ScoreFrom = v, day, byDay.history
			aggregated = append(aggregated, s)
		}
		compare(t, ds.name+"-D", aggregated, byDay, seed+1)
	}
}

func dailyTotals(hours []float64, average bool) []float64 {
	days := make([]float64, len(hours)/24)
	for i, x := range hours {
		days[i/24] += x
	}
	if average {
		for i := range days {
			days[i] /= 24
		}
	}
	return days
}

func sample(t *testing.T, file string, d design, seed uint64) []eval.Series {
	t.Helper()
	scan := bufio.NewScanner(tsf(t, "realdata/"+file))
	scan.Buffer(nil, 1<<20)
	for scan.Scan() && scan.Text() != "@data" {
	}
	var rows []string
	for scan.Scan() {
		rows = append(rows, scan.Text())
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(seed, 0)) //nolint:gosec // reproducible sample
	var sample []eval.Series
	for _, index := range r.Perm(len(rows)) {
		row := rows[index]
		name, _, _ := strings.Cut(row, ":")
		fields := strings.Split(row[strings.LastIndexByte(row, ':')+1:], ",")
		if len(fields) < d.length {
			continue
		}
		stride := 1
		if d.step == time.Hour {
			stride = 24
		}
		offset := stride * r.IntN((len(fields)-d.length)/stride+1)
		v := make([]float64, d.length)
		positive := 0
		for i, f := range fields[offset : offset+d.length] {
			x, err := strconv.ParseFloat(f, 64)
			if err != nil || math.IsNaN(x) || math.IsInf(x, 0) {
				t.Fatalf("invalid %s %s: %q", file, name, f)
			}
			v[i] = x
			if x > 0 {
				positive++
			}
		}
		if slices.Min(v) < 0 || positive*2 < len(v) || (d.step == time.Hour && positive*100 < 95*len(v)) || noise(v, d.lag) == 0 {
			continue
		}
		sample = append(sample, eval.Series{Name: fmt.Sprintf("%s+%d", name, offset), Values: v, Step: d.step, ScoreFrom: d.history})
		if len(sample) == 200 {
			break
		}
	}
	if len(sample) == 0 {
		t.Fatalf("no eligible series in %s", file)
	}
	return sample
}

// Use the benchmark's traffic scale at the relevant lag, without the floor
// of one page view (e.g. highway occupancy is measured in fractions).
func noise(v []float64, lag int) float64 {
	diffs := make([]float64, len(v)-lag)
	for i := range diffs {
		diffs[i] = math.Abs(v[i+lag] - v[i])
	}
	slices.Sort(diffs)
	return diffs[len(diffs)/2] / (math.Sqrt2 * 0.67449)
}

func inject(t *testing.T, s eval.Series, d design, seed, stream uint64) eval.Series {
	t.Helper()
	r := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // paired injections
	base := s.Values
	s.Values = make([]float64, len(base))
	sigma := make([]float64, len(base))
	scale := noise(base, d.lag)
	for i, v := range base {
		sigma[i] = min(scale, 0.1*v)
	}
	for range 10000 {
		copy(s.Values, base)
		eval.InjectReal(r, &s, base, sigma, d.lag, d.events)
		shifts, visible := 0, true
		for _, w := range s.Windows {
			if w.Kind == "level_shift" {
				shifts++
			}
			if base[w.Start] == 0 || base[w.Start] == s.Values[w.Start] {
				visible = false
			}
		}
		if shifts <= 1 && visible && len(s.Windows) == d.events {
			return s
		}
	}
	t.Fatalf("cannot inject %s seed %d stream %d", s.Name, seed, stream)
	return s
}

func compare(t *testing.T, name string, series []eval.Series, d design, seed uint64) {
	t.Helper()
	set := source{name: name, weight: 1}
	var controls counts
	var background example
	var examples, outageExamples [len(methods)]example
	var outages counts
	for i, base := range series {
		control, original := measure(t, base)
		controls.add(control)
		background.background(t, base, original)
		var row counts
		for k := range 4 {
			stream := uint64(4*i + k + 1)
			s := inject(t, base, d, seed, stream)
			c, f := measure(t, s)
			row.add(c)
			for m := 1; m < len(methods); m++ {
				examples[m].find(t, m, 1, base, s, original, f, seed, stream)
				if d.step == time.Hour {
					outageExamples[m].find(t, m, 3, base, s, original, f, seed, stream)
				}
			}
			for _, w := range s.Windows {
				if w.Kind != "outage" {
					continue
				}
				for m, method := range methods {
					threshold := anomaly.DefaultThreshold(method)
					if slices.ContainsFunc(f[m][w.Start:w.End+1], func(x float64) bool { return math.Abs(x) >= threshold }) {
						outages[m].TP++
					} else {
						outages[m].FN++
					}
				}
			}
		}
		set.rows = append(set.rows, row)
	}
	metrics(set, controls)
	bootstrap(name, []source{set}, seed)
	if background.text != "" {
		fmt.Printf("background %s AR/blend %s\n", name, background.text)
	}
	for m := range methods {
		fmt.Printf("outages %s %s %d/%d\n", name, methods[m], outages[m].TP, outages[m].TP+outages[m].FN)
		for _, e := range []example{examples[m], outageExamples[m]} {
			if e.text != "" {
				fmt.Printf("repro %s %s %s\n", name, methods[m], e.text)
			}
		}
	}
}
