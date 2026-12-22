//go:build realdata

package realdata

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/anomaly/eval"
)

var methods = [...]anomaly.Method{
	anomaly.MethodCalibratedAR, anomaly.MethodCalibratedBlend, anomaly.MethodShape,
	anomaly.MethodChangePoint, anomaly.MethodHoltWinters,
}

// One draw always includes all five methods on the very same series.
type counts [len(methods)]eval.Counts

func (c *counts) add(other counts) {
	for m := range c {
		c[m].Add(other[m])
	}
}

type scores [len(methods)]float64

type source struct {
	name   string
	rows   []counts
	weight float64
	// For fresh Wikipedia, each row is a page with several alternative
	// incident sets. Redraw just one set per page in a 300-page replicate.
	alternatives [][]counts
}

func (s source) pool(r *rand.Rand) counts {
	var c counts
	for i := range s.rows {
		switch {
		case r == nil:
			c.add(s.rows[i])
		case s.alternatives != nil:
			page := s.alternatives[r.IntN(len(s.alternatives))]
			c.add(page[r.IntN(len(page))])
		default:
			c.add(s.rows[r.IntN(len(s.rows))])
		}
	}
	return c
}

func macro(sources []source, r *rand.Rand) scores {
	var f scores
	for _, s := range sources {
		for m, c := range s.pool(r) {
			f[m] += s.weight * c.F1()
		}
	}
	return f
}

func metrics(s source, controls counts) {
	for i, c := range s.pool(nil) {
		control := "-"
		if controls[i].Points > 0 {
			control = fmt.Sprintf("%.4f", controls[i].FalseAlarmsPer1k())
		}
		fmt.Printf("metrics %s %d %d %d %s %.5f %.5f %.5f %.4f control=%s TP=%d FP=%d FN=%d\n",
			s.name, len(s.rows), c.Points, c.TP+c.FN, methods[i], c.F1(), c.Precision(), c.Recall(), c.FalseAlarmsPer1k(), control, c.TP, c.FP, c.FN)
	}
}

func bootstrap(name string, sources []source, stream uint64) {
	const repeats = 20000
	r := rand.New(rand.NewPCG(20261215, stream)) //nolint:gosec // reproducible measurement
	point := macro(sources, nil)
	draws := make([]scores, repeats)
	var wins scores
	for i := range draws {
		d := macro(sources, r)
		draws[i] = d
		best := slices.Max(d[:])
		ties := 0
		for _, v := range d {
			if v == best {
				ties++
			}
		}
		for m, v := range d {
			if v == best {
				wins[m] += 1 / float64(ties)
			}
		}
	}
	values := make([]float64, repeats)
	for m, method := range methods {
		for i, d := range draws {
			values[i] = d[m]
		}
		slices.Sort(values)
		fmt.Printf("F1 %s %s %.6f [%.6f,%.6f] first=%.3f%%\n", name, method, point[m], values[repeats/40], values[repeats-repeats/40-1], wins[m]*100/repeats)
		for j := m + 1; j < len(methods); j++ {
			positive := 0
			for i, d := range draws {
				values[i] = d[m] - d[j]
				if values[i] > 0 {
					positive++
				}
			}
			slices.Sort(values)
			fmt.Printf("diff %s %s-%s %.6f [%.6f,%.6f] positive=%.3f%%\n", name, method, methods[j], point[m]-point[j], values[repeats/40], values[repeats-repeats/40-1], float64(positive)*100/repeats)
		}
	}
}

func TestPoolBeforeWeighting(t *testing.T) {
	t.Parallel()
	// First source has F1 2/(2+8) despite a perfect first series.
	a := source{rows: []counts{{{TP: 1}}, {{FP: 8}}}, weight: 0.25}
	b := source{rows: []counts{{{TP: 3}}}, weight: 0.75}
	if got := macro([]source{a, b}, nil); got != (scores{0.8}) {
		t.Fatal(got)
	}
}
