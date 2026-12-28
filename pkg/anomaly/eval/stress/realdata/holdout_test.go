//go:build realdata

package realdata

import (
	"archive/zip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/anomaly/eval"
)

func tsf(t *testing.T, file string) io.Reader {
	t.Helper()
	z, err := zip.OpenReader(filepath.Join(os.Getenv("REALDATA_CACHE"), file+".zip"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { z.Close() })
	if len(z.File) != 1 || filepath.Ext(z.File[0].Name) != ".tsf" {
		t.Fatalf("expected a single TSF in %s", file)
	}
	f, err := z.File[0].Open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

type flags [len(methods)][]float64

func measure(t *testing.T, s eval.Series) (counts, flags) {
	t.Helper()
	var c counts
	var f flags
	for m, method := range methods {
		v, err := eval.ScoreReal(method, s)
		if err != nil {
			t.Fatal(err)
		}
		c[m] = eval.Score(&s, v, anomaly.DefaultThreshold(method))
		f[m] = v
	}
	return c, f
}

func TestHoldout(t *testing.T) {
	dir := os.Getenv("REALDATA_CACHE")
	_, wiki, err := eval.LoadWikipedia(dir)
	if err != nil {
		t.Fatal(err)
	}
	tsb, err := eval.LoadTSB(dir, "Eva")
	if err != nil {
		t.Fatal(err)
	}
	var sources []source
	for i, name := range eval.BusinessSources {
		set := source{name: name, weight: 0.10}
		series := tsb
		switch i {
		case 0:
			series = eval.Synthetic("holdout", eval.HoldoutSeeds)
			set.weight = 0.25
		case 1:
			series = wiki
			set.weight = 0.25
		}
		for _, s := range series {
			if i >= 2 && s.Family != name {
				continue
			}
			c, _ := measure(t, s)
			set.rows = append(set.rows, c)
		}
		metrics(set, counts{})
		sources = append(sources, set)
	}
	bootstrap("fixed", sources, 1)

	// samplePages shuffles all eligible pages before slicing. The first 450
	// belong to tuning and evaluation, so take the next 300 without overlap.
	pages, err := eval.SamplePages(tsf(t, "wikipedia"), 750)
	if err != nil {
		t.Fatal(err)
	}
	if pages[150].Name != wiki[0].Name || pages[449].Name != wiki[299].Name {
		t.Fatal("Wikipedia split changed")
	}
	fresh := source{name: "wiki-new", weight: 1}
	var controls counts
	for i, s := range pages[450:] {
		c, _ := measure(t, s)
		controls.add(c)
		var row counts
		var alternatives []counts
		base := s.Values
		for k := range 12 {
			s.Values = slices.Clone(base)
			eval.InjectTraffic(&s, "fresh", uint64(1001+k), uint64(i))
			c, _ = measure(t, s)
			row.add(c)
			alternatives = append(alternatives, c)
		}
		fresh.rows = append(fresh.rows, row)
		fresh.alternatives = append(fresh.alternatives, alternatives)
	}
	metrics(fresh, controls)
	bootstrap(fresh.name, []source{fresh}, 2)
	fresh.weight = 0.25
	sources[1] = fresh
	bootstrap("refreshed", sources, 3)
	fmt.Println("metrics columns: dataset backgrounds points labels method F1 precision recall FP/1k, control=unmodified FP/1k (new datasets only)")
}
