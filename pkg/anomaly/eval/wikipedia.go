package eval

import (
	"archive/zip"
	"bufio"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// LoadWikipedia samples distinct pages from Monash's zero-filled Kaggle
// Wikipedia traffic dataset (https://doi.org/10.5281/zenodo.4656075, CC BY 4.0).
// Assign pages to splits before injecting incidents, never reuse a background.
func LoadWikipedia(dir string) (tune, holdout []Series, err error) {
	const dataset = "kaggle_web_traffic_dataset_without_missing_values"
	const url = "https://zenodo.org/records/4656075/files/" + dataset + ".zip?download=1"
	if err := fetchFile(dir, "wikipedia.zip", url); err != nil {
		return nil, nil, err
	}
	z, err := zip.OpenReader(filepath.Join(dir, "wikipedia.zip"))
	if err != nil {
		return nil, nil, err
	}
	defer z.Close()
	f, err := z.Open(dataset + ".tsf")
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	const perSeed = 15
	pages, err := samplePages(f, perSeed*(len(TuneSeeds)+len(HoldoutSeeds)))
	if err != nil {
		return nil, nil, err
	}
	tune, holdout = pages[:perSeed*len(TuneSeeds)], pages[perSeed*len(TuneSeeds):]
	for i := range tune {
		injectTraffic(&tune[i], "tune", TuneSeeds[i/perSeed], uint64(i%perSeed))
	}
	for i := range holdout {
		injectTraffic(&holdout[i], "holdout", HoldoutSeeds[i/perSeed], uint64(i%perSeed))
	}
	return tune, holdout, nil
}

func samplePages(r io.Reader, count int) ([]Series, error) {
	rng := rand.New(rand.NewPCG(4656075, 1)) //nolint:gosec // reproducible sample
	scan := bufio.NewScanner(r)
	for scan.Scan() && scan.Text() != "@data" {
	}
	// Thin uniformly before parsing, then shuffle so consecutive pages in
	// the archive (often the same language) don't all go to the same split.
	var pages []Series
	for scan.Scan() {
		if rng.IntN(20) != 0 {
			continue
		}
		name, rest, _ := strings.Cut(scan.Text(), ":")
		_, data, _ := strings.Cut(rest, ":")
		var values []float64
		busy, positive := 0, 0
		for field := range strings.SplitSeq(data, ",") {
			v, err := strconv.Atoi(field)
			if err != nil {
				return nil, fmt.Errorf("page %s: %w", name, err)
			}
			values = append(values, float64(v))
			if v > 0 {
				positive++
			}
			if v >= 50 {
				busy++
			}
		}
		if len(values) == 803 && positive*100 >= 95*len(values) && 2*busy >= len(values) {
			pages = append(pages, Series{Name: name, Family: "wikipedia", Step: day, ScoreFrom: 42, Values: values})
		}
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	if len(pages) < count {
		return nil, fmt.Errorf("need %d eligible Wikipedia pages, got %d", count, len(pages))
	}
	rng.Shuffle(len(pages), func(i, j int) { pages[i], pages[j] = pages[j], pages[i] })
	return slices.Clone(pages[:count]), nil
}

func injectTraffic(s *Series, set string, seed, stream uint64) {
	s.Set = set
	f := family{
		n: len(s.Values), scoreFrom: s.ScoreFrom, step: day, period: 7, nonneg: true,
		kinds: []string{kindSpike, kindDrop, kindDip, kindOutage, kindLevelShift}, count: 6,
	}
	rng := rand.New(rand.NewPCG(seed, 100+stream)) //nolint:gosec // reproducible injections
	// For independent Gaussian noise the median absolute week-on-week
	// difference is sqrt(2)*0.67449 sigma. Limit downward shifts on noisy
	// pages so an incident doesn't permanently flatten their traffic.
	base := slices.Clone(s.Values)
	diffs := make([]float64, len(base)-7)
	for i := range diffs {
		diffs[i] = math.Abs(base[i+7] - base[i])
	}
	slices.Sort(diffs)
	noise := max(1, diffs[len(diffs)/2]/(math.Sqrt2*0.67449))
	sigma := make([]float64, len(base))
	for i, v := range base {
		sigma[i] = min(noise, 0.1*v)
	}
	for {
		copy(s.Values, base)
		s.Windows = f.injectWindows(rng, s.Values, base, sigma)
		shifts, visible := 0, true
		for _, w := range s.Windows {
			if w.Kind == kindLevelShift {
				shifts++
			}
			if base[w.Start] == 0 {
				visible = false
			}
		}
		if shifts <= 1 && visible {
			return
		}
	}
}
