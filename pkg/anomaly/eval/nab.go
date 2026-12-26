package eval

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// NABCommit pins the Numenta Anomaly Benchmark revision the benchmark uses.
const NABCommit = "ea702d75cc2258d9d7dd35ca8e5e2539d71f3140"

const nabRawURL = "https://raw.githubusercontent.com/numenta/NAB/" + NABCommit + "/"

const nabLabelsFile = "labels/combined_windows.json"

// FetchNAB downloads the NAB labels and data files into dir, skipping files
// that are already there.
func FetchNAB(dir string) error {
	if err := fetchFile(dir, nabLabelsFile, nabRawURL+nabLabelsFile); err != nil {
		return err
	}
	labels, err := readNABLabels(dir)
	if err != nil {
		return err
	}
	for _, name := range sortedKeys(labels) {
		if err := fetchFile(dir, filepath.Join("data", name), nabRawURL+"data/"+name); err != nil {
			return err
		}
	}
	return nil
}

func fetchFile(dir, rel, url string) error {
	path := filepath.Join(dir, rel)
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	resp, err := http.Get(url) //nolint:gosec,noctx // pinned public URL
	if err != nil {
		return fmt.Errorf("download %s: %w", rel, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download %s: %s", rel, resp.Status)
	}
	f, err := os.CreateTemp(filepath.Dir(path), "*.part")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := io.Copy(f, resp.Body); err != nil {
		f.Close()
		return fmt.Errorf("download %s: %w", rel, err)
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func readNABLabels(dir string) (map[string][][2]string, error) {
	raw, err := os.ReadFile(filepath.Join(dir, nabLabelsFile))
	if err != nil {
		return nil, err
	}
	var labels map[string][][2]string
	if err := json.Unmarshal(raw, &labels); err != nil {
		return nil, fmt.Errorf("parse %s: %w", nabLabelsFile, err)
	}
	return labels, nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

const nabTimeLayout = "2006-01-02 15:04:05"

// LoadNAB reads the NAB series fetched into dir. As in NAB's own scorer, the
// first 15% of each series, at most 750 points, is a probationary period that
// is not scored.
func LoadNAB(dir string) ([]Series, error) {
	labels, err := readNABLabels(dir)
	if err != nil {
		return nil, err
	}
	out := make([]Series, 0, len(labels))
	for _, name := range sortedKeys(labels) {
		times, values, err := readNABData(filepath.Join(dir, "data", name))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		s := Series{
			Set:       "nab",
			Family:    strings.Split(name, "/")[0],
			Name:      strings.TrimSuffix(name, ".csv"),
			Step:      medianStep(times),
			Values:    values,
			ScoreFrom: min(int(0.15*float64(len(values))), 750),
		}
		for _, w := range labels[name] {
			start, err1 := time.Parse(nabTimeLayout+".000000", w[0])
			end, err2 := time.Parse(nabTimeLayout+".000000", w[1])
			if err1 != nil || err2 != nil {
				return nil, fmt.Errorf("%s: bad label window %v", name, w)
			}
			lo := sort.Search(len(times), func(i int) bool { return !times[i].Before(start) })
			hi := sort.Search(len(times), func(i int) bool { return times[i].After(end) }) - 1
			if lo <= hi {
				s.Windows = append(s.Windows, Window{Start: lo, End: hi, Kind: "labeled"})
			}
		}
		out = append(out, s)
	}
	return out, nil
}

func readNABData(path string) ([]time.Time, []float64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, nil, err
	}
	times := make([]time.Time, 0, len(rows))
	values := make([]float64, 0, len(rows))
	for i, row := range rows {
		if i == 0 || len(row) < 2 {
			continue // header
		}
		t, err := time.Parse(nabTimeLayout, row[0])
		if err != nil {
			return nil, nil, fmt.Errorf("row %d: %w", i, err)
		}
		v, err := strconv.ParseFloat(row[1], 64)
		if err != nil {
			return nil, nil, fmt.Errorf("row %d: %w", i, err)
		}
		times = append(times, t)
		values = append(values, v)
	}
	return times, values, nil
}

func medianStep(times []time.Time) time.Duration {
	if len(times) < 2 {
		return 0
	}
	steps := make([]time.Duration, len(times)-1)
	for i := range steps {
		steps[i] = times[i+1].Sub(times[i])
	}
	sort.Slice(steps, func(i, j int) bool { return steps[i] < steps[j] })
	return steps[len(steps)/2]
}
