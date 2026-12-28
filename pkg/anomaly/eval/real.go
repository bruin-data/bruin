package eval

import (
	"archive/zip"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	tsbURL     = "https://raw.githubusercontent.com/TheDatumOrg/TSB-AD/303dffbfc11612995b17b06633f8c9d0ea0e38e5/"
	tsbArchive = "TSB-AD-U.zip"
)

// LoadTSB reads an official TSB-AD-U file list (Tuning or Eva) directly from
// the cached archive. The tr_ prefix supplies history for event F1. Keep all
// labels, even those in training, for TSB's full-series VUS-PR metric.
func LoadTSB(dir, split string) ([]Series, error) {
	if split != "Tuning" && split != "Eva" {
		return nil, fmt.Errorf("unknown TSB-AD-U split %q", split)
	}
	list := "TSB-AD-U-" + split + ".csv"
	if err := fetchFile(dir, list, tsbURL+"Datasets/File_List/"+list); err != nil {
		return nil, err
	}
	if err := fetchFile(dir, tsbArchive, "https://thedatum.org/datasets/"+tsbArchive); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(dir, list))
	if err != nil {
		return nil, err
	}
	names := strings.Fields(string(raw))
	if len(names) < 2 || names[0] != "file_name" {
		return nil, fmt.Errorf("invalid file list %s", list)
	}
	z, err := zip.OpenReader(filepath.Join(dir, tsbArchive))
	if err != nil {
		return nil, err
	}
	defer z.Close()
	series := make([]Series, len(names)-1)
	for i, name := range names[1:] {
		parts := strings.Split(name, "_")
		if len(parts) < 6 || parts[len(parts)-4] != "tr" {
			return nil, fmt.Errorf("invalid TSB-AD-U filename %q", name)
		}
		prefix, err := strconv.Atoi(parts[len(parts)-3])
		if err != nil || prefix < 0 {
			return nil, fmt.Errorf("invalid training prefix in %s", name)
		}
		f, err := z.Open("TSB-AD-U/" + name)
		if err != nil {
			return nil, err
		}
		series[i] = Series{Set: split, Name: name, Family: parts[1], ScoreFrom: prefix}
		err = readLabeled(f, series[i:i+1], 0)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if prefix >= len(series[i].Values) {
			return nil, fmt.Errorf("no points after training prefix in %s", name)
		}
	}
	return series, nil
}

// LoadEON reads Ericsson's original EON1-Cell-U KPIs for separate evaluation
// only (CC BY-ND 4.0). Both -1 (drop) and +1 (spike) count as anomalies.
func LoadEON(dir string) ([]Series, error) {
	const name = "EON1-Cell-U.csv"
	const url = "https://raw.githubusercontent.com/EricssonResearch/eon/f8a8b418ed45ff13d7ea9e0793e1bc98da3a8a5c/" + name
	if err := fetchFile(dir, name, url); err != nil {
		return nil, err
	}
	f, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	series := make([]Series, 10)
	for i := range series {
		series[i] = Series{Set: "EON", Family: "EON", Name: string(rune('A' + i)), Step: 15 * time.Minute}
	}
	return series, readLabeled(f, series, 1)
}

func readLabeled(r io.Reader, series []Series, offset int) error {
	reader := csv.NewReader(r)
	reader.ReuseRecord = true
	reader.FieldsPerRecord = offset + 2*len(series)
	if _, err := reader.Read(); err != nil {
		return err
	}
	for {
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		for i := range series {
			s := &series[i]
			v, label := row[offset+2*i], row[offset+2*i+1]
			x, err := strconv.ParseFloat(v, 64)
			if err != nil || math.IsNaN(x) || math.IsInf(x, 0) || (label != "0" && label != "1" && label != "-1") {
				return fmt.Errorf("invalid value or label at row %d: %q, %q", len(s.Values)+2, v, label)
			}
			n := len(s.Values)
			s.Values = append(s.Values, x)
			if label != "0" {
				last := len(s.Windows) - 1
				if last >= 0 && s.Windows[last].End == n-1 {
					s.Windows[last].End = n
				} else {
					s.Windows = append(s.Windows, Window{Start: n, End: n, Kind: "labeled"})
				}
			}
		}
	}
}
