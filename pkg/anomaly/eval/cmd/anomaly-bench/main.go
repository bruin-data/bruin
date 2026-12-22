// Command anomaly-bench tunes detectors on training data, then reports macro
// business event F1, mean TSB-AD-U VUS-PR, NAB and EON on held-out data.
//
//	go run ./pkg/anomaly/eval/cmd/anomaly-bench -methods holt_winters -defaults
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"text/tabwriter"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/anomaly/eval"
)

func main() {
	cache, err := os.UserCacheDir()
	if err != nil {
		fail(err)
	}
	dir := flag.String("data-dir", filepath.Join(cache, "bruin-anomaly"), "cache for TSB-AD-U, Wikipedia and EON")
	names := flag.String("methods", "", "comma-separated method names (default all)")
	defaults := flag.Bool("defaults", false, "use each detector's existing threshold instead of tuning")
	tuneOnly := flag.Bool("tune-only", false, "report only tuning metrics, without evaluating holdout data")
	useNAB := flag.Bool("nab", true, "also benchmark on the Numenta Anomaly Benchmark")
	nabDir := flag.String("nab-dir", filepath.Join(os.TempDir(), "bruin-nab-"+eval.NABCommit[:7]), "directory to download NAB into")
	jsonOut := flag.Bool("json", false, "print the results as JSON")
	families := flag.Bool("families", false, "print per-family results")
	flag.Parse()

	methods := anomaly.Methods()
	if *names != "" {
		methods = nil
		for name := range strings.SplitSeq(*names, ",") {
			m, err := anomaly.ParseMethod(name)
			if err != nil {
				fail(err)
			}
			methods = append(methods, m)
		}
	}
	wt, wh, err := eval.LoadWikipedia(*dir)
	if err != nil {
		fail(err)
	}
	tsb, err := eval.LoadTSB(*dir, "Tuning")
	if err != nil {
		fail(err)
	}
	var suite eval.Suite
	suite.Tune = append(eval.Synthetic("tune", eval.TuneSeeds), wt...)
	var tuningFiles int
	for _, s := range tsb {
		if eval.BusinessTSB(s) {
			suite.Tune = append(suite.Tune, s)
			tuningFiles++
		}
	}
	if !*tuneOnly {
		suite.Holdout = append(eval.Synthetic("holdout", eval.HoldoutSeeds), wh...)
		if suite.TSB, err = eval.LoadTSB(*dir, "Eva"); err != nil {
			fail(err)
		}
		if suite.EON, err = eval.LoadEON(*dir); err != nil {
			fail(err)
		}
	}
	if *useNAB && !*tuneOnly {
		if err := eval.FetchNAB(*nabDir); err != nil {
			fail(err)
		}
		if suite.NAB, err = eval.LoadNAB(*nabDir); err != nil {
			fail(err)
		}
	}

	results, err := suite.Run(methods, *defaults)
	if err != nil {
		fail(err)
	}
	sort.SliceStable(results, func(i, j int) bool {
		if *tuneOnly {
			return results[i].Tune.MacroF1 > results[j].Tune.MacroF1
		}
		return results[i].Holdout.MacroF1 > results[j].Holdout.MacroF1
	})

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(results); err != nil {
			fail(err)
		}
		return
	}

	fmt.Printf("tuning: %d series (%d Wikipedia, %d business TSB-AD-U)\n", len(suite.Tune), len(wt), tuningFiles)
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	if *tuneOnly {
		fmt.Fprintln(w, "method\tthreshold\ttune macro F1\tpooled F1\tprecision\trecall\tfalse alarms/1k\tµs/point")
		for _, r := range results {
			p := r.Tune.Pooled
			fmt.Fprintf(w, "%s\t%g\t%.6f\t%s\t%s\t%s\t%.2f\t%.3f\n", r.Method, r.Threshold, r.Tune.MacroF1, f(p.F1()), f(p.Precision()), f(p.Recall()), p.FalseAlarmsPer1k(), r.MicrosPerPoint)
		}
		w.Flush()
		printSources(results, true)
		return
	}
	fmt.Printf("eval: %d synthetic, %d Wikipedia, %d TSB-AD-U (uncapped), %d NAB, %d EON\n\n", len(suite.Holdout)-len(wh), len(wh), len(suite.TSB), len(suite.NAB), len(suite.EON))
	fmt.Fprintln(w, "method\tthreshold\ttune macro F1\tmacro F1\tpooled F1\tprecision\trecall\tfalse alarms/1k\tVUS-PR\tNAB score (threshold)\tNAB at threshold\tEON F1\tµs/point")
	for _, r := range results {
		nabBest, nabAt := "-", "-"
		if r.NABScore != nil {
			nabBest = fmt.Sprintf("%.1f (%g)", *r.NABScore, r.NABThreshold)
			nabAt = fmt.Sprintf("%.1f", *r.NABScoreAtThreshold)
		}
		p := r.Holdout.Pooled
		fmt.Fprintf(w, "%s\t%g\t%.6f\t%.6f\t%s\t%s\t%s\t%.2f\t%.6f\t%s\t%s\t%s\t%.3f\n",
			r.Method, r.Threshold, r.Tune.MacroF1, r.Holdout.MacroF1, f(p.F1()), f(p.Precision()), f(p.Recall()),
			p.FalseAlarmsPer1k(), *r.VUSPR, nabBest, nabAt, f(r.EON.F1()), r.MicrosPerPoint)
	}
	w.Flush()
	printSources(results, false)
	if nab := suite.NAB; nab != nil {
		fmt.Printf("\nNAB reference: NAB's windowedGaussian detector scores %.1f here and 39.6 on the NAB scoreboard.\n", eval.NABWindowedGaussianScore(nab))
	}

	if *families {
		printFamilies("holdout F1 by family", results, func(r eval.MethodResult) map[string]eval.Counts { return r.HoldoutFamilies })
	}
}

func printSources(results []eval.MethodResult, tuneOnly bool) {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "\nmethod\tsource\tF1\tprecision\trecall\tfalse alarms/1k")
	for _, r := range results {
		b := r.Holdout
		if tuneOnly {
			b = r.Tune
		}
		for _, name := range eval.BusinessSources {
			c := b.Sources[name]
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%.2f\n", r.Method, name, f(c.F1()), f(c.Precision()), f(c.Recall()), c.FalseAlarmsPer1k())
		}
	}
	w.Flush()
}

func printFamilies(title string, results []eval.MethodResult, get func(eval.MethodResult) map[string]eval.Counts) {
	fmt.Printf("\n%s\n", title)
	names := make([]string, 0, len(get(results[0])))
	for name := range get(results[0]) {
		names = append(names, name)
	}
	sort.Strings(names)
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	header := make([]string, 0, 1+len(results))
	header = append(header, "family")
	for _, r := range results {
		header = append(header, string(r.Method))
	}
	fmt.Fprintln(w, strings.Join(header, "\t"))
	for _, name := range names {
		row := []string{name}
		for _, r := range results {
			c := get(r)[name]
			if c.TP+c.FN == 0 {
				row = append(row, fmt.Sprintf("FP=%d", c.FP))
			} else {
				row = append(row, f(c.F1()))
			}
		}
		fmt.Fprintln(w, strings.Join(row, "\t"))
	}
	w.Flush()
}

func f(v float64) string { return fmt.Sprintf("%.3f", v) }

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
