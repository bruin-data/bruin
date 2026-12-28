package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/civil"
	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/query"
	semantic "github.com/bruin-data/bruin/semantic-engine"
	"github.com/fatih/color"
	"github.com/pkg/errors"
	"github.com/urfave/cli/v3"
)

const (
	defaultAnomalyMaxSeries = 500
	// maxAnomalyDrivers is how many segments an anomaly in the total lists.
	maxAnomalyDrivers = 3
)

func semanticAnomaliesCommand(isDebug *bool) *cli.Command {
	flags := append(
		semanticSharedFlags(), //nolint:gocritic // semanticSharedFlags returns a fresh slice
		&cli.StringSliceFlag{
			Name:     "metric",
			Usage:    "metric to check for anomalies, can be repeated",
			Required: true,
		},
		&cli.StringFlag{
			Name:     "time",
			Aliases:  []string{"t"},
			Usage:    "time dimension to build the series on, as name or name:granularity, e.g. order_date:day",
			Required: true,
		},
		&cli.StringSliceFlag{
			Name:  "dimension",
			Usage: "dimension to split the series by, such as country, can be repeated",
		},
		&cli.StringSliceFlag{
			Name:  "filter",
			Usage: `semantic filter as JSON, e.g. '{"dimension":"country","operator":"equals","value":"US"}'`,
		},
		&cli.StringSliceFlag{
			Name:  "segment",
			Usage: "semantic segment to apply, can be repeated",
		},
		&cli.StringFlag{
			Name:  "start-date",
			Usage: "only read time buckets on or after this date",
		},
		&cli.StringFlag{
			Name:  "end-date",
			Usage: "only read time buckets on or before this date; buckets up to it without rows count as zero",
		},
		&cli.StringFlag{
			Name:  "method",
			Usage: "detection method: auto, " + anomalyMethodList(),
			Value: "auto",
		},
		&cli.FloatFlag{
			Name:  "threshold",
			Usage: "how many standard deviations from the expected value make an anomaly; defaults to the method's tuned threshold",
		},
		&cli.IntFlag{
			Name:  "period",
			Usage: "seasonal period in time buckets, such as 7 for a weekly cycle in daily data; 0 detects it, 1 disables seasonality",
		},
		&cli.StringFlag{
			Name:  "direction",
			Usage: "which deviations count as anomalies: both, spike, or drop",
		},
		&cli.FloatFlag{
			Name:  "min-change",
			Usage: "smallest change from the expected value to report, as a fraction of it, such as 0.1 for 10%",
		},
		&cli.FloatFlag{
			Name:  "min-delta",
			Usage: "smallest absolute difference from the expected value to report, in the metric's units",
		},
		&cli.StringSliceFlag{
			Name:  "param",
			Usage: "detection method parameter as name=value, such as alpha=0.3, can be repeated",
		},
		&cli.IntFlag{
			Name:  "last",
			Usage: "only report anomalies in the last N time buckets, such as 1 to check the latest value",
		},
		&cli.IntFlag{
			Name:  "max-series",
			Usage: "maximum number of dimension combinations to check, keeping the largest by the first metric",
			Value: defaultAnomalyMaxSeries,
		},
		&cli.BoolFlag{
			Name:  "fail-on-anomaly",
			Usage: "exit with code 1 when an anomaly is reported",
		},
	)

	return &cli.Command{
		Name:      "anomalies",
		Aliases:   []string{"anomaly", "detect-anomalies"},
		Usage:     "fetch a semantic metric over time and report the points that break from its expected pattern",
		ArgsUsage: "[path to semantic directory]",
		Flags:     flags,
		Action: func(ctx context.Context, c *cli.Command) error {
			output := semanticOutput(c)
			if output == "json" {
				color.Output = io.Discard
			}

			catalog, err := loadSemanticCommandCatalog(ctx, c, *isDebug)
			if err != nil {
				printError(err, output, "Failed to load semantic models")
				return cli.Exit("", 1)
			}
			defer catalog.Close()

			report, err := runSemanticAnomalies(ctx, catalog, c)
			if err != nil {
				printError(err, output, "Failed to detect anomalies")
				return cli.Exit("", 1)
			}
			if output == "json" {
				if err := printSemanticJSON(report); err != nil {
					return err
				}
			} else {
				printSemanticAnomalyReport(report)
			}
			if c.Bool("fail-on-anomaly") && len(report.Anomalies) > 0 {
				return cli.Exit("", 1)
			}
			return nil
		},
	}
}

func anomalyMethodList() string {
	names := make([]string, 0, len(anomaly.Methods()))
	for _, m := range anomaly.Methods() {
		names = append(names, string(m))
	}
	return strings.Join(names, ", ")
}

type semanticAnomalyReport struct {
	Model         string         `json:"model"`
	Connection    string         `json:"connection"`
	TimeDimension string         `json:"time_dimension"`
	Dimensions    []string       `json:"dimensions,omitempty"`
	Metrics       []string       `json:"metrics"`
	Method        anomaly.Method `json:"method"`
	Threshold     float64        `json:"threshold"`
	Step          string         `json:"step"`
	// LatestBucket is the last time bucket checked. With --end-date it is
	// the last complete bucket up to that date, even when it has no rows.
	LatestBucket string `json:"latest_bucket"`
	// ScoredSeries counts the series with at least one scored point.
	ScoredSeries int                     `json:"scored_series"`
	Anomalies    []semanticAnomaly       `json:"anomalies"`
	Series       []semanticAnomalySeries `json:"series"`
	// SkippedSeries counts dimension combinations left out by --max-series.
	SkippedSeries int      `json:"skipped_series,omitempty"`
	Warnings      []string `json:"warnings,omitempty"`
	Queries       []string `json:"queries"`
}

type semanticAnomalySeries struct {
	Metric     string            `json:"metric"`
	Dimensions map[string]string `json:"dimensions,omitempty"`
	Period     int               `json:"period"`
	// Filled counts time buckets without a row, which are scored as zero.
	Filled int `json:"filled_buckets,omitempty"`
	// Anomalies counts the reported anomalies, only among the last buckets
	// with --last. Points still mark every anomalous bucket.
	Anomalies int                    `json:"anomalies"`
	Points    []semanticAnomalyPoint `json:"points"`
}

type semanticAnomalyPoint struct {
	Time     string  `json:"time"`
	Value    float64 `json:"value"`
	Expected float64 `json:"expected,omitempty"`
	Lower    float64 `json:"lower,omitempty"`
	Upper    float64 `json:"upper,omitempty"`
	Score    float64 `json:"score,omitempty"`
	Anomaly  bool    `json:"anomaly,omitempty"`
	Warmup   bool    `json:"warmup,omitempty"`
}

type semanticAnomaly struct {
	Metric     string            `json:"metric"`
	Dimensions map[string]string `json:"dimensions,omitempty"`
	Time       string            `json:"time"`
	Value      float64           `json:"value"`
	Expected   float64           `json:"expected"`
	Lower      float64           `json:"lower"`
	Upper      float64           `json:"upper"`
	Score      float64           `json:"score"`
	// Change is the relative difference from the expected value, such as
	// -0.38 for a value 38% below it. It is omitted when the expected value
	// is zero.
	Change    *float64               `json:"change,omitempty"`
	Direction string                 `json:"direction"`
	Summary   string                 `json:"summary"`
	Drivers   []semanticAnomalyDrive `json:"drivers,omitempty"`

	time time.Time
}

// semanticAnomalyDrive is one dimension combination's part in an anomaly of
// the total: how far it was from its own expected value at that time.
type semanticAnomalyDrive struct {
	Dimensions map[string]string `json:"dimensions"`
	Value      float64           `json:"value"`
	Expected   float64           `json:"expected"`
	Deviation  float64           `json:"deviation"`
	// Share is the part of the total's deviation this segment explains. For
	// sums and counts it is Deviation divided by the total's deviation. For
	// a ratio, such as a conversion rate, Deviation is first weighted by the
	// segment's share of the ratio's denominator.
	Share float64 `json:"share"`
}

type anomalyRequest struct {
	timeRef    semantic.DimensionRef
	dimensions []semantic.DimensionRef
	metrics    []string
	filters    []semantic.Filter
	segments   []string
	method     anomaly.Method
	opts       anomaly.Options
	last       int
	maxSeries  int
	window     bucketWindow
}

func parseAnomalyRequest(c *cli.Command) (*anomalyRequest, error) {
	req := &anomalyRequest{
		metrics:   c.StringSlice("metric"),
		segments:  c.StringSlice("segment"),
		last:      c.Int("last"),
		maxSeries: c.Int("max-series"),
	}
	var err error
	if req.timeRef, err = parseSemanticDimensionRef(c.String("time")); err != nil {
		return nil, err
	}
	for _, raw := range c.StringSlice("dimension") {
		ref, err := parseSemanticDimensionRef(raw)
		if err != nil {
			return nil, err
		}
		if ref.Name == req.timeRef.Name && ref.Granularity == req.timeRef.Granularity {
			return nil, errors.Errorf("dimension %q is already the time dimension", raw)
		}
		req.dimensions = append(req.dimensions, ref)
	}
	filters, err := semanticFilterInputs(c.StringSlice("filter"))
	if err != nil {
		return nil, err
	}
	for _, raw := range filters {
		var f semantic.Filter
		if err := json.Unmarshal([]byte(raw), &f); err != nil {
			return nil, errors.Wrapf(err, "failed to parse semantic filter %q", raw)
		}
		req.filters = append(req.filters, f)
	}
	if v := strings.TrimSpace(c.String("start-date")); v != "" {
		if req.window.start, err = anomalyTime(v); err != nil {
			return nil, errors.Wrap(err, "--start-date")
		}
		req.filters = append(req.filters, semantic.Filter{Dimension: req.timeRef.Name, Operator: "gte", Value: v})
	}
	if v := strings.TrimSpace(c.String("end-date")); v != "" {
		// A date covers the whole day, including timestamps after midnight.
		if day, err := time.Parse(time.DateOnly, v); err == nil {
			req.window.endBefore = day.AddDate(0, 0, 1)
			req.filters = append(req.filters, semantic.Filter{Dimension: req.timeRef.Name, Operator: "lt", Value: req.window.endBefore.Format(time.DateOnly)})
		} else {
			t, err := anomalyTime(v)
			if err != nil {
				return nil, errors.Wrap(err, "--end-date")
			}
			req.window.endBefore = t.Add(time.Nanosecond)
			req.filters = append(req.filters, semantic.Filter{Dimension: req.timeRef.Name, Operator: "lte", Value: v})
		}
	}
	switch {
	case req.last < 0:
		return nil, errors.New("--last cannot be negative")
	case req.maxSeries < 1:
		return nil, errors.New("--max-series must be at least 1")
	case c.IsSet("threshold") && c.Float("threshold") <= 0:
		return nil, errors.New("--threshold must be positive")
	}

	if req.method, err = anomaly.ParseMethod(c.String("method")); err != nil {
		return nil, err
	}
	params, err := parseAnomalyParams(c.StringSlice("param"))
	if err != nil {
		return nil, err
	}
	req.opts = anomaly.Options{
		Threshold: c.Float("threshold"),
		Period:    c.Int("period"),
		Direction: anomaly.Direction(c.String("direction")),
		MinChange: c.Float("min-change"),
		MinDelta:  c.Float("min-delta"),
	}
	if len(params) > 0 {
		req.opts.Params = params
	}
	// Check the settings before any query runs.
	if err := anomaly.Validate(req.method, req.opts); err != nil {
		return nil, err
	}
	return req, nil
}

// parseAnomalyParams reads --param values of the form name=value.
func parseAnomalyParams(raw []string) (map[string]float64, error) {
	params := map[string]float64{}
	for _, p := range raw {
		name, value, ok := strings.Cut(p, "=")
		name = strings.TrimSpace(name)
		if !ok || name == "" {
			return nil, errors.Errorf("--param %q must be name=value, such as alpha=0.3", p)
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		if err != nil {
			return nil, errors.Errorf("--param %s: %q is not a number", name, value)
		}
		params[name] = v
	}
	return params, nil
}

func (r *anomalyRequest) query(split bool) *semantic.Query {
	q := &semantic.Query{
		Dimensions: []semantic.DimensionRef{r.timeRef},
		Metrics:    r.metrics,
		Filters:    r.filters,
		Segments:   r.segments,
		Sort:       []semantic.SortSpec{{Name: r.timeRef.Name, Direction: "asc"}},
	}
	if split {
		q.Dimensions = append(q.Dimensions, r.dimensions...)
	}
	return q
}

func runSemanticAnomalies(ctx context.Context, catalog *semanticCommandCatalog, c *cli.Command) (*semanticAnomalyReport, error) {
	if len(catalog.Selected) != 1 {
		return nil, errors.New("pass exactly one --model to check for anomalies")
	}
	name := catalog.Selected[0]
	if err, invalid := catalog.Invalid[name]; invalid {
		return nil, err
	}
	model := catalog.Models[name]
	req, err := parseAnomalyRequest(c)
	if err != nil {
		return nil, err
	}
	// Weights let drivers of a ratio, such as a conversion rate, account for
	// each segment's size. Without them the drivers use plain deviations.
	weighted, weights := withAnomalyWeights(model, req.metrics)
	engine, err := semantic.NewEngineWithModels(weighted, catalog.Models)
	if err != nil {
		weights = nil
		if engine, err = semantic.NewEngineWithModels(model, catalog.Models); err != nil {
			return nil, errors.Wrapf(err, "model '%s'", name)
		}
	}
	resolved, err := catalog.Connections.resolve(model)
	if err != nil {
		return nil, errors.Wrapf(err, "model '%s'", name)
	}
	if resolved == nil {
		return nil, errors.Errorf("model '%s' has no connection; set source.connection in the model or pass --connection", name)
	}
	selector, ok := resolved.Conn.(Selector)
	if !ok {
		return nil, errors.Errorf("connection '%s' does not support running queries", resolved.Name)
	}
	engine.Dialect = resolved.Dialect

	report := &semanticAnomalyReport{
		Model:         name,
		Connection:    resolved.Name,
		TimeDimension: dimensionRefString(req.timeRef),
		Metrics:       req.metrics,
		Method:        req.method,
		Threshold:     req.opts.Threshold,
		Anomalies:     []semanticAnomaly{},
		Series:        []semanticAnomalySeries{},
	}
	if report.Threshold == 0 {
		report.Threshold = anomaly.DefaultThreshold(req.method)
	}
	for _, d := range req.dimensions {
		report.Dimensions = append(report.Dimensions, dimensionRefString(d))
	}

	fetch := func(split bool, metrics []string) ([]fetchedSeries, error) {
		q := req.query(split)
		q.Metrics = metrics
		sql, columns, err := engine.GenerateSQLWithColumns(q)
		if err != nil {
			return nil, errors.Wrap(err, "failed to compile the semantic query")
		}
		if sql, err = catalog.Prefixer.rewrite(sql, resolved.Dialect); err != nil {
			return nil, err
		}
		rows, err := selector.Select(query.WithQueryType(ctx, query.QueryTypeQuery), &query.Query{Query: sql})
		if err != nil {
			return nil, errors.Wrapf(err, "failed to run the semantic query on '%s'", resolved.Name)
		}
		report.Queries = append(report.Queries, sql)
		dims := 0
		if split {
			dims = len(req.dimensions)
		}
		return groupAnomalyRows(rows, columns, dims, metrics)
	}

	total, err := fetch(false, req.metrics)
	if err != nil {
		return nil, err
	}
	step, err := anomalyStep(total, req.timeRef.Granularity)
	if err != nil {
		return nil, err
	}
	report.Step = step.String()
	req.opts.PeriodCandidates = anomaly.PeriodCandidates(step.Approx())
	req.window.now = time.Now()
	total, partial := dropPartialBuckets(total, step, req.window)
	if len(partial) > 0 {
		times := make([]string, len(partial))
		for i, t := range partial {
			times[i] = formatAnomalyTime(t)
		}
		report.Warnings = append(report.Warnings, fmt.Sprintf("left out %s, cut off by --start-date or --end-date, or not over yet: %s", pluralize(len(partial), "incomplete bucket", "incomplete buckets"), strings.Join(times, ", ")))
	}
	if len(total) == 0 {
		return nil, errors.New("the semantic query returned no complete time buckets")
	}
	end := anomalyGridEnd(total, step, req.window)
	report.LatestBucket = formatAnomalyTime(end)

	var segments []fetchedSeries
	drivers := &driverData{additive: map[string]bool{}}
	if len(req.dimensions) > 0 {
		metrics := append([]string(nil), req.metrics...)
		for _, m := range req.metrics {
			if w, ok := weights[m]; ok {
				metrics = append(metrics, w)
			}
		}
		segments, err = fetch(true, metrics)
		if err != nil && len(metrics) > len(req.metrics) {
			weights = nil
			segments, err = fetch(true, req.metrics)
		}
		if err != nil {
			return nil, err
		}
		segments, _ = dropPartialBuckets(segments, step, req.window)
		segments, drivers = splitAnomalyWeights(total, segments, weights)
		segments, report.SkippedSeries = largestSeries(segments, req.metrics[0], req.maxSeries)
		if report.SkippedSeries > 0 {
			report.Warnings = append(report.Warnings, fmt.Sprintf("checked the %d largest of %d dimension combinations; raise --max-series to check more", req.maxSeries, req.maxSeries+report.SkippedSeries))
		}
	}

	detectAll := func(series []fetchedSeries) ([]*detectedSeries, error) {
		out := make([]*detectedSeries, 0, len(series))
		for i := range series {
			d, err := detectSeries(&series[i], step, end, req)
			if err != nil {
				return nil, err
			}
			out = append(out, d)
		}
		return out, nil
	}
	totals, err := detectAll(total)
	if err != nil {
		return nil, err
	}
	splits, err := detectAll(segments)
	if err != nil {
		return nil, err
	}

	short := 0
	for _, d := range append(append([]*detectedSeries{}, totals...), splits...) {
		if d.scored == 0 {
			short++
		} else {
			report.ScoredSeries++
		}
		series := d.output(req.last)
		report.Series = append(report.Series, series)
		for _, a := range d.anomalies(req.last) {
			if d.dims == nil {
				a.Drivers = drivers.rank(&a, splits)
			}
			report.Anomalies = append(report.Anomalies, a)
		}
	}
	if short > 0 {
		report.Warnings = append(report.Warnings, pluralize(short, "series", "series")+" had too little history to score any point; read a longer time range")
	}
	sortAnomalies(report.Anomalies)
	return report, nil
}

func dimensionRefString(ref semantic.DimensionRef) string {
	if ref.Granularity == "" {
		return ref.Name
	}
	return ref.Name + ":" + ref.Granularity
}

// fetchedSeries is one metric for one dimension combination, as read from the
// warehouse, before it is placed on a regular time grid.
type fetchedSeries struct {
	metric string
	dims   map[string]string // nil for the total
	key    string
	times  []time.Time
	values []float64
	nulls  int
}

// groupAnomalyRows splits query rows, whose columns are the time dimension,
// dims split dimensions, and then the metrics, into one series per metric and
// dimension combination.
func groupAnomalyRows(rows [][]interface{}, columns []semantic.QueryColumn, dims int, metrics []string) ([]fetchedSeries, error) {
	if len(columns) != 1+dims+len(metrics) {
		return nil, errors.Errorf("the semantic query returns %d columns, expected %d", len(columns), 1+dims+len(metrics))
	}
	var out []fetchedSeries
	index := map[string]int{}
	for r, row := range rows {
		if len(row) != len(columns) {
			return nil, errors.Errorf("row %d has %d columns, expected %d", r+1, len(row), len(columns))
		}
		if row[0] == nil {
			continue // rows without a time cannot be placed in the series
		}
		t, err := anomalyTime(row[0])
		if err != nil {
			return nil, errors.Wrapf(err, "time dimension %s", columns[0].Field)
		}
		var labels map[string]string
		var key strings.Builder
		if dims > 0 {
			labels = make(map[string]string, dims)
			for d := 1; d <= dims; d++ {
				labels[columns[d].Field] = anomalyLabel(row[d])
				value := labels[columns[d].Field]
				if row[d] == nil {
					value = "\x01" // a NULL is not the string 'null'
				}
				key.WriteString(columns[d].Field + "=" + value + "\x00")
			}
		}
		for m, metric := range metrics {
			k := metric + "\x00" + key.String()
			i, ok := index[k]
			if !ok {
				i = len(out)
				index[k] = i
				out = append(out, fetchedSeries{metric: metric, dims: labels, key: key.String()})
			}
			v, isNull, err := anomalyValue(row[1+dims+m])
			if err != nil {
				return nil, errors.Wrapf(err, "metric %s", metric)
			}
			if isNull {
				out[i].nulls++
			}
			out[i].times = append(out[i].times, t)
			out[i].values = append(out[i].values, v)
		}
	}
	return out, nil
}

// largestSeries keeps the max dimension combinations with the largest total
// absolute value of metric, and every metric's series for each of them.
func largestSeries(series []fetchedSeries, metric string, maxCombos int) ([]fetchedSeries, int) {
	size := map[string]float64{}
	for _, s := range series {
		if s.metric != metric {
			continue
		}
		for _, v := range s.values {
			size[s.key] += math.Abs(v)
		}
	}
	keys := make([]string, 0, len(size))
	for k := range size {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if size[keys[i]] != size[keys[j]] {
			return size[keys[i]] > size[keys[j]]
		}
		return keys[i] < keys[j]
	})
	if len(keys) <= maxCombos {
		return series, 0
	}
	keep := map[string]bool{}
	for _, k := range keys[:maxCombos] {
		keep[k] = true
	}
	var out []fetchedSeries
	for _, s := range series {
		if keep[s.key] {
			out = append(out, s)
		}
	}
	return out, len(keys) - maxCombos
}

// anomalyStep returns the spacing of the time buckets. A known granularity,
// such as day or month, sets it when the buckets fall on its grid, so missing
// buckets count as zero even when most are missing. Otherwise it is inferred
// from the total series, which has a row for every bucket any segment has.
func anomalyStep(total []fetchedSeries, granularity string) (anomaly.Step, error) {
	if len(total) == 0 || len(total[0].times) == 0 {
		return anomaly.Step{}, errors.New("the semantic query returned no rows")
	}
	times := append([]time.Time(nil), total[0].times...)
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	if named, known := granularityStep(granularity); known {
		_, _, _, err := anomaly.Regularize(times, make([]float64, len(times)), named)
		if err == nil {
			return named, nil
		}
		if errors.Is(err, anomaly.ErrTooManyBuckets) {
			return anomaly.Step{}, err
		}
	}
	step, err := anomaly.InferStep(times)
	if err != nil {
		return anomaly.Step{}, errors.Wrap(err, "the time dimension needs evenly spaced buckets; pass a granularity such as --time order_date:day")
	}
	return step, nil
}

func granularityStep(granularity string) (anomaly.Step, bool) {
	const day = 24 * time.Hour
	switch strings.ToLower(granularity) {
	case "minute":
		return anomaly.Step{Duration: time.Minute}, true
	case "hour":
		return anomaly.Step{Duration: time.Hour}, true
	case "day":
		return anomaly.Step{Duration: day}, true
	case "week":
		return anomaly.Step{Duration: 7 * day}, true
	case "month":
		return anomaly.Step{Months: 1}, true
	case "quarter":
		return anomaly.Step{Months: 3}, true
	case "year":
		return anomaly.Step{Months: 12}, true
	}
	return anomaly.Step{}, false
}

func nextBucket(step anomaly.Step, t time.Time) time.Time {
	if step.Months > 0 {
		return t.AddDate(0, step.Months, 0)
	}
	return t.Add(step.Duration)
}

// bucketWindow is the time range whose rows the query reads: from
// --start-date up to the exclusive end of --end-date, either of which can be
// zero, and never past now.
type bucketWindow struct {
	start, endBefore, now time.Time
}

// complete reports whether the bucket starting at t lies fully inside the
// window. A bucket still in progress, such as today, or a week cut off by
// --start-date or --end-date holds only part of its rows and would look like
// a drop. The dates have no time zone, so they are compared with the bucket's
// own wall clock.
func (w bucketWindow) complete(step anomaly.Step, t time.Time) bool {
	if nextBucket(step, t).After(w.now) {
		return false
	}
	wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
	return !wall.Before(w.start) && (w.endBefore.IsZero() || !nextBucket(step, wall).After(w.endBefore))
}

// dropPartialBuckets removes the buckets that are not complete, and the
// series left without any, such as a segment whose first rows are today.
// It also returns the buckets it removed.
func dropPartialBuckets(series []fetchedSeries, step anomaly.Step, window bucketWindow) ([]fetchedSeries, []time.Time) {
	var dropped []time.Time
	kept := series[:0]
	for _, s := range series {
		times, values := s.times[:0], s.values[:0]
		for j, t := range s.times {
			if window.complete(step, t) {
				times, values = append(times, t), append(values, s.values[j])
			} else if !slices.ContainsFunc(dropped, t.Equal) {
				dropped = append(dropped, t)
			}
		}
		if len(times) > 0 {
			s.times, s.values = times, values
			kept = append(kept, s)
		}
	}
	slices.SortFunc(dropped, time.Time.Compare)
	return kept, dropped
}

// anomalyGridEnd returns the last bucket every series is checked up to: the
// latest bucket with a row, or with --end-date the last complete bucket
// before it. Without it, a day with no rows at all would never be checked,
// and a monitoring job would score the day before instead.
func anomalyGridEnd(total []fetchedSeries, step anomaly.Step, window bucketWindow) time.Time {
	var end time.Time
	for _, s := range total {
		for _, t := range s.times {
			if t.After(end) {
				end = t
			}
		}
	}
	if window.endBefore.IsZero() {
		return end
	}
	for range anomaly.MaxPoints {
		next := nextBucket(step, end)
		if !window.complete(step, next) {
			break
		}
		end = next
	}
	return end
}

type detectedSeries struct {
	metric string
	dims   map[string]string
	key    string
	times  []time.Time
	filled int
	scored int
	nonneg bool
	result *anomaly.Result
	byTime map[int64]int
}

func detectSeries(s *fetchedSeries, step anomaly.Step, end time.Time, req *anomalyRequest) (*detectedSeries, error) {
	times, values, filled, err := anomaly.Regularize(s.times, s.values, step)
	if err != nil {
		return nil, errors.Wrapf(err, "metric %s%s", s.metric, dimensionSuffix(s.dims))
	}
	// A segment without rows in the latest buckets fell to zero there.
	for t := nextBucket(step, times[len(times)-1]); !t.After(end); t = nextBucket(step, t) {
		if len(times) == anomaly.MaxPoints {
			return nil, errors.Errorf("metric %s%s spans more than %d buckets of %s; narrow it with a filter", s.metric, dimensionSuffix(s.dims), anomaly.MaxPoints, step)
		}
		times, values = append(times, t), append(values, 0)
		filled++
	}
	result, err := anomaly.Detect(req.method, values, req.opts)
	if err != nil {
		return nil, errors.Wrapf(err, "metric %s%s", s.metric, dimensionSuffix(s.dims))
	}
	// Score the reported buckets with the cycle of all the history before
	// them, so an anomaly in them cannot change how they are scored. Earlier
	// buckets keep their scores from their own past only, and so do reported
	// ones that the cycle has too little history to score.
	if from := len(values) - req.last; req.opts.Period == 0 && req.last > 0 && from > 0 {
		opts := req.opts
		opts.Period = anomaly.DetectPeriod(values[:from], opts.PeriodCandidates)
		recent, err := anomaly.Detect(req.method, values, opts)
		if err != nil {
			return nil, errors.Wrapf(err, "metric %s%s", s.metric, dimensionSuffix(s.dims))
		}
		for i := from; i < len(values); i++ {
			if !recent.Points[i].Warmup {
				result.Points[i] = recent.Points[i]
				result.Period = recent.Period
			}
		}
	}
	d := &detectedSeries{metric: s.metric, dims: s.dims, key: s.key, times: times, filled: filled, result: result, nonneg: true, byTime: make(map[int64]int, len(times))}
	for i, v := range values {
		d.nonneg = d.nonneg && v >= 0
		d.byTime[times[i].UnixNano()] = i
		if !result.Points[i].Warmup {
			d.scored++
		}
	}
	return d, nil
}

// point returns the detection result at index i, with the lower bound of a
// metric that is never negative clamped at zero.
func (d *detectedSeries) point(i int) anomaly.Point {
	p := d.result.Points[i]
	if d.nonneg && !p.Warmup {
		p.Lower = math.Max(0, p.Lower)
	}
	return p
}

func (d *detectedSeries) output(last int) semanticAnomalySeries {
	out := semanticAnomalySeries{Metric: d.metric, Dimensions: d.dims, Period: d.result.Period, Filled: d.filled, Points: make([]semanticAnomalyPoint, len(d.times))}
	for i, t := range d.times {
		p := d.point(i)
		out.Points[i] = semanticAnomalyPoint{
			Time: formatAnomalyTime(t), Value: p.Value, Expected: p.Expected,
			Lower: p.Lower, Upper: p.Upper, Score: p.Score, Anomaly: p.Anomaly, Warmup: p.Warmup,
		}
		if p.Anomaly && (last <= 0 || i >= len(d.times)-last) {
			out.Anomalies++
		}
	}
	return out
}

// anomalies returns the anomalous points, only among the last points when
// last is positive.
func (d *detectedSeries) anomalies(last int) []semanticAnomaly {
	from := 0
	if last > 0 {
		from = max(0, len(d.times)-last)
	}
	var out []semanticAnomaly
	for i := from; i < len(d.times); i++ {
		p := d.point(i)
		if !p.Anomaly {
			continue
		}
		a := semanticAnomaly{
			Metric: d.metric, Dimensions: d.dims, Time: formatAnomalyTime(d.times[i]),
			Value: p.Value, Expected: p.Expected, Lower: p.Lower, Upper: p.Upper, Score: p.Score,
			Direction: "spike", time: d.times[i],
		}
		if p.Score < 0 {
			a.Direction = "drop"
		}
		if p.Expected != 0 {
			change := (p.Value - p.Expected) / math.Abs(p.Expected)
			a.Change = &change
		}
		a.Summary = anomalySummary(&a)
		out = append(out, a)
	}
	return out
}

func anomalySummary(a *semanticAnomaly) string {
	subject := a.Metric + dimensionSuffix(a.Dimensions)
	relation := "above"
	if a.Score < 0 {
		relation = "below"
	}
	if a.Change == nil {
		return fmt.Sprintf("%s was %s on %s, %s the expected %s", subject, formatAnomalyNumber(a.Value), a.Time, relation, formatAnomalyNumber(a.Expected))
	}
	return fmt.Sprintf("%s was %s on %s, %s %s the expected %s", subject, formatAnomalyNumber(a.Value), a.Time,
		formatPercent(math.Abs(*a.Change)), relation, formatAnomalyNumber(a.Expected))
}

// driverData holds what ranking the drivers of the total needs beyond the
// detected segments.
type driverData struct {
	// additive marks the metrics whose segments add up to the total, such as
	// sums and counts.
	additive map[string]bool
	// weights holds, by metric, segment key, and bucket, the value of the
	// ratio's denominator, and weightTotals its sum over all segments.
	weights      map[string]map[string]map[int64]float64
	weightTotals map[string]map[int64]float64
}

// rank lists the dimension combinations that moved in the same direction as
// the total's anomaly a, by the part of its deviation each explains, each
// against its own expected value.
func (dd *driverData) rank(a *semanticAnomaly, splits []*detectedSeries) []semanticAnomalyDrive {
	totalDev := a.Value - a.Expected
	if totalDev == 0 {
		return nil
	}
	at := a.time.UnixNano()
	weights, weighted := dd.weights[a.Metric]
	weighted = weighted && !dd.additive[a.Metric] && dd.weightTotals[a.Metric][at] != 0
	var drivers []semanticAnomalyDrive
	for _, s := range splits {
		if s.metric != a.Metric {
			continue
		}
		i, ok := s.byTime[at]
		if !ok || s.result.Points[i].Warmup {
			continue
		}
		p := s.result.Points[i]
		dev := p.Value - p.Expected
		contribution := dev
		if weighted {
			contribution *= weights[s.key][at] / dd.weightTotals[a.Metric][at]
		}
		share := contribution / totalDev
		if share > 0 {
			drivers = append(drivers, semanticAnomalyDrive{Dimensions: s.dims, Value: p.Value, Expected: p.Expected, Deviation: dev, Share: share})
		}
	}
	sort.SliceStable(drivers, func(i, j int) bool { return drivers[i].Share > drivers[j].Share })
	return drivers[:min(len(drivers), maxAnomalyDrivers)]
}

const anomalyWeightPrefix = "__bruin_anomaly_weight_"

// withAnomalyWeights returns a copy of the model with a hidden metric for the
// denominator of each ratio metric, and the name of each weight metric.
func withAnomalyWeights(model *semantic.Model, metrics []string) (*semantic.Model, map[string]string) {
	clone := *model
	clone.Metrics = append([]semantic.Metric(nil), model.Metrics...)
	weights := map[string]string{}
	for _, name := range metrics {
		for _, m := range model.Metrics {
			if m.Name != name || m.Window != nil {
				continue
			}
			if expr := anomalyWeightExpression(m.Expression); expr != "" {
				weights[name] = anomalyWeightPrefix + name
				clone.Metrics = append(clone.Metrics, semantic.Metric{Name: weights[name], Expression: expr, Filter: m.Filter, Hidden: true})
			}
		}
	}
	return &clone, weights
}

// anomalyWeightExpression returns the denominator of a ratio expression,
// such as count(*) for sum(converted) / count(*), or the row count of an
// average. It returns "" for other expressions.
func anomalyWeightExpression(expr string) string {
	expr = strings.TrimSpace(expr)
	depth, slash, closes := 0, -1, -1
	var quote rune
	for i, ch := range expr {
		switch {
		case quote != 0:
			if ch == quote {
				quote = 0
			}
		case ch == '\'' || ch == '"' || ch == '`':
			quote = ch
		case ch == '(':
			depth++
		case ch == ')':
			depth--
			if depth == 0 && closes < 0 {
				closes = i
			}
		case ch == '/' && depth == 0:
			slash = i
		}
	}
	switch {
	case slash > 0:
		return strings.TrimSpace(expr[slash+1:])
	case strings.HasPrefix(strings.ToLower(expr), "avg(") && closes == len(expr)-1:
		return "count(" + expr[len("avg("):closes] + ")"
	}
	return ""
}

// splitAnomalyWeights separates the weight series from the segments, and
// records which metrics add up to the total over all segments.
func splitAnomalyWeights(total, segments []fetchedSeries, weights map[string]string) ([]fetchedSeries, *driverData) {
	metricOf := map[string]string{}
	for metric, w := range weights {
		metricOf[w] = metric
	}
	dd := &driverData{additive: map[string]bool{}, weights: map[string]map[string]map[int64]float64{}, weightTotals: map[string]map[int64]float64{}}
	sums := map[string]map[int64]float64{}
	var out []fetchedSeries
	for _, s := range segments {
		if metric, ok := metricOf[s.metric]; ok {
			if dd.weights[metric] == nil {
				dd.weights[metric] = map[string]map[int64]float64{}
				dd.weightTotals[metric] = map[int64]float64{}
			}
			byTime := map[int64]float64{}
			for i, t := range s.times {
				byTime[t.UnixNano()] = s.values[i]
				dd.weightTotals[metric][t.UnixNano()] += s.values[i]
			}
			dd.weights[metric][s.key] = byTime
			continue
		}
		if sums[s.metric] == nil {
			sums[s.metric] = map[int64]float64{}
		}
		for i, t := range s.times {
			sums[s.metric][t.UnixNano()] += s.values[i]
		}
		out = append(out, s)
	}
	for _, s := range total {
		matched := 0
		for i, t := range s.times {
			if math.Abs(sums[s.metric][t.UnixNano()]-s.values[i]) <= 1e-6*(1+math.Abs(s.values[i])) {
				matched++
			}
		}
		dd.additive[s.metric] = len(s.times) > 0 && matched*10 >= len(s.times)*9
	}
	return out, dd
}

// sortAnomalies puts the newest anomalies first, the strongest first within
// a time bucket, and the total before its segments.
func sortAnomalies(anomalies []semanticAnomaly) {
	sort.SliceStable(anomalies, func(i, j int) bool {
		a, b := anomalies[i], anomalies[j]
		if !a.time.Equal(b.time) {
			return a.time.After(b.time)
		}
		if (a.Dimensions == nil) != (b.Dimensions == nil) {
			return a.Dimensions == nil
		}
		return math.Abs(a.Score) > math.Abs(b.Score)
	})
}

func dimensionSuffix(dims map[string]string) string {
	if len(dims) == 0 {
		return ""
	}
	return " for " + formatDimensions(dims)
}

func formatDimensions(dims map[string]string) string {
	keys := make([]string, 0, len(dims))
	for k := range dims {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + dims[k]
	}
	return strings.Join(parts, ", ")
}

var anomalyTimeLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999 -0700 MST",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02",
	"2006-01",
}

func anomalyTime(v interface{}) (time.Time, error) {
	switch val := v.(type) {
	case time.Time:
		return val, nil
	case civil.Date: // BigQuery DATE
		return val.In(time.UTC), nil
	case civil.DateTime: // BigQuery DATETIME
		return val.In(time.UTC), nil
	case []byte:
		return anomalyTime(string(val))
	case string:
		s := strings.TrimSpace(val)
		for _, layout := range anomalyTimeLayouts {
			if t, err := time.Parse(layout, s); err == nil {
				return t, nil
			}
		}
		return time.Time{}, errors.Errorf("value %q is not a date or timestamp", s)
	default:
		return time.Time{}, errors.Errorf("value %v of type %T is not a date or timestamp", v, v)
	}
}

// anomalyValue converts a metric value to a float. NULL, as for a metric
// with no rows to aggregate, counts as zero.
func anomalyValue(v interface{}) (float64, bool, error) {
	var s string
	switch val := v.(type) {
	case nil:
		return 0, true, nil
	case float64:
		return val, false, nil
	case float32:
		return float64(val), false, nil
	case int:
		return float64(val), false, nil
	case int32:
		return float64(val), false, nil
	case int64:
		return float64(val), false, nil
	case uint64:
		return float64(val), false, nil
	case bool:
		if val {
			return 1, false, nil
		}
		return 0, false, nil
	case *big.Int:
		f, _ := new(big.Float).SetInt(val).Float64()
		return f, false, nil
	case *big.Rat:
		f, _ := val.Float64()
		return f, false, nil
	case []byte:
		s = string(val)
	default:
		s = fmt.Sprint(val)
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false, errors.Errorf("value %q is not a finite number", s)
	}
	return f, false, nil
}

func anomalyLabel(v interface{}) string {
	switch val := v.(type) {
	case nil:
		return "null"
	case time.Time:
		return formatAnomalyTime(val)
	case []byte:
		return string(val)
	default:
		return fmt.Sprint(val)
	}
}

func formatAnomalyTime(t time.Time) string {
	if t.Hour() == 0 && t.Minute() == 0 && t.Second() == 0 && t.Nanosecond() == 0 {
		return t.Format("2006-01-02")
	}
	return t.Format(time.RFC3339)
}

// formatAnomalyNumber writes large numbers with thousands separators and
// small ones with four significant digits.
func formatAnomalyNumber(v float64) string {
	if math.Abs(v) < 1000 {
		return strconv.FormatFloat(v, 'g', 4, 64)
	}
	digits := strconv.FormatFloat(math.Abs(math.Round(v)), 'f', 0, 64)
	var b strings.Builder
	if v < 0 {
		b.WriteByte('-')
	}
	for i, ch := range digits {
		if i > 0 && (len(digits)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(ch)
	}
	return b.String()
}

// formatPercent writes a fraction as a percentage, with one decimal below 10%.
func formatPercent(v float64) string {
	if math.Abs(v) >= 0.1 {
		return strconv.FormatFloat(v*100, 'f', 0, 64) + "%"
	}
	return strconv.FormatFloat(v*100, 'f', 1, 64) + "%"
}

func printSemanticAnomalyReport(report *semanticAnomalyReport) {
	fmt.Println()
	by := report.TimeDimension
	if len(report.Dimensions) > 0 {
		by += " and " + strings.Join(report.Dimensions, ", ")
	}
	infoPrinter.Printf("Detecting anomalies in %s by %s (%s, threshold %g)...\n\n",
		strings.Join(report.Metrics, ", "), by, report.Method, report.Threshold)

	for _, a := range report.Anomalies {
		errorPrinter.Printf("✘ %s (score %.1f)\n", a.Summary, a.Score)
		for _, d := range a.Drivers {
			errorPrinter.Printf("    └── %s: %s vs expected %s (%s of the change)\n",
				formatDimensions(d.Dimensions), formatAnomalyNumber(d.Value), formatAnomalyNumber(d.Expected), formatPercent(d.Share))
		}
	}
	for _, w := range report.Warnings {
		warningPrinter.Printf("! %s\n", w)
	}
	if len(report.Anomalies) > 0 || len(report.Warnings) > 0 {
		fmt.Println()
	}

	points := 0
	for _, s := range report.Series {
		points += len(s.Points)
	}
	scanned := fmt.Sprintf("%s with %s up to %s", pluralize(len(report.Series), "series", "series"), pluralize(points, "point", "points"), report.LatestBucket)
	if report.ScoredSeries == 0 {
		warningPrinter.Printf("! Read %s, but none had enough history to score.\n", scanned)
		return
	}
	if len(report.Anomalies) == 0 {
		successPrinter.Printf("✓ Checked %s, no anomalies found.\n", scanned)
		return
	}
	infoPrinter.Printf("✘ Checked %s and found %s.\n", scanned, color.New(color.FgRed).Sprint(pluralize(len(report.Anomalies), "anomaly", "anomalies")))
}
