package anomaly

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

// MaxPoints caps the length of a regularized series, so a time column with a
// far-off outlier date cannot expand into millions of empty buckets.
const MaxPoints = 100_000

// ErrTooManyBuckets reports a time range of more than MaxPoints buckets.
var ErrTooManyBuckets = errors.New("too many time buckets")

// Step is the spacing of a regular time series: a calendar step of months
// for monthly, quarterly, and yearly data, or a fixed duration otherwise.
type Step struct {
	Months   int
	Duration time.Duration
}

func (s Step) String() string {
	switch {
	case s.Months == 12:
		return "1 year"
	case s.Months == 1:
		return "1 month"
	case s.Months > 0:
		return fmt.Sprintf("%d months", s.Months)
	case s.Duration == 24*time.Hour:
		return "1 day"
	case s.Duration > 0 && s.Duration%(24*time.Hour) == 0:
		return fmt.Sprintf("%d days", s.Duration/(24*time.Hour))
	default:
		return s.Duration.String()
	}
}

// Approx returns the step as a duration, using 30-day months.
func (s Step) Approx() time.Duration {
	if s.Months > 0 {
		return time.Duration(s.Months) * 30 * 24 * time.Hour
	}
	return s.Duration
}

func (s Step) add(t time.Time, n int) time.Time {
	if s.Months > 0 {
		return t.AddDate(0, n*s.Months, 0)
	}
	return t.Add(time.Duration(n) * s.Duration)
}

// index returns the number of steps from origin to t, and whether t falls on
// a step boundary. Fixed steps tolerate a tenth of a step of drift, such as
// the 23- and 25-hour days around daylight saving changes.
func (s Step) index(origin, t time.Time) (int, bool) {
	if s.Months > 0 {
		months := (t.Year()-origin.Year())*12 + int(t.Month()) - int(origin.Month())
		return months / s.Months, months%s.Months == 0
	}
	// Unix seconds, because time.Duration saturates at about 292 years.
	elapsed := float64(t.Unix()-origin.Unix()) + float64(t.Nanosecond()-origin.Nanosecond())/1e9
	ratio := elapsed / s.Duration.Seconds()
	n := math.Round(ratio)
	return int(n), math.Abs(ratio-n) <= 0.1
}

// InferStep returns the spacing of sorted, distinct timestamps: the most
// common gap between them, or the smallest of the most common gaps, snapped
// to whole months when it is a month, quarter, or year long. The most common
// gap stays right when buckets are missing, where the median would not.
func InferStep(times []time.Time) (Step, error) {
	if len(times) < 2 {
		return Step{}, errors.New("need at least two time buckets to infer their spacing")
	}
	counts := map[time.Duration]int{}
	for i := 1; i < len(times); i++ {
		counts[times[i].Sub(times[i-1])]++
	}
	var gap time.Duration
	for g, n := range counts {
		if gap == 0 || n > counts[gap] || (n == counts[gap] && g < gap) {
			gap = g
		}
	}
	const day = 24 * time.Hour
	switch {
	case gap <= 0:
		return Step{}, errors.New("time buckets are not distinct")
	case gap >= 28*day && gap <= 31*day:
		return Step{Months: 1}, nil
	case gap >= 89*day && gap <= 92*day:
		return Step{Months: 3}, nil
	case gap >= 365*day && gap <= 366*day:
		return Step{Months: 12}, nil
	default:
		return Step{Duration: gap}, nil
	}
}

// Regularize places the observations on an evenly spaced grid from the
// earliest to the latest time, using the given step. Buckets without an
// observation get the value zero, which is what a count or sum over no rows
// is; filled reports how many buckets were added.
func Regularize(times []time.Time, values []float64, step Step) (grid []time.Time, out []float64, filled int, err error) {
	if len(times) != len(values) {
		return nil, nil, 0, errors.New("times and values have different lengths")
	}
	if len(times) == 0 {
		return nil, nil, 0, nil
	}
	order := make([]int, len(times))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool { return times[order[a]].Before(times[order[b]]) })
	origin := times[order[0]]
	last, _ := step.index(origin, times[order[len(order)-1]])
	if last+1 > MaxPoints {
		return nil, nil, 0, fmt.Errorf("%w: the time range spans %d buckets of %s, more than the limit of %d; narrow it with a filter", ErrTooManyBuckets, last+1, step, MaxPoints)
	}

	grid = make([]time.Time, last+1)
	out = make([]float64, last+1)
	seen := make([]bool, last+1)
	for i := range grid {
		grid[i] = step.add(origin, i)
	}
	for _, i := range order {
		n, ok := step.index(origin, times[i])
		if !ok {
			return nil, nil, 0, fmt.Errorf("time bucket %s is not a whole number of %s steps after %s", times[i].Format(time.RFC3339), step, origin.Format(time.RFC3339))
		}
		if seen[n] {
			return nil, nil, 0, fmt.Errorf("time bucket %s appears more than once", times[i].Format(time.RFC3339))
		}
		seen[n] = true
		grid[n] = times[i]
		out[n] = values[i]
	}
	for _, s := range seen {
		if !s {
			filled++
		}
	}
	return grid, out, filled, nil
}
