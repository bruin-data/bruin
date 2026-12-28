package main

import (
	"fmt"
	"math"
	"os"
	"slices"

	"github.com/bruin-data/bruin/pkg/anomaly"
)

// Short deterministic examples make misses inspectable without replaying a
// random stream. Report scores on stderr so stdout stays machine-readable.
func examples() {
	check := func(label string, v []float64, h, period int) {
		r, err := anomaly.Detect(anomaly.DefaultMethod, v, anomaly.Options{Period: period})
		if err != nil {
			panic(err)
		}
		var peak float64
		for _, p := range r.Points[h:] {
			if math.Abs(p.Score) > math.Abs(peak) {
				peak = p.Score
			}
		}
		fmt.Fprintf(os.Stderr, "%s: period %d, max signed excursion %.3f, first point warmup=%t\n", label, period, peak, r.Points[h].Warmup)
	}
	base := slices.Repeat([]float64{21.5, 19.5}, 21)
	v := slices.Clone(base[:16])
	v[15] += 6
	check("solo +6", v, 15, 1)
	v[14] += 10
	check("first +10", v[:15], 14, 1)
	check("second +6", v, 15, 1)
	v = slices.Clone(base[:21])
	for i := range 7 {
		v[14+i] += 6 * float64(i+1) / 7
	}
	check("+6 trend break", v, 14, 1)
	v = slices.Clone(base)
	for i := range 28 {
		v[14+i] += 12 * float64(i+1) / 28
	}
	check("+12 ramp", v, 14, 1)
	check("double noise", append(slices.Clone(base[:14]), slices.Repeat([]float64{22.5, 18.5}, 7)...), 14, 1)
	check("zero outage", append(slices.Repeat([]float64{4.5, 2.5}, 7), 0, 0, 0), 14, 1)
	check("first zero, counts", append(slices.Repeat([]float64{3, 1}, 7), 0), 14, 1)
	check("first zero, continuous", append(slices.Repeat([]float64{3.01, 1.01}, 7), 0), 14, 1)
	v = slices.Repeat([]float64{21.5, 19.5, 19.5, 21.5}, 6)
	v[21] += 8
	check("first seasonal +8", v[:22], 21, 7)
	v = slices.Clone(base[:22])
	for _, j := range []int{0, 7, 14} {
		v[j] += 6
	}
	check("missing peak", v, 21, anomaly.DetectPeriod(v[:21], []int{7}))
}
