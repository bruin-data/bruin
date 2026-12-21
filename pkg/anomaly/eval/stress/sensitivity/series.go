package main

import (
	"math"
	"math/rand/v2"
	"time"

	"github.com/bruin-data/bruin/pkg/anomaly"
)

const follow = 72

type experiment struct {
	kind          string
	step          time.Duration
	size, history int
}

func experiments() []experiment {
	var out []experiment
	for _, step := range []time.Duration{24 * time.Hour, time.Hour} {
		h, early, week := 84, 21, 84
		if step == time.Hour {
			h, early, week = 336, 55, 672
		}
		for _, size := range []int{1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 16, 24, 32, 48, 64} {
			for _, kind := range []string{"spike", "drop", "outage", "dip", "up", "down", "break", "drift", "variance", "phase", "peak", "holiday", "early", "pair1", "pair2", "pair4", "pair8"} {
				if size > 12 && kind != "break" && kind != "drift" {
					continue
				}
				e := experiment{kind, step, size, h}
				switch kind {
				case "early":
					e.history = early
				case "peak":
					e.history = week
				}
				out = append(out, e)
			}
		}
	}
	for _, h := range []int{7, 13, 14, 20, 21, 28, 42, 56, 84, 112, 168, 252, 365} {
		for _, size := range []int{4, 6, 8} {
			out = append(out, experiment{"history", 24 * time.Hour, size, h})
		}
	}
	return out
}

type series struct {
	clean, injected                  []float64
	period, width                    int
	count, seasonal, noisy, trending bool
}

// Fix the random stream relative to onset, so shortening history removes
// observations from the left without changing the event or its surroundings.
func generate(e experiment, seed uint64) series {
	cycle, day, prefix := 7, 1, 365
	if e.step == time.Hour {
		cycle, day, prefix = 24, 24, 672
	}
	r := rand.New(rand.NewPCG(seed, uint64(e.step))) //nolint:gosec // reproducible test data
	s := series{count: r.IntN(2) == 0, seasonal: r.IntN(2) == 0, noisy: r.IntN(2) == 0, trending: r.IntN(2) == 0}
	sigma := 5 + 35*r.Float64()
	level := 40 + 25*r.Float64()
	if s.noisy {
		level = 17 + 5*r.Float64()
	}
	slope := (2*r.Float64() - 1) * 2 / float64(prefix)
	if !s.trending {
		slope = 0
	}
	phase := 2 * math.Pi * r.Float64()
	amp := 1.5 + 2*r.Float64()
	if !s.seasonal {
		amp = 0
	}
	if e.kind == "phase" {
		s.seasonal = true
		amp = float64(e.size) / math.Sqrt2
	}
	rho := 0.45 * r.Float64()
	z := r.NormFloat64()
	observe := func(x float64) float64 {
		v := max(0, x*sigma)
		if s.count {
			v = math.Round(v)
		}
		return v
	}
	k := float64(e.size)
	s.width = 1
	for t := -prefix; t < follow; t++ {
		z = rho*z + math.Sqrt(1-rho*rho)*r.NormFloat64()
		if t < -e.history {
			continue
		}
		angle := phase + 2*math.Pi*float64(t)/float64(cycle)
		base := level + slope*float64(t) + amp*math.Sin(angle)
		var delta float64
		switch e.kind {
		case "spike", "early", "history":
			if t == 0 {
				delta = k
			}
		case "pair1", "pair2", "pair4", "pair8":
			gap := int(e.kind[4] - '0')
			if t == -gap {
				delta = 10
			}
			if t == 0 {
				delta = k
			}
		case "drop":
			if t == 0 {
				delta = -k
			}
		case "outage":
			// Zero is a fixed endpoint: vary the expected level/noise ratio
			// instead of calling a partial drop an outage.
			base = k * base / (level + amp*math.Sin(phase))
			s.width = 3
			if t >= 0 && t < s.width {
				delta = -(base + z)
			}
		case "dip":
			s.width = 3 * day
			if t >= 0 && t < s.width {
				delta = -k
			}
		case "up", "down":
			s.width = 14
			if t >= 0 {
				delta = k
				if e.kind == "down" {
					delta = -k
				}
			}
		case "break", "drift":
			s.width = 7
			if e.kind == "drift" {
				s.width = 28
			}
			if t >= 0 {
				delta = k * float64(min(t+1, s.width)) / float64(s.width)
			}
		case "variance":
			s.width = 14
			if t >= 0 {
				delta = k * z
			}
		case "phase":
			s.width = 2 * cycle
			if t >= 0 {
				delta = amp * (math.Cos(angle) - math.Sin(angle))
			}
		case "peak":
			s.width = day
			if (t+prefix*7*day)%(7*day) < day {
				base += k
			}
			if t >= 0 && t < day {
				delta = -k
			}
		case "holiday":
			s.width = 2 * day
			if t >= 0 && t < day {
				delta = -k
			}
			if t >= day && t < 2*day {
				delta = k / 2
			}
		}
		s.clean = append(s.clean, observe(base+z))
		s.injected = append(s.injected, observe(base+z+delta))
	}
	// As for --last, keep period inference blind to the reported window.
	// Freeze it across paired runs to isolate masking by the first spike.
	s.period = anomaly.DetectPeriod(s.clean[:e.history], anomaly.PeriodCandidates(e.step))
	if e.kind == "early" {
		s.period = 1
		if s.seasonal {
			s.period = cycle
		} else {
			s.clean = s.clean[e.history-14:]
			s.injected = s.injected[e.history-14:]
		}
	}
	return s
}
