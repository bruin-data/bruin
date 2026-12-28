package main

import (
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/anomaly"
)

func TestPairedSeries(t *testing.T) {
	t.Parallel()
	for _, e := range experiments() {
		s := generate(e, 1)
		h := len(s.clean) - follow
		if !strings.HasPrefix(e.kind, "pair") && !slices.Equal(s.clean[:h], s.injected[:h]) {
			t.Fatalf("%v changed pre-event history", e)
		}
		switch e.kind {
		case "history":
			long := generate(experiment{"history", e.step, e.size, 365}, 1)
			if !slices.Equal(s.injected, long.injected[365-h:]) {
				t.Fatal("history sweep must reuse the same incident")
			}
		case "outage":
			if !slices.Equal(s.injected[h:h+3], []float64{0, 0, 0}) || !slices.Equal(s.clean[h+3:], s.injected[h+3:]) {
				t.Fatal("outage must be exactly three zeros")
			}
		case "pair2":
			isolated := generate(experiment{"spike", e.step, e.size, h}, 1)
			if !slices.Equal(s.injected[h-1:], isolated.injected[h-1:]) || s.injected[h-2] <= s.clean[h-2] {
				t.Fatal("second spike must match the isolated spike")
			}
		case "early":
			scores, err := anomaly.Scores(anomaly.DefaultMethod, s.injected, s.period)
			if err != nil || !math.IsNaN(scores[h-1]) || math.IsNaN(scores[h]) {
				t.Fatalf("%v: event must follow warmup", e)
			}
		}
	}
}

func TestEventWindow(t *testing.T) {
	t.Parallel()
	e := experiment{"up", 24 * time.Hour, 6, 84}
	s := generate(e, 1)
	s.injected = slices.Clone(s.clean)
	s.injected[84+13] += 1e5
	s.injected[84+30] += 1e5
	var a tally
	s.width = 13
	if a.observe(e, s, anomaly.DefaultMethod) != 0 {
		t.Fatal("alert just outside the window counted as a hit")
	}
	s.width++
	if a.observe(e, s, anomaly.DefaultMethod) != 1 || !slices.Equal(a.delays, []int{13}) || !slices.Equal(a.last, []int{30}) {
		t.Fatalf("expected onset+13 detection and onset+30 last alert: %+v", a)
	}
}
