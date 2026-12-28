package anomaly

import "math"

// calibrate estimates a common scale from past errors in the forecaster's
// units. NaN forecasts mark warmup and do not enter the error history.
// A positive period enables the AR model's phase and activity checks.
func calibrate(values, expected, initialScale []float64, period int) []float64 {
	const activityWindow = 512
	scale := nanSlice(len(values))
	var peaks blockPeaks
	var variance, unit, activeSum float64
	var votes, activations int
	noise := phaseNoise{means: make([]float64, min(period, len(values)))}
	var count, streak, zeros int
	counts := true
	for i, v := range values {
		if i > 0 {
			if prev := values[i-1]; prev == 0 {
				zeros++
			} else if period > 0 {
				activeSum += math.Abs(prev)
				// Majority vote among activations only. A few larger bursts
				// cannot change the unit of a sparse on/off signal.
				activations++
				if votes == 0 {
					unit = prev
				}
				if prev == unit {
					votes++
				} else {
					votes--
				}
			}
		}
		if i > activityWindow {
			if expired := values[i-activityWindow-1]; expired == 0 {
				zeros--
			} else if period > 0 {
				activeSum -= math.Abs(expired)
			}
		}
		if i < 14 && (v < 0 || v != math.Trunc(v)) {
			counts = false
		}
		e := expected[i]
		if math.IsNaN(e) {
			continue
		}
		// Reuse the forecaster's warmup instead of losing another week
		// and learning the scale from potentially anomalous observations.
		if count == 0 && initialScale != nil {
			variance = initialScale[i] * initialScale[i]
			count = minResiduals
		}
		sd := max(math.Sqrt(variance), 1e-14*math.Abs(e), 1e-12)
		if counts && e < 6 {
			// A few quiet buckets cannot establish sub-count precision.
			sd = max(sd, math.Sqrt(max(e, 1))+0.5)
		}
		d := math.Abs(v - e)
		if count >= minResiduals {
			// Below 25% activity even a routine nonzero observation can
			// dwarf the RMS of a window dominated by zeros.
			n := min(i, activityWindow)
			active := float64(n-zeros) / float64(n)
			floor := peaks.floor(i)
			// Independent noise with isolated impulses should not learn
			// those impulses as normal, even after years of history.
			if period > 0 && active > 0.75 && (peaks.sorted.median() == 0 || noise.independent()) {
				floor = min(floor, 1.1*sd)
			}
			scale[i] = max(sd, floor) * max(1, min(4, 0.5/math.Sqrt(active)))
			if period > 0 && active < 0.25 && n > zeros {
				if votes*5 > 4*activations {
					scale[i] = math.Abs(unit)
				} else {
					scale[i] = max(scale[i], activeSum/float64(n-zeros))
				}
			}
			if period > 0 {
				noise.add(i, count, v)
			}
		}
		peaks.add(i, d)
		if count >= minResiduals {
			// Clip isolated excursions, but relearn the scale when the
			// series leaves a quiet regime for several points in a row.
			if d > 3*sd {
				streak++
			} else {
				streak = 0
			}
			if streak < 4 {
				d = min(d, 2.5*sd)
			}
			if period > 0 && streak == 1 && math.Abs(v-e) > 5*sd {
				d = sd
			}
		}
		count++
		variance += (d*d - variance) / float64(min(count, 64))
	}
	return scale
}

// Measure the background around a slow seasonal mean, independently of
// the short-term forecast. An AR model can whiten even bursty signals.
type phaseNoise struct {
	means                                   []float64
	previous, correlation, absolute, energy float64
}

func (s *phaseNoise) add(i, count int, v float64) {
	period := len(s.means)
	j := i % period
	if count < minResiduals+period {
		s.means[j] = v
	}
	z := v - s.means[j]
	s.means[j] += z / float64(min(64, 1+(count-minResiduals)/period))
	weight := 1 / float64(min(count, 512))
	s.correlation += weight * (s.previous*z - s.correlation)
	s.energy += weight * (z*z - s.energy)
	s.absolute += weight * (math.Abs(z) - s.absolute)
	s.previous = z
}

func (s *phaseNoise) independent() bool {
	// Gaussian noise has E|z|/RMS near 0.8. A much smaller ratio
	// indicates heavy tails even if lag-one correlation is small.
	return math.Abs(s.correlation) < 0.15*s.energy && s.absolute > 0.74*math.Sqrt(s.energy)
}

// Group adjacent errors so a single burst rarely spans enough blocks to
// set the floor. Each maximum expires after 128 more completed blocks.
type blockPeaks struct {
	current float64
	ring    [128]float64
	next    int
	sorted  sortedWindow
}

func (b *blockPeaks) add(i int, magnitude float64) {
	b.current = max(b.current, magnitude)
	if (i+1)%32 != 0 {
		return
	}
	if len(b.sorted.values) == len(b.ring) {
		b.sorted.remove(b.ring[b.next])
	}
	b.sorted.add(b.current)
	b.ring[b.next] = b.current
	b.next = (b.next + 1) % len(b.ring)
	b.current = 0
}

func (b *blockPeaks) floor(i int) float64 {
	const rank = 5
	n := len(b.sorted.values)
	if n < rank {
		return 0
	}
	// Phase in the tail estimate so it barely affects short daily series.
	ramp := min(1.0, float64(i)/512)
	return 0.5 * ramp * ramp * b.sorted.values[n-rank]
}
