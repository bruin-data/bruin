package eval

import (
	"math"
	"strconv"
)

// NABWindowedGaussianScore runs a port of NAB's own windowedGaussian detector
// on the NAB corpus and scores it at the threshold NAB uses for it. The NAB
// scoreboard lists it at 39.6, so matching that number shows the loader and
// scorer here reproduce NAB.
func NABWindowedGaussianScore(nab []Series) float64 {
	prepared := make([]nabPrepared, len(nab))
	for i := range nab {
		prepared[i] = prepareNAB(&nab[i], windowedGaussian(nab[i].Values))
	}
	return nabScore(prepared, 1.0)
}

// windowedGaussian ports nab/detectors/gaussian/windowedGaussian_detector.py:
// the two-sided normal tail probability of each value under the mean and
// standard deviation of a 6400-point window that slides 100 points at a time.
func windowedGaussian(values []float64) []float64 {
	const windowSize, stepSize = 6400, 100
	var window, buffer []float64
	mu, sd := 0.0, 1.0
	update := func() {
		mu = 0
		for _, v := range window {
			mu += v
		}
		mu /= float64(len(window))
		sq := 0.0
		for _, v := range window {
			sq += (v - mu) * (v - mu)
		}
		sd = math.Sqrt(sq / float64(len(window)))
		if sd == 0 {
			sd = 1e-6
		}
	}
	out := make([]float64, len(values))
	for i, v := range values {
		if len(window) > 0 {
			z := math.Abs(v-mu) / sd
			score := 1 - 0.5*math.Erfc(z/math.Sqrt2)
			// NAB scores the detector from results files that print 12
			// significant digits, which rounds scores above 1-5e-13 to 1.
			out[i], _ = strconv.ParseFloat(strconv.FormatFloat(score, 'g', 12, 64), 64)
		}
		if len(window) < windowSize {
			window = append(window, v)
			update()
		} else {
			buffer = append(buffer, v)
			if len(buffer) == stepSize {
				window = append(window[stepSize:], buffer...)
				buffer = buffer[:0]
				update()
			}
		}
	}
	return out
}
