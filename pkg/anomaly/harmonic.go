package anomaly

import "math"

// Daily and weekly sinusoids are orthogonal over a week but not over a
// partial week. Orthogonalize once per history length. Carry the same
// linear combinations into the forecast day, without fitting on it.
type hourlyBasis [4][168 + 24]float64

var hourlyBases = func() [8]hourlyBasis {
	var bases [8]hourlyBasis
	for days := 2; days <= 7; days++ {
		n := days * 24
		basis := &bases[days]
		for j := range n + 24 {
			basis[0][j], basis[1][j] = math.Sincos(2 * math.Pi * float64(j) / 24)
			basis[2][j], basis[3][j] = math.Sincos(2 * math.Pi * float64(j) / 168)
		}
		for k := range basis {
			w := basis[k][:n+24]
			center := mean(w[:n])
			for j := range w {
				w[j] -= center
			}
			for a := range k {
				var dot float64
				for j := range n {
					dot += w[j] * basis[a][j]
				}
				for j := range w {
					w[j] -= dot * basis[a][j]
				}
			}
			var ss float64
			for _, v := range w[:n] {
				ss += v * v
			}
			length := math.Sqrt(ss)
			for j := range w {
				w[j] /= length
			}
		}
	}
	return bases
}()

// Estimate four coefficients rather than 168 separate hourly means. Keep
// the adaptive forecast unless the cycles explain most of the variation.
func fitHourly(past []float64) (level, sd float64, weights [4]float64, ok bool) {
	basis := &hourlyBases[len(past)/24]
	level = mean(past)
	var total, explained float64
	for j, v := range past {
		d := v - level
		total += d * d
		for k := range weights {
			weights[k] += d * basis[k][j]
		}
	}
	for _, b := range weights {
		explained += b * b
	}
	sd = math.Sqrt(max(0, total-explained) / float64(len(past)-5))
	return level, sd, weights, explained > 0.8*total
}

func (f *forecast) hourlyCycle() {
	for start := 72; start < len(f.model); start += 24 {
		past := f.model[max(0, start-168):start]
		mu, sd, weights, ok := fitHourly(past)
		if !ok {
			continue
		}
		basis := &hourlyBases[len(past)/24]
		for i := start; i < min(start+24, len(f.model)); i++ {
			if !f.ready(i) {
				continue
			}
			x := mu
			for k, b := range weights {
				x += b * basis[k][len(past)+i-start]
			}
			f.expected[i] = x
			f.down[i] = max(sd*1.1, 1e-14*math.Abs(x), 1e-12)
		}
	}
}
