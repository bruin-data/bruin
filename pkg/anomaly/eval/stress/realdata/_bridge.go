// This file is added to eval only by run.sh via -overlay.
package eval

import (
	"math/rand/v2"

	"github.com/bruin-data/bruin/pkg/anomaly"
)

var (
	SamplePages   = samplePages
	InjectTraffic = injectTraffic
)

func InjectReal(r *rand.Rand, s *Series, base, sigma []float64, period, count int) {
	f := family{
		n: len(base), scoreFrom: s.ScoreFrom, step: s.Step, period: period, nonneg: true,
		kinds: []string{kindSpike, kindDrop, kindDip, kindOutage, kindLevelShift}, count: count,
	}
	s.Windows = f.injectWindows(r, s.Values, base, sigma)
}

func ScoreReal(m anomaly.Method, s Series) ([]float64, error) {
	batch, err := scoreSet(m, []Series{s})
	return batch.scores[0], err
}
