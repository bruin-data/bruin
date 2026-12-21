package eval

import (
	"archive/zip"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBusinessWeightsSourcesNotFilesOrEvents(t *testing.T) {
	t.Parallel()
	b := business(map[string]Counts{
		"daily_revenue": {TP: 2}, "clean_heavy_tail": {FP: 4},
		"wikipedia": {TP: 100}, "NAB": {FN: 1}, "NEK": {TP: 2},
		"IOPS": {TP: 1, FP: 2}, "WSD": {FN: 60}, "YAHOO": {TP: 3},
		"Stock": {TP: 3000}, "TAO": {FN: 1000},
	})
	assert.Equal(t, Counts{TP: 108, FP: 6, FN: 61}, b.Pooled)
	assert.InDelta(t, 0.5, b.Sources["synthetic"].F1(), 1e-12)
	assert.InDelta(t, (0.5+1+0+1+0.5+0+1)/7, b.MacroF1, 1e-12)
}

func TestBenchmarkPeriodIgnoresFutureSeasonality(t *testing.T) {
	t.Parallel()
	s := Series{Step: day, ScoreFrom: 42, Values: make([]float64, 420)}
	for i := s.ScoreFrom; i < len(s.Values); i++ {
		s.Values[i] = weekdayShape[i%7]
	}
	require.Equal(t, 7, anomaly.DetectPeriod(s.Values, []int{7}))
	want, err := anomaly.Scores(anomaly.MethodHoltWinters, s.Values, 1)
	require.NoError(t, err)
	got, err := scoreSet(anomaly.MethodHoltWinters, []Series{s})
	require.NoError(t, err)
	assert.Equal(t, want[s.ScoreFrom:], got.scores[0][s.ScoreFrom:])
}

func TestTSBPeriodRequiresThreeCyclesInPrefix(t *testing.T) {
	t.Parallel()
	s := Series{Set: "Tuning", Family: "YAHOO", Values: make([]float64, 240)}
	for i := range s.Values {
		s.Values[i] = 10 + math.Sin(2*math.Pi*float64(i)/24)
	}
	for prefix, period := range map[int]int{71: 1, 72: 24} {
		s.ScoreFrom = prefix
		want, err := anomaly.Scores(anomaly.MethodHoltWinters, s.Values, period)
		require.NoError(t, err)
		got, err := scoreSet(anomaly.MethodHoltWinters, []Series{s})
		require.NoError(t, err)
		assert.Equal(t, want[prefix:], got.scores[0][prefix:], "prefix %d", prefix)
	}
}

func TestTSBTrainingPrefixOnlyMasksEventScoring(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const name = "001_NAB_id_1_Facility_tr_4_1st_0.csv"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "TSB-AD-U-Eva.csv"), []byte("file_name\r\n"+name), 0o600))
	f, err := os.Create(filepath.Join(dir, tsbArchive))
	require.NoError(t, err)
	z := zip.NewWriter(f)
	w, err := z.Create("TSB-AD-U/" + name)
	require.NoError(t, err)
	_, err = fmt.Fprint(w, "Data,Label\n1,1\n2,1\n3,0\n4,1\n5,1\n6,0\n7,1\n")
	require.NoError(t, err)
	require.NoError(t, z.Close())
	require.NoError(t, f.Close())
	set, err := LoadTSB(dir, "Eva")
	require.NoError(t, err)
	require.Len(t, set, 1)
	s := &set[0]
	assert.Equal(t, "NAB", s.Family)
	assert.Equal(t, 4, s.ScoreFrom)
	assert.Equal(t, []Window{{0, 1, "labeled"}, {3, 4, "labeled"}, {6, 6, "labeled"}}, s.Windows)
	assert.Equal(t, Counts{TP: 1, FN: 1, Points: 3}, Score(s, flags(7, 0, 4), 3))
}

func TestEONBothTails(t *testing.T) {
	t.Parallel()
	series := make([]Series, 2)
	data := "time,A,Anomaly_A,B,Anomaly_B\nt1,2,-1,7,0\nt2,3,0,8,1\n"
	require.NoError(t, readLabeled(strings.NewReader(data), series, 1))
	assert.Equal(t, []Window{{0, 0, "labeled"}}, series[0].Windows)
	assert.Equal(t, []Window{{1, 1, "labeled"}}, series[1].Windows)
}

func TestWikipediaSamplingAndInjection(t *testing.T) {
	t.Parallel()
	var tsf strings.Builder
	tsf.WriteString("@data\n")
	for i := range 500 {
		daily := "100,"
		if i%2 == 0 {
			daily = "0,"
		}
		fmt.Fprintf(&tsf, "T%d:2015-07-01 00-00-00:%s100\n", i, strings.Repeat(daily, 802))
	}
	sample := func(seed uint64) Series {
		pages, err := samplePages(strings.NewReader(tsf.String()), 2)
		require.NoError(t, err)
		require.NotEqual(t, pages[0].Name, pages[1].Name)
		injectTraffic(&pages[0], "tune", seed, 0)
		return pages[0]
	}
	s := sample(1)
	assert.Equal(t, s, sample(1))
	assert.NotEqual(t, s.Windows, sample(201).Windows)
	require.Len(t, s.Windows, 6)
	assert.InDelta(t, 100.0, s.Values[0], 1e-9)
	for _, w := range s.Windows {
		assert.GreaterOrEqual(t, w.Start, s.ScoreFrom)
		assert.Less(t, w.End, len(s.Values))
	}
}

func TestVUSPRMatchesTSBAD(t *testing.T) {
	t.Parallel()
	// TSB_AD.evaluation.basic_metrics.generate_curve, version='opt',
	// thre=250, labels 100110000001. Includes ties, clipped extensions,
	// adjacent but distinct ranges, and ranges that overlap at larger widths.
	scores := []float64{math.NaN(), 2, -2, 1, 4, 0, 5, 3, 3, -8, 1, 0}
	events := []Window{{0, 0, ""}, {3, 4, ""}, {11, 11, ""}}
	for width, want := range map[int]float64{
		0: 0.32407407407407407, 2: 0.3623612341477512, 3: 0.3878243143047068,
		4: 0.4514205654826819, 7: 0.5889385841617506, 10: 0.6862048654017795,
	} {
		assert.InDelta(t, want, VUSPR(events, scores, width), 1e-12, "width %d", width)
	}
}

func TestPublishedSlidingWindowCutoffs(t *testing.T) {
	t.Parallel()
	for period, want := range map[int]int{5: 125, 6: 6, 303: 303, 304: 125} {
		values := make([]float64, 2000)
		for i := 0; i < len(values); i += period {
			values[i] = 1
		}
		assert.Equal(t, want, SlidingWindow(values), "period %d", period)
	}
}
