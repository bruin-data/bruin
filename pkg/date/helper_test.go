package date

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStartOfYesterdayUTC(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		now  time.Time
	}{
		{
			name: "local date is ahead of UTC",
			now:  time.Date(2026, time.October, 6, 5, 20, 0, 0, time.FixedZone("UTC+14", 14*60*60)),
		},
		{
			name: "local date is behind UTC",
			now:  time.Date(2026, time.October, 4, 16, 20, 0, 0, time.FixedZone("UTC-10", -10*60*60)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, time.Date(2026, time.October, 4, 0, 0, 0, 0, time.UTC), StartOfYesterdayUTC(tt.now))
		})
	}
}

func Test_parseTime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input    string
		expected time.Time
		wantErr  bool
	}{
		{
			input:    "2023-03-16 10:30:00",
			expected: time.Date(2023, 0o3, 16, 10, 30, 0, 0, time.UTC),
		},
		{
			input:    "2023-03-16",
			expected: time.Date(2023, 0o3, 16, 0, 0, 0, 0, time.UTC),
		},
		{
			input:    "2023/03/16",
			expected: time.Time{},
			wantErr:  true,
		},
		{
			input:    "2023-03-16 10:30:00 PM",
			expected: time.Time{},
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			t.Parallel()

			actual, err := ParseTime(tt.input)

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.expected, actual)
		})
	}
}

func TestFormatTimeWithPythonFormat(t *testing.T) {
	t.Parallel()
	reference := time.Date(2006, 1, 2, 15, 4, 5, 0, time.UTC)
	tests := []struct {
		input    string
		expected string
	}{
		{
			input:    "%Y-%m-%d %H:%M:%S",
			expected: "2006-01-02 15:04:05",
		},
		{
			input:    "%d/%m/%Y",
			expected: "02/01/2006",
		},
		{
			input:    "%a, %d %b %Y %H:%M:%S %z",
			expected: "Mon, 02 Jan 2006 15:04:05 +0000",
		},
		{
			input:    "%I:%M %p",
			expected: "03:04 PM",
		},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			t.Parallel()
			actual := FormatTimeWithPythonFormat(reference, tt.input)
			assert.Equal(t, tt.expected, actual)
		})
	}
}

func TestFormatTimeWithPythonFormatZone(t *testing.T) {
	t.Parallel()
	loc := time.FixedZone("CST", 8*60*60)
	reference := time.Date(2026, 12, 30, 17, 0, 0, 0, loc)
	assert.Equal(t, "2026-12-30 17:00 +0800 CST", FormatTimeWithPythonFormat(reference, "%Y-%m-%d %H:%M %z %Z"))
	assert.Equal(t, "+0000 UTC", FormatTimeWithPythonFormat(reference.UTC(), "%z %Z"))
}
