package pitchapi

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func intPtr(v int) *int { return &v }

func TestConfig_GetIngestrURI(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  Config
		want    string
		wantErr bool
	}{
		{
			name:   "api key only",
			config: Config{APIKey: "pk_live_abc"},
			want:   "pitchapi://?api_key=pk_live_abc",
		},
		{
			name:   "all fields",
			config: Config{APIKey: "pk_live_abc", Days: intPtr(7), League: "l_B8x2K9", Season: "2025/2026", BaseURL: "https://proxy/v1"},
			want:   "pitchapi://?api_key=pk_live_abc&base_url=https%3A%2F%2Fproxy%2Fv1&days=7&league=l_B8x2K9&season=2025%2F2026",
		},
		{
			name:   "calendar year season",
			config: Config{APIKey: "pk_live_abc", Season: "2026"},
			want:   "pitchapi://?api_key=pk_live_abc&season=2026",
		},
		{
			name:    "missing api key",
			config:  Config{League: "l_B8x2K9"},
			wantErr: true,
		},
		{
			name:    "days below range",
			config:  Config{APIKey: "pk_live_abc", Days: intPtr(0)},
			wantErr: true,
		},
		{
			name:    "days above range",
			config:  Config{APIKey: "pk_live_abc", Days: intPtr(3661)},
			wantErr: true,
		},
		{
			name:    "league without l_ prefix",
			config:  Config{APIKey: "pk_live_abc", League: "B8x2K9"},
			wantErr: true,
		},
		{
			name:    "invalid season",
			config:  Config{APIKey: "pk_live_abc", Season: "25/26"},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := tt.config.GetIngestrURI()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestClient_GetIngestrURI(t *testing.T) {
	t.Parallel()

	client, err := NewClient(Config{APIKey: "pk_live_abc"})
	require.NoError(t, err)

	uri, err := client.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "pitchapi://?api_key=pk_live_abc", uri)
}
