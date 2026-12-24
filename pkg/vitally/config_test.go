package vitally

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig_GetIngestrURI(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  Config
		want    string
		wantErr bool
	}{
		{
			name:   "us workspace by default",
			config: Config{APIKey: "sk_live_123", Subdomain: "acme"},
			want:   "vitally://?api_key=sk_live_123&subdomain=acme",
		},
		{
			name:   "explicit us region",
			config: Config{APIKey: "sk_live_123", Subdomain: "acme", Region: "US"},
			want:   "vitally://?api_key=sk_live_123&region=us&subdomain=acme",
		},
		{
			name:   "eu workspace without subdomain",
			config: Config{APIKey: "sk_live_123", Region: "eu"},
			want:   "vitally://?api_key=sk_live_123&region=eu",
		},
		{
			name:    "missing api key",
			config:  Config{Subdomain: "acme"},
			wantErr: true,
		},
		{
			name:    "us region without subdomain",
			config:  Config{APIKey: "sk_live_123"},
			wantErr: true,
		},
		{
			name:    "unsupported region",
			config:  Config{APIKey: "sk_live_123", Subdomain: "acme", Region: "apac"},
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

	client, err := NewClient(Config{APIKey: "sk_live_123", Region: "eu"})
	require.NoError(t, err)

	uri, err := client.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "vitally://?api_key=sk_live_123&region=eu", uri)
}
