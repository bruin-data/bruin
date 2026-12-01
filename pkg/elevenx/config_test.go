package elevenx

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
			name:   "api key only",
			config: Config{APIKey: "key"},
			want:   "11x://?api_key=key",
		},
		{
			name:   "all fields",
			config: Config{APIKey: "key", OrgID: "org-1", BaseURL: "https://proxy/api/v1"},
			want:   "11x://?api_key=key&base_url=https%3A%2F%2Fproxy%2Fapi%2Fv1&org_id=org-1",
		},
		{
			name:    "missing api key",
			config:  Config{OrgID: "org-1"},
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

	client, err := NewClient(Config{APIKey: "key", OrgID: "org-1"})
	require.NoError(t, err)

	uri, err := client.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "11x://?api_key=key&org_id=org-1", uri)
}
