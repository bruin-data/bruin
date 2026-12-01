package avalara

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
			name:   "required fields only",
			config: Config{AccountID: "1100012345", LicenseKey: "key"},
			want:   "avalara://?account_id=1100012345&license_key=key",
		},
		{
			name:   "all fields",
			config: Config{AccountID: "1100012345", LicenseKey: "key", Environment: "sandbox", HistoryStart: "2020-01-01", BaseURL: "https://proxy/api/v2"},
			want:   "avalara://?account_id=1100012345&base_url=https%3A%2F%2Fproxy%2Fapi%2Fv2&environment=sandbox&history_start=2020-01-01&license_key=key",
		},
		{
			name:    "missing account id",
			config:  Config{LicenseKey: "key"},
			wantErr: true,
		},
		{
			name:    "missing license key",
			config:  Config{AccountID: "1100012345"},
			wantErr: true,
		},
		{
			name:    "invalid environment",
			config:  Config{AccountID: "1100012345", LicenseKey: "key", Environment: "staging"},
			wantErr: true,
		},
		{
			name:    "invalid history start",
			config:  Config{AccountID: "1100012345", LicenseKey: "key", HistoryStart: "2020/01/01"},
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

	client, err := NewClient(Config{AccountID: "1100012345", LicenseKey: "key"})
	require.NoError(t, err)

	uri, err := client.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "avalara://?account_id=1100012345&license_key=key", uri)
}
