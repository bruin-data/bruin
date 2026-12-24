package outreach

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
			name:   "s2s credentials",
			config: Config{S2SAppID: "guid", InstallID: "inst", PrivateKey: "a+b/c="},
			want:   "outreach://?install_id=inst&private_key=a%2Bb%2Fc%3D&s2s_app_id=guid",
		},
		{
			name:   "s2s credentials with urls",
			config: Config{S2SAppID: "guid", InstallID: "inst", PrivateKey: "key", BaseURL: "https://proxy/api/v2", TokenURL: "https://proxy/token"},
			want:   "outreach://?base_url=https%3A%2F%2Fproxy%2Fapi%2Fv2&install_id=inst&private_key=key&s2s_app_id=guid&token_url=https%3A%2F%2Fproxy%2Ftoken",
		},
		{
			name:   "refresh token credentials required fields only",
			config: Config{ClientID: "cid", ClientSecret: "csecret", RefreshToken: "rt"},
			want:   "outreach://?client_id=cid&client_secret=csecret&refresh_token=rt",
		},
		{
			name:   "refresh token credentials with urls",
			config: Config{ClientID: "cid", ClientSecret: "csecret", RefreshToken: "rt", BaseURL: "https://proxy/api/v2", TokenURL: "https://proxy/oauth/token"},
			want:   "outreach://?base_url=https%3A%2F%2Fproxy%2Fapi%2Fv2&client_id=cid&client_secret=csecret&refresh_token=rt&token_url=https%3A%2F%2Fproxy%2Foauth%2Ftoken",
		},
		{
			name:   "access token",
			config: Config{AccessToken: "token"},
			want:   "outreach://?access_token=token",
		},
		{
			name:    "missing credentials",
			config:  Config{},
			wantErr: true,
		},
		{
			name:    "partial refresh credentials",
			config:  Config{ClientID: "cid", ClientSecret: "csecret"},
			wantErr: true,
		},
		{
			name:    "partial s2s credentials",
			config:  Config{S2SAppID: "guid", InstallID: "inst"},
			wantErr: true,
		},
		{
			name:    "s2s with access token",
			config:  Config{S2SAppID: "guid", InstallID: "inst", PrivateKey: "key", AccessToken: "token"},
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

	client, err := NewClient(Config{AccessToken: "token"})
	require.NoError(t, err)

	uri, err := client.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "outreach://?access_token=token", uri)
}
