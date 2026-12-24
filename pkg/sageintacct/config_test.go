package sageintacct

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
			name:   "client credentials required fields only",
			config: Config{ClientID: "cid", ClientSecret: "secret", Username: "api_user@acme"},
			want:   "sageintacct://?client_id=cid&client_secret=secret&username=api_user%40acme",
		},
		{
			name:   "client credentials with entity",
			config: Config{ClientID: "abc.app.sage.com", ClientSecret: "secret", Username: "api_user@acme|US-100", Entity: "US-100"},
			want:   "sageintacct://?client_id=abc.app.sage.com&client_secret=secret&entity=US-100&username=api_user%40acme%7CUS-100",
		},
		{
			name:   "refresh token with urls",
			config: Config{ClientID: "cid", ClientSecret: "secret", RefreshToken: "rt", BaseURL: "https://proxy/v1", TokenURL: "https://proxy/token"},
			want:   "sageintacct://?base_url=https%3A%2F%2Fproxy%2Fv1&client_id=cid&client_secret=secret&refresh_token=rt&token_url=https%3A%2F%2Fproxy%2Ftoken",
		},
		{
			name:   "access token",
			config: Config{AccessToken: "token"},
			want:   "sageintacct://?access_token=token",
		},
		{
			name:    "missing credentials",
			config:  Config{},
			wantErr: true,
		},
		{
			name:    "username and refresh token are mutually exclusive",
			config:  Config{ClientID: "cid", ClientSecret: "secret", Username: "u@c", RefreshToken: "rt"},
			wantErr: true,
		},
		{
			name:    "username without client secret",
			config:  Config{ClientID: "cid", Username: "u@c"},
			wantErr: true,
		},
		{
			name:    "client credentials without username or refresh token",
			config:  Config{ClientID: "cid", ClientSecret: "secret", AccessToken: "token"},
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
	assert.Equal(t, "sageintacct://?access_token=token", uri)
}
