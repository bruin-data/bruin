package gong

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
			name:   "access key auth",
			config: Config{AccessKey: "key", AccessKeySecret: "secret"},
			want:   "gong://?access_key=key&access_key_secret=secret",
		},
		{
			name:   "access key with base url",
			config: Config{AccessKey: "key", AccessKeySecret: "secret", BaseURL: "https://us-123.api.gong.io"},
			want:   "gong://?access_key=key&access_key_secret=secret&base_url=https%3A%2F%2Fus-123.api.gong.io",
		},
		{
			name:   "access token only",
			config: Config{AccessToken: "token"},
			want:   "gong://?access_token=token",
		},
		{
			name:   "access token with base url",
			config: Config{AccessToken: "token", BaseURL: "https://us-123.api.gong.io"},
			want:   "gong://?access_token=token&base_url=https%3A%2F%2Fus-123.api.gong.io",
		},
		{
			name:    "missing credentials",
			config:  Config{},
			wantErr: true,
		},
		{
			name:    "access key without secret",
			config:  Config{AccessKey: "key"},
			wantErr: true,
		},
		{
			name:    "access token and access key are mutually exclusive",
			config:  Config{AccessKey: "key", AccessKeySecret: "secret", AccessToken: "token"},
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

	client, err := NewClient(Config{AccessKey: "key", AccessKeySecret: "secret"})
	require.NoError(t, err)

	uri, err := client.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "gong://?access_key=key&access_key_secret=secret", uri)
}
