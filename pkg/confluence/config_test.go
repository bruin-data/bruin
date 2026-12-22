package confluence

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
			config: Config{Domain: "company.atlassian.net", Email: "user@company.com", APIToken: "token"},
			want:   "confluence://company.atlassian.net?api_token=token&email=user%40company.com",
		},
		{
			name:   "with body format and cloud id",
			config: Config{Domain: "company.atlassian.net", Email: "user@company.com", APIToken: "token", BodyFormat: "storage", CloudID: "abc-123"},
			want:   "confluence://company.atlassian.net?api_token=token&body_format=storage&cloud_id=abc-123&email=user%40company.com",
		},
		{
			name:   "domain with base url and body format",
			config: Config{Domain: "company", Email: "user@company.com", APIToken: "token", BodyFormat: "atlas_doc_format", BaseURL: "https://proxy/wiki"},
			want:   "confluence://company?api_token=token&base_url=https%3A%2F%2Fproxy%2Fwiki&body_format=atlas_doc_format&email=user%40company.com",
		},
		{
			name:   "base url without domain",
			config: Config{Email: "user@company.com", APIToken: "token", BaseURL: "http://localhost:8090"},
			want:   "confluence://?api_token=token&base_url=http%3A%2F%2Flocalhost%3A8090&email=user%40company.com",
		},
		{
			name:    "missing domain and base url",
			config:  Config{Email: "user@company.com", APIToken: "token"},
			wantErr: true,
		},
		{
			name:    "missing email",
			config:  Config{Domain: "company.atlassian.net", APIToken: "token"},
			wantErr: true,
		},
		{
			name:    "missing api token",
			config:  Config{Domain: "company.atlassian.net", Email: "user@company.com"},
			wantErr: true,
		},
		{
			name:    "invalid body format",
			config:  Config{Domain: "company.atlassian.net", Email: "user@company.com", APIToken: "token", BodyFormat: "html"},
			wantErr: true,
		},
		{
			name:    "base url and cloud id are mutually exclusive",
			config:  Config{Email: "user@company.com", APIToken: "token", BaseURL: "http://localhost:8090", CloudID: "abc"},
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

	client, err := NewClient(Config{Domain: "company.atlassian.net", Email: "user@company.com", APIToken: "token"})
	require.NoError(t, err)

	uri, err := client.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "confluence://company.atlassian.net?api_token=token&email=user%40company.com", uri)
}
