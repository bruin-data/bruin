package omnigraph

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
		wantErr string
	}{
		{
			name:   "bearer token",
			config: Config{Host: "og.example.com", Graph: "crm", Token: "tok"},
			want:   "omnigraph://og.example.com/crm?token=tok",
		},
		{
			name:   "local server with options",
			config: Config{Host: "127.0.0.1", Port: 8080, Graph: "crm", Token: "t/k+1", Secure: "false", Branch: "dev", Atomic: "true"},
			want:   "omnigraph://127.0.0.1:8080/crm?atomic=true&branch=dev&secure=false&token=t%2Fk%2B1",
		},
		{
			name:   "oauth client credentials",
			config: Config{Host: "h", Graph: "g", ClientID: "id", ClientSecret: "s", TokenEndpoint: "https://idp/token", Scope: "a b"},
			want:   "omnigraph://h/g?client_id=id&client_secret=s&scope=a+b&token_endpoint=https%3A%2F%2Fidp%2Ftoken",
		},
		{name: "host required", config: Config{Graph: "g", Token: "t"}, wantErr: "host must be provided"},
		{name: "graph required", config: Config{Host: "h", Token: "t"}, wantErr: "graph must be provided"},
		{name: "credential required", config: Config{Host: "h", Graph: "g"}, wantErr: "token, or client_id"},
		{name: "one credential only", config: Config{Host: "h", Graph: "g", Token: "t", ClientID: "i"}, wantErr: "not both"},
		{name: "oauth is all or nothing", config: Config{Host: "h", Graph: "g", ClientID: "i"}, wantErr: "must be provided with OAuth"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := tt.config.GetIngestrURI()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
