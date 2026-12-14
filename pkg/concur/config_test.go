package concur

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
			name:   "refresh token",
			config: Config{ClientID: "cid", ClientSecret: "secret", RefreshToken: "rt"},
			want:   "concur://?client_id=cid&client_secret=secret&refresh_token=rt",
		},
		{
			name: "all optional parameters",
			config: Config{
				ClientID: "cid", ClientSecret: "secret", RefreshToken: "rt",
				Geolocation: "emea", Lang: "de", BaseURL: "http://localhost:8090",
			},
			want: "concur://?base_url=http%3A%2F%2Flocalhost%3A8090&client_id=cid&client_secret=secret&geolocation=emea&lang=de&refresh_token=rt",
		},
		{
			name:   "access token alone",
			config: Config{AccessToken: "tok", Geolocation: "us2"},
			want:   "concur://?access_token=tok&geolocation=us2",
		},
		{
			name:   "special characters are escaped",
			config: Config{ClientID: "cid", ClientSecret: "a+b/c=d&e", RefreshToken: "r?t#"},
			want:   "concur://?client_id=cid&client_secret=a%2Bb%2Fc%3Dd%26e&refresh_token=r%3Ft%23",
		},
		{
			name:    "missing refresh token",
			config:  Config{ClientID: "cid", ClientSecret: "secret"},
			wantErr: "concur: client_id, client_secret and refresh_token must be provided, or access_token",
		},
		{
			name:    "no credentials",
			config:  Config{Geolocation: "us"},
			wantErr: "concur: client_id, client_secret and refresh_token must be provided, or access_token",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.config.GetIngestrURI()
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
