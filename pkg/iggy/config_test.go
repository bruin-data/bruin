package iggy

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
			name:   "required fields",
			config: Config{Host: "localhost", Port: 8090, Username: "iggy", Password: "iggy", Stream: "shop"},
			want:   "iggy://iggy:iggy@localhost:8090?stream=shop",
		},
		{
			name:   "group id",
			config: Config{Host: "iggy.internal", Port: 8090, Username: "iggy", Password: "iggy", Stream: "shop", GroupID: "warehouse"},
			want:   "iggy://iggy:iggy@iggy.internal:8090?group_id=warehouse&stream=shop",
		},
		{
			name:   "special characters are escaped",
			config: Config{Host: "localhost", Port: 8090, Username: "user@x", Password: "p@ss:w/rd#", Stream: "my stream&x"},
			want:   "iggy://user%40x:p%40ss%3Aw%2Frd%23@localhost:8090?stream=my+stream%26x",
		},
		{
			name:   "ipv6 host",
			config: Config{Host: "::1", Port: 8090, Username: "iggy", Password: "iggy", Stream: "shop"},
			want:   "iggy://iggy:iggy@[::1]:8090?stream=shop",
		},
		{
			name:    "missing host",
			config:  Config{Port: 8090, Username: "iggy", Password: "iggy", Stream: "shop"},
			wantErr: "iggy: host must be provided",
		},
		{
			name:   "default port",
			config: Config{Host: "localhost", Username: "iggy", Password: "iggy", Stream: "shop"},
			want:   "iggy://iggy:iggy@localhost:8090?stream=shop",
		},
		{
			name:    "invalid port",
			config:  Config{Host: "localhost", Port: 70000, Username: "iggy", Password: "iggy", Stream: "shop"},
			wantErr: "iggy: port must be between 1 and 65535",
		},
		{
			name:    "missing username",
			config:  Config{Host: "localhost", Port: 8090, Password: "iggy", Stream: "shop"},
			wantErr: "iggy: username must be provided",
		},
		{
			name:    "missing password",
			config:  Config{Host: "localhost", Port: 8090, Username: "iggy", Stream: "shop"},
			wantErr: "iggy: password must be provided",
		},
		{
			name:    "missing stream",
			config:  Config{Host: "localhost", Port: 8090, Username: "iggy", Password: "iggy", Stream: " "},
			wantErr: "iggy: stream must be provided",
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
