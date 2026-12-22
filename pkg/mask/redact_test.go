package mask

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRedactURICredentials(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "databricks DSN parse error",
			in:   `failed to run test query on Databricks connection: databricks: request error: invalid DSN: invalid format: parse "https://https:%2F%2Fdbc-fb21d22b-18ac.cloud.databricks.com:443/sql/1.0/warehouses/somepath?authType=OAuthM2M&catalog=html_games&clientID=someid&clientSecret=somesecret&schema=default": invalid port ":%2F%2Fdbc-fb21d22b-18ac.cloud.databricks.com:443" after host`,
			want: `failed to run test query on Databricks connection: databricks: request error: invalid DSN: invalid format: parse "https://https:%2F%2Fdbc-fb21d22b-18ac.cloud.databricks.com:443/sql/1.0/warehouses/somepath?authType=OAuthM2M&catalog=html_games&clientID=someid&clientSecret=****&schema=default": invalid port ":%2F%2Fdbc-fb21d22b-18ac.cloud.databricks.com:443" after host`,
		},
		{
			name: "userinfo password",
			in:   `dial failed: postgres://admin:s3cr%40t@db.example.com:5432/app?sslmode=disable`,
			want: `dial failed: postgres://admin:****@db.example.com:5432/app?sslmode=disable`,
		},
		{
			name: "scheme-less databricks token DSN query",
			in:   `parse "token:dapi123@host:443/path?catalog=c" failed`,
			want: `parse "token:dapi123@host:443/path?catalog=c" failed`, // no scheme: left to Register
		},
		{
			name: "connection string",
			in:   `Server=tcp:x.database.windows.net;User ID=bob;Password=hunter2;Encrypt=true`,
			want: `Server=tcp:x.database.windows.net;User ID=bob;Password=****;Encrypt=true`,
		},
		{
			name: "several credential keys with separators",
			in:   `uri=https://h/p?access_token=abc&api-key=def&client_secret=ghi&page=2`,
			want: `uri=https://h/p?access_token=****&api-key=****&client_secret=****&page=2`,
		},
		{
			name: "non-credential keys and ports untouched",
			in:   `https://host:443/path?catalog=main&schema=default failed for user@example.com`,
			want: `https://host:443/path?catalog=main&schema=default failed for user@example.com`,
		},
		{
			name: "free-standing key=value",
			in:   `invalid config password=abc123 for host`,
			want: `invalid config password=**** for host`,
		},
		{
			name: "plain text",
			in:   "connection refused",
			want: "connection refused",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, RedactURICredentials(tt.in))
		})
	}
}

func TestStringMasksRegisteredSecrets(t *testing.T) {
	t.Parallel()

	// A scheme-less DSN with the secret in userinfo is only caught by value.
	in := `parse "token:dapi-registered-secret-1@host:443/path?catalog=c" failed`
	assert.Contains(t, String(in), "dapi-registered-secret-1")

	Register("dapi-registered-secret-1", "", "dapi-registered-secret-1")
	assert.Equal(t, `parse "token:****@host:443/path?catalog=c" failed`, String(in))

	// Escaped forms are masked too, as everywhere else in this package.
	Register("p@ss/word-registered")
	assert.Equal(t, "dsn ?x=****", String("dsn ?x=p%40ss%2Fword-registered"))
}

func TestStringDisabled(t *testing.T) { //nolint:paralleltest // toggles process-wide state
	in := "dsn https://u:p4ss@host/db?password=p4ss"
	SetEnabled(false)
	defer SetEnabled(true)
	assert.Equal(t, in, String(in))
}
