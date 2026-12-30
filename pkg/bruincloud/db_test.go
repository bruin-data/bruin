package bruincloud

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientPingReadsTheTokenPermissions(t *testing.T) {
	var gotPath, gotAuth, gotTeam string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotAuth, gotTeam = r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("X-Bruin-Team")
		if gotAuth != "Bearer good-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"invalid token"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(server.Close)
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL+"/api/v1")

	client, err := NewClient(Config{APIToken: "good-token", APIURL: server.URL + "/api/v1/", Team: "acme"})
	require.NoError(t, err)
	require.NoError(t, client.Ping(t.Context()))
	assert.Equal(t, "/api/v1/permissions", gotPath)
	assert.Equal(t, "acme", gotTeam)

	gotAuth = ""
	client, err = NewClient(Config{APIToken: "good-token", APIURL: "https://elsewhere.example.com/api/v1"})
	require.NoError(t, err)
	require.ErrorContains(t, client.Ping(t.Context()), "different Cloud API destination")
	assert.Empty(t, gotAuth, "the token is not sent to another api_url")

	client, err = NewClient(Config{APIToken: "bad-token", APIURL: server.URL + "/api/v1"})
	require.NoError(t, err)
	require.ErrorContains(t, client.Ping(t.Context()), "invalid token")

	client, err = NewClient(Config{})
	require.NoError(t, err)
	require.ErrorContains(t, client.Ping(t.Context()), "no api_token")
}
