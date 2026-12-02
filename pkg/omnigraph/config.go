package omnigraph

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// Config describes an Omnigraph graph reached over its HTTP API. Authenticate
// with either a bearer Token or OAuth client credentials.
type Config struct {
	Host              string `yaml:"host" json:"host" mapstructure:"host"`
	Port              int    `yaml:"port" json:"port" mapstructure:"port"`
	Graph             string `yaml:"graph" json:"graph" mapstructure:"graph"`
	Branch            string `yaml:"branch" json:"branch" mapstructure:"branch"`
	Secure            string `yaml:"secure" json:"secure" mapstructure:"secure"`
	Token             string `yaml:"token" json:"token" mapstructure:"token"`
	ClientID          string `yaml:"client_id" json:"client_id" mapstructure:"client_id"`
	ClientSecret      string `yaml:"client_secret" json:"client_secret" mapstructure:"client_secret"`
	TokenEndpoint     string `yaml:"token_endpoint" json:"token_endpoint" mapstructure:"token_endpoint"`
	Scope             string `yaml:"scope" json:"scope" mapstructure:"scope"`
	Audience          string `yaml:"audience" json:"audience" mapstructure:"audience"`
	Atomic            string `yaml:"atomic" json:"atomic" mapstructure:"atomic"`
	AllowPartialMerge string `yaml:"allow_partial_merge" json:"allow_partial_merge" mapstructure:"allow_partial_merge"`
	Pin               string `yaml:"pin" json:"pin" mapstructure:"pin"`
}

// GetIngestrURI builds omnigraph://host[:port]/graph?... for ingestr.
func (c *Config) GetIngestrURI() (string, error) {
	host := strings.TrimSpace(c.Host)
	if host == "" {
		return "", fmt.Errorf("omnigraph: host must be provided")
	}
	graph := strings.TrimSpace(c.Graph)
	if graph == "" {
		return "", fmt.Errorf("omnigraph: graph must be provided")
	}

	token := strings.TrimSpace(c.Token)
	oauth := []string{c.ClientID, c.ClientSecret, c.TokenEndpoint}
	hasOAuth := false
	for _, v := range oauth {
		if strings.TrimSpace(v) != "" {
			hasOAuth = true
		}
	}
	switch {
	case token != "" && hasOAuth:
		return "", fmt.Errorf("omnigraph: set either token or client_id, client_secret and token_endpoint, not both")
	case token == "" && !hasOAuth:
		return "", fmt.Errorf("omnigraph: token, or client_id, client_secret and token_endpoint, must be provided")
	case hasOAuth:
		for name, v := range map[string]string{"client_id": c.ClientID, "client_secret": c.ClientSecret, "token_endpoint": c.TokenEndpoint} {
			if strings.TrimSpace(v) == "" {
				return "", fmt.Errorf("omnigraph: %s must be provided with OAuth client credentials", name)
			}
		}
	}

	u := &url.URL{Scheme: "omnigraph", Host: host, Path: "/" + graph}
	if c.Port != 0 {
		u.Host = host + ":" + strconv.Itoa(c.Port)
	}

	params := url.Values{}
	set := func(key, value string) {
		if value = strings.TrimSpace(value); value != "" {
			params.Set(key, value)
		}
	}
	set("token", token)
	set("client_id", c.ClientID)
	set("client_secret", c.ClientSecret)
	set("token_endpoint", c.TokenEndpoint)
	set("scope", c.Scope)
	set("audience", c.Audience)
	set("branch", c.Branch)
	set("secure", c.Secure)
	set("atomic", c.Atomic)
	set("allow_partial_merge", c.AllowPartialMerge)
	set("pin", c.Pin)
	u.RawQuery = params.Encode()
	return u.String(), nil
}
