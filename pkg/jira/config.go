package jira

import (
	"net/url"
)

type Config struct {
	Domain   string
	Email    string
	APIToken string
	CloudID  string
	// BaseURL replaces https://<domain> as the site URL, e.g. to reach Jira through a proxy.
	BaseURL string
}

func (c *Config) GetIngestrURI() string {
	params := url.Values{}
	params.Set("email", c.Email)
	params.Set("api_token", c.APIToken)
	if c.CloudID != "" {
		params.Set("cloud_id", c.CloudID)
	}
	if c.BaseURL != "" {
		params.Set("base_url", c.BaseURL)
	}
	uri := url.URL{
		Scheme:   "jira",
		Host:     c.Domain,
		RawQuery: params.Encode(),
	}
	return uri.String()
}
