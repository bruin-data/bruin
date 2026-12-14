package taskade

import (
	"errors"
	"net/url"
	"strings"
)

type Config struct {
	APIKey string
}

// GetIngestrURI builds a taskade://?api_key=... URI.
func (c *Config) GetIngestrURI() (string, error) {
	if strings.TrimSpace(c.APIKey) == "" {
		return "", errors.New("taskade: api_key must be provided")
	}

	params := url.Values{}
	params.Set("api_key", c.APIKey)

	return "taskade://?" + params.Encode(), nil
}
