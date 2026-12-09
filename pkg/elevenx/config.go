package elevenx

import (
	"errors"
	"net/url"
	"strings"
)

// Config holds the settings required to connect to 11x, which builds AI agents that
// run phone calls and website chats for go-to-market teams.
type Config struct {
	// APIKey is an 11x organization API key. Required.
	APIKey string
	// OrgID is the 11x organization ID. Optional, but required for every table
	// except credit_usage.
	OrgID string
	// BaseURL is the API base URL. Optional, defaults to https://julian.11x.ai/api/v1.
	BaseURL string
}

// GetIngestrURI builds the ingestr source URI for 11x.
// Format: 11x://?api_key=<key>[&org_id=<id>][&base_url=<url>]
func (c *Config) GetIngestrURI() (string, error) {
	apiKey := strings.TrimSpace(c.APIKey)
	if apiKey == "" {
		return "", errors.New("11x: api_key must be provided")
	}

	params := url.Values{}
	params.Set("api_key", apiKey)
	if orgID := strings.TrimSpace(c.OrgID); orgID != "" {
		params.Set("org_id", orgID)
	}
	if baseURL := strings.TrimSpace(c.BaseURL); baseURL != "" {
		params.Set("base_url", baseURL)
	}

	return "11x://?" + params.Encode(), nil
}
