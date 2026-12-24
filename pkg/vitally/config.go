package vitally

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// Config holds the settings required to connect to Vitally, a customer success
// platform for account health, conversations, notes, tasks, and NPS data.
type Config struct {
	// APIKey is a Vitally REST API key; a read-only key is enough. Required.
	APIKey string
	// Subdomain is the "acme" in https://acme.vitally.io. Required for the us region.
	Subdomain string
	// Region is where the workspace is hosted, "us" or "eu". Optional, defaults to us.
	Region string
}

// GetIngestrURI builds the ingestr source URI for Vitally.
// Format: vitally://?api_key=<key>&subdomain=<subdomain>[&region=us]
//
//	vitally://?api_key=<key>&region=eu
func (c *Config) GetIngestrURI() (string, error) {
	apiKey := strings.TrimSpace(c.APIKey)
	if apiKey == "" {
		return "", errors.New("vitally: api_key must be provided")
	}
	subdomain := strings.TrimSpace(c.Subdomain)
	region := strings.ToLower(strings.TrimSpace(c.Region))

	switch region {
	case "", "us":
		if subdomain == "" {
			return "", errors.New("vitally: subdomain must be provided for the us region")
		}
	case "eu":
	default:
		return "", fmt.Errorf("vitally: region must be us or eu, got %q", c.Region)
	}

	params := url.Values{}
	params.Set("api_key", apiKey)
	if subdomain != "" {
		params.Set("subdomain", subdomain)
	}
	if region != "" {
		params.Set("region", region)
	}

	return "vitally://?" + params.Encode(), nil
}
