package concur

import (
	"errors"
	"net/url"
	"strings"
)

// Config holds the settings required to connect to SAP Concur, which manages travel, expenses,
// and supplier invoices.
type Config struct {
	ClientID     string
	ClientSecret string
	RefreshToken string
	// AccessToken replaces the three fields above. It expires after an hour, so it only suits tests.
	AccessToken string
	// Geolocation is the Concur data center, such as "us" or "emea". Optional, defaults to "us".
	Geolocation string
	// Lang is the language of the localized_data table, such as "de". Optional.
	Lang string
	// BaseURL overrides the API base URL, e.g. for a proxy. Optional.
	BaseURL string
}

// GetIngestrURI builds the ingestr source URI for SAP Concur.
// Format: concur://?client_id=<id>&client_secret=<secret>&refresh_token=<token>[&geolocation=<geo>][&lang=<lang>][&base_url=<url>]
func (c *Config) GetIngestrURI() (string, error) {
	params := url.Values{}
	if strings.TrimSpace(c.AccessToken) != "" {
		params.Set("access_token", c.AccessToken)
	} else {
		if strings.TrimSpace(c.ClientID) == "" || strings.TrimSpace(c.ClientSecret) == "" || strings.TrimSpace(c.RefreshToken) == "" {
			return "", errors.New("concur: client_id, client_secret and refresh_token must be provided, or access_token")
		}
		params.Set("client_id", strings.TrimSpace(c.ClientID))
		params.Set("client_secret", c.ClientSecret)
		params.Set("refresh_token", c.RefreshToken)
	}

	for key, value := range map[string]string{"geolocation": c.Geolocation, "lang": c.Lang, "base_url": c.BaseURL} {
		if value = strings.TrimSpace(value); value != "" {
			params.Set(key, value)
		}
	}

	return "concur://?" + params.Encode(), nil
}
