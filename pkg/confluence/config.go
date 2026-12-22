package confluence

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
)

var validBodyFormats = []string{"storage", "atlas_doc_format"}

// Config holds the settings required to connect to Confluence Cloud, Atlassian's
// team workspace for pages, blog posts, and knowledge bases.
type Config struct {
	// Domain is the Confluence site, such as company.atlassian.net. A bare name such
	// as "company" is expanded to company.atlassian.net by ingestr. Required unless
	// BaseURL is set.
	Domain string
	// Email is the email address of the Atlassian account or service account. Required.
	Email string
	// APIToken is an Atlassian API token for that account. Required.
	APIToken string
	// BodyFormat includes the content body of pages, blog posts, and footer comments,
	// as "storage" or "atlas_doc_format". Optional; bodies are left out when unset.
	BodyFormat string
	// CloudID is the Atlassian site's cloud ID. Optional, only needed for service
	// accounts when ingestr cannot detect it. Cannot be used with BaseURL.
	CloudID string
	// BaseURL sends requests to this URL instead of the site, e.g. a proxy. Optional.
	BaseURL string
}

// GetIngestrURI builds the ingestr source URI for Confluence.
// Format: confluence://<domain>?email=<email>&api_token=<token>[&body_format=<fmt>][&cloud_id=<id>][&base_url=<url>]
func (c *Config) GetIngestrURI() (string, error) {
	domain := strings.TrimSpace(c.Domain)
	email := strings.TrimSpace(c.Email)
	apiToken := strings.TrimSpace(c.APIToken)
	bodyFormat := strings.TrimSpace(c.BodyFormat)
	cloudID := strings.TrimSpace(c.CloudID)
	baseURL := strings.TrimSpace(c.BaseURL)

	if domain == "" && baseURL == "" {
		return "", errors.New("confluence: domain must be provided")
	}
	if email == "" {
		return "", errors.New("confluence: email must be provided")
	}
	if apiToken == "" {
		return "", errors.New("confluence: api_token must be provided")
	}
	if baseURL != "" && cloudID != "" {
		return "", errors.New("confluence: base_url and cloud_id are mutually exclusive")
	}
	if bodyFormat != "" && !slices.Contains(validBodyFormats, bodyFormat) {
		return "", fmt.Errorf("confluence: body_format must be one of %s, got %q", strings.Join(validBodyFormats, ", "), bodyFormat)
	}

	params := url.Values{}
	params.Set("email", email)
	params.Set("api_token", apiToken)
	if bodyFormat != "" {
		params.Set("body_format", bodyFormat)
	}
	if cloudID != "" {
		params.Set("cloud_id", cloudID)
	}
	if baseURL != "" {
		params.Set("base_url", baseURL)
	}

	return "confluence://" + domain + "?" + params.Encode(), nil
}
