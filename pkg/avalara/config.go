package avalara

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// Config holds the settings required to connect to Avalara AvaTax, which calculates
// transactional taxes and records every taxable transaction.
type Config struct {
	// AccountID is the AvaTax account ID. Required.
	AccountID string
	// LicenseKey is the license key for that account. Required.
	LicenseKey string
	// Environment is "production" (default) or "sandbox". Optional.
	Environment string
	// HistoryStart is the earliest transaction date to read, as YYYY-MM-DD.
	// Optional, defaults to 2000-01-01.
	HistoryStart string
	// BaseURL overrides the AvaTax API base URL, e.g. for a proxy. Optional.
	BaseURL string
}

// GetIngestrURI builds the ingestr source URI for Avalara AvaTax.
// Format: avalara://?account_id=<id>&license_key=<key>[&environment=<env>][&history_start=<date>][&base_url=<url>]
func (c *Config) GetIngestrURI() (string, error) {
	accountID := strings.TrimSpace(c.AccountID)
	if accountID == "" {
		return "", errors.New("avalara: account_id must be provided")
	}
	licenseKey := strings.TrimSpace(c.LicenseKey)
	if licenseKey == "" {
		return "", errors.New("avalara: license_key must be provided")
	}

	params := url.Values{}
	params.Set("account_id", accountID)
	params.Set("license_key", licenseKey)

	switch environment := strings.TrimSpace(c.Environment); environment {
	case "":
	case "production", "sandbox":
		params.Set("environment", environment)
	default:
		return "", fmt.Errorf("avalara: environment must be production or sandbox, got %q", environment)
	}
	if historyStart := strings.TrimSpace(c.HistoryStart); historyStart != "" {
		if _, err := time.Parse(time.DateOnly, historyStart); err != nil {
			return "", fmt.Errorf("avalara: history_start must be a YYYY-MM-DD date, got %q", historyStart)
		}
		params.Set("history_start", historyStart)
	}
	if baseURL := strings.TrimSpace(c.BaseURL); baseURL != "" {
		params.Set("base_url", baseURL)
	}

	return "avalara://?" + params.Encode(), nil
}
