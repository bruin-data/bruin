package pitchapi

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// maxDays matches ingestr's ten-year lookback limit.
const maxDays = 3660

var seasonPattern = regexp.MustCompile(`^\d{4}(/\d{4})?$`)

// Config holds the settings required to connect to PitchAPI, a football data API.
type Config struct {
	// APIKey is a PitchAPI key, pk_live_... or pk_test_.... Required.
	APIKey string
	// Days is how many days the REST tables look back when no interval is given.
	// Optional, defaults to 3.
	Days *int
	// League is an l_ league id, such as l_B8x2K9, that narrows discovery to a
	// league-season. Optional.
	League string
	// Season is 2025/2026 for a season crossing the new year, or 2026 for a calendar
	// year. Optional; used with League and as the filter for the _bulk tables.
	Season string
	// BaseURL overrides the API base URL. Optional, defaults to https://api.pitchapi.dev/v1.
	BaseURL string
}

// GetIngestrURI builds the ingestr source URI for PitchAPI.
// Format: pitchapi://?api_key=<key>[&days=<n>][&league=<l_id>][&season=<season>][&base_url=<url>]
func (c *Config) GetIngestrURI() (string, error) {
	apiKey := strings.TrimSpace(c.APIKey)
	if apiKey == "" {
		return "", errors.New("pitchapi: api_key must be provided")
	}

	params := url.Values{}
	params.Set("api_key", apiKey)
	if c.Days != nil {
		if *c.Days < 1 || *c.Days > maxDays {
			return "", fmt.Errorf("pitchapi: days must be between 1 and %d, got %d", maxDays, *c.Days)
		}
		params.Set("days", strconv.Itoa(*c.Days))
	}
	if league := strings.TrimSpace(c.League); league != "" {
		if !strings.HasPrefix(league, "l_") {
			return "", fmt.Errorf("pitchapi: league must be an l_ id such as l_B8x2K9, got %q", league)
		}
		params.Set("league", league)
	}
	if season := strings.TrimSpace(c.Season); season != "" {
		if !seasonPattern.MatchString(season) {
			return "", fmt.Errorf("pitchapi: season must be a year (2026) or a span (2025/2026), got %q", season)
		}
		params.Set("season", season)
	}
	if baseURL := strings.TrimSpace(c.BaseURL); baseURL != "" {
		params.Set("base_url", baseURL)
	}

	return "pitchapi://?" + params.Encode(), nil
}
