package gong

import (
	"errors"
	"net/url"
	"strings"
)

// Config holds the settings required to connect to Gong, a revenue intelligence
// platform that records, transcribes, and analyzes sales calls.
type Config struct {
	// AccessKey is a Gong API access key. Used together with AccessKeySecret, and
	// mutually exclusive with AccessToken.
	AccessKey string
	// AccessKeySecret is the secret of AccessKey.
	AccessKeySecret string
	// AccessToken is an OAuth access token, used instead of AccessKey and
	// AccessKeySecret.
	AccessToken string
	// BaseURL is the Gong API base URL. Optional, defaults to https://api.gong.io.
	// OAuth apps must use the api_base_url_for_customer returned with the token.
	BaseURL string
}

// GetIngestrURI builds the ingestr source URI for Gong.
// Format: gong://?access_key=<key>&access_key_secret=<secret>[&base_url=<url>]
//
//	gong://?access_token=<token>[&base_url=<url>]
func (c *Config) GetIngestrURI() (string, error) {
	accessKey := strings.TrimSpace(c.AccessKey)
	accessKeySecret := strings.TrimSpace(c.AccessKeySecret)
	accessToken := strings.TrimSpace(c.AccessToken)

	if accessToken != "" && (accessKey != "" || accessKeySecret != "") {
		return "", errors.New("gong: access_token and access_key/access_key_secret are mutually exclusive")
	}
	if accessToken == "" && (accessKey == "" || accessKeySecret == "") {
		return "", errors.New("gong: access_key and access_key_secret, or access_token, must be provided")
	}

	params := url.Values{}
	if accessToken != "" {
		params.Set("access_token", accessToken)
	} else {
		params.Set("access_key", accessKey)
		params.Set("access_key_secret", accessKeySecret)
	}
	if baseURL := strings.TrimSpace(c.BaseURL); baseURL != "" {
		params.Set("base_url", baseURL)
	}

	return "gong://?" + params.Encode(), nil
}
