package outreach

import (
	"errors"
	"net/url"
	"strings"
)

// Config holds the settings required to connect to Outreach, a sales engagement
// platform. Provide one of: S2S credentials (S2SAppID, InstallID, PrivateKey),
// OAuth refresh-token credentials (ClientID, ClientSecret, RefreshToken), or an
// AccessToken.
type Config struct {
	// S2SAppID is the app's S2S GUID.
	S2SAppID string
	// InstallID identifies the app's installation in the Outreach organization.
	InstallID string
	// PrivateKey is the base64-encoded PEM of the RSA key whose public half was
	// uploaded to the app.
	PrivateKey string
	// ClientID is the OAuth application's client id.
	ClientID string
	// ClientSecret is the OAuth application's client secret.
	ClientSecret string
	// RefreshToken is a refresh token issued to the OAuth application.
	RefreshToken string
	// AccessToken is a ready OAuth access token; it expires after about two hours.
	AccessToken string
	// BaseURL is the API base URL. Optional, defaults to https://api.outreach.io/api/v2.
	BaseURL string
	// TokenURL is the OAuth token URL. Optional, defaults to
	// https://api.outreach.io/oauth/token.
	TokenURL string
}

// GetIngestrURI builds the ingestr source URI for Outreach.
// Format: outreach://?s2s_app_id=<guid>&install_id=<id>&private_key=<base64-pem>
//
//	outreach://?client_id=<id>&client_secret=<secret>&refresh_token=<token>
//	outreach://?access_token=<token>
//
// with optional base_url and token_url.
func (c *Config) GetIngestrURI() (string, error) {
	s2sAppID := strings.TrimSpace(c.S2SAppID)
	installID := strings.TrimSpace(c.InstallID)
	privateKey := strings.TrimSpace(c.PrivateKey)
	clientID := strings.TrimSpace(c.ClientID)
	clientSecret := strings.TrimSpace(c.ClientSecret)
	refreshToken := strings.TrimSpace(c.RefreshToken)
	accessToken := strings.TrimSpace(c.AccessToken)

	hasRefresh := clientID != "" || clientSecret != "" || refreshToken != ""
	if hasRefresh && (clientID == "" || clientSecret == "" || refreshToken == "") {
		return "", errors.New("outreach: client_id, client_secret and refresh_token must be provided together")
	}
	hasS2S := s2sAppID != "" || installID != "" || privateKey != ""
	if hasS2S && (s2sAppID == "" || installID == "" || privateKey == "") {
		return "", errors.New("outreach: s2s_app_id, install_id and private_key must be provided together")
	}
	if hasS2S && (hasRefresh || accessToken != "") {
		return "", errors.New("outreach: S2S credentials and OAuth credentials are mutually exclusive")
	}
	if !hasS2S && !hasRefresh && accessToken == "" {
		return "", errors.New("outreach: one of s2s_app_id + install_id + private_key, client_id + client_secret + refresh_token, or access_token must be provided")
	}

	params := url.Values{}
	optional := map[string]string{
		"s2s_app_id":    s2sAppID,
		"install_id":    installID,
		"private_key":   privateKey,
		"client_id":     clientID,
		"client_secret": clientSecret,
		"refresh_token": refreshToken,
		"access_token":  accessToken,
		"base_url":      strings.TrimSpace(c.BaseURL),
		"token_url":     strings.TrimSpace(c.TokenURL),
	}
	for key, value := range optional {
		if value != "" {
			params.Set(key, value)
		}
	}

	return "outreach://?" + params.Encode(), nil
}
