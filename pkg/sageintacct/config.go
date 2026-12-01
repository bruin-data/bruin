package sageintacct

import (
	"errors"
	"net/url"
	"strings"
)

// Config holds the settings required to connect to the Sage Intacct REST API.
// Provide ClientID and ClientSecret with either Username or RefreshToken, or just
// an AccessToken.
type Config struct {
	// ClientID is the Sage Intacct application's client id.
	ClientID string
	// ClientSecret is the Sage Intacct application's client secret.
	ClientSecret string
	// Username is the Web Services user for the client credentials grant, as
	// userId@companyId or userId@companyId|entityId. Mutually exclusive with
	// RefreshToken.
	Username string
	// RefreshToken is a refresh token from the OAuth authorization code flow.
	RefreshToken string
	// AccessToken is a ready access token; it cannot be renewed.
	AccessToken string
	// Entity is the entity ID to read in a multi-entity company. Optional.
	Entity string
	// BaseURL is the API base URL. Optional, defaults to https://api.intacct.com/ia/api/v1.
	BaseURL string
	// TokenURL is the OAuth token URL. Optional, defaults to <base_url>/oauth2/token.
	TokenURL string
}

// GetIngestrURI builds the ingestr source URI for Sage Intacct.
// Format: sageintacct://?client_id=<id>&client_secret=<secret>&username=<user>@<company>
//
//	sageintacct://?client_id=<id>&client_secret=<secret>&refresh_token=<token>
//	sageintacct://?access_token=<token>
//
// with optional entity, base_url, and token_url.
func (c *Config) GetIngestrURI() (string, error) {
	clientID := strings.TrimSpace(c.ClientID)
	clientSecret := strings.TrimSpace(c.ClientSecret)
	username := strings.TrimSpace(c.Username)
	refreshToken := strings.TrimSpace(c.RefreshToken)
	accessToken := strings.TrimSpace(c.AccessToken)

	if username != "" && refreshToken != "" {
		return "", errors.New("sageintacct: username and refresh_token are mutually exclusive")
	}
	grant := username != "" || refreshToken != ""
	if grant && (clientID == "" || clientSecret == "") {
		return "", errors.New("sageintacct: client_id and client_secret must be provided with username or refresh_token")
	}
	if !grant && (clientID != "" || clientSecret != "") {
		return "", errors.New("sageintacct: username or refresh_token must be provided with client_id and client_secret")
	}
	if !grant && accessToken == "" {
		return "", errors.New("sageintacct: one of client_id + client_secret + username, client_id + client_secret + refresh_token, or access_token must be provided")
	}

	params := url.Values{}
	optional := map[string]string{
		"client_id":     clientID,
		"client_secret": clientSecret,
		"username":      username,
		"refresh_token": refreshToken,
		"access_token":  accessToken,
		"entity":        strings.TrimSpace(c.Entity),
		"base_url":      strings.TrimSpace(c.BaseURL),
		"token_url":     strings.TrimSpace(c.TokenURL),
	}
	for key, value := range optional {
		if value != "" {
			params.Set(key, value)
		}
	}

	return "sageintacct://?" + params.Encode(), nil
}
