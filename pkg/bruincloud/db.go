package bruincloud

import (
	"context"
	"errors"
	"strings"
)

type Client struct {
	config Config
}

type BruinCloudConfig interface {
	GetIngestrURI() string
}

func NewClient(c Config) (*Client, error) {
	return &Client{
		config: c,
	}, nil
}

func (c *Client) GetIngestrURI() (string, error) {
	return c.config.GetIngestrURI(), nil
}

// Ping checks the API token by reading its permissions, as 'bruin cloud permissions' does, from the connection's
// api_url when it has one.
func (c *Client) Ping(ctx context.Context) error {
	if c.config.APIToken == "" {
		return errors.New("the connection has no api_token")
	}
	api := NewAPIClient(c.config.APIToken)
	if c.config.APIURL != "" {
		api.baseURL = strings.TrimRight(c.config.APIURL, "/")
	}
	api.SetTeam(c.config.Team)
	_, err := api.GetTokenPermissions(ctx)
	return err
}
