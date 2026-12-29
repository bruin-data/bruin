package bruincloud

import (
	"context"
	"errors"

	"github.com/bruin-data/bruin/pkg/cloudauth"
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

// Ping checks the API token by reading its permissions, as 'bruin cloud permissions' does. Like the cloud commands,
// it sends the token only to the Bruin Cloud API in use, and refuses when the connection's api_url names another.
func (c *Client) Ping(ctx context.Context) error {
	if c.config.APIToken == "" {
		return errors.New("the connection has no api_token")
	}
	if err := cloudauth.CheckDestination(c.config.APIURL, cloudauth.APIURL()); err != nil {
		return err
	}
	api := NewAPIClient(c.config.APIToken)
	api.SetTeam(c.config.Team)
	_, err := api.GetTokenPermissions(ctx)
	return err
}
