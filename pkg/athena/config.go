package athena

import (
	"log"
	"net/url"

	drv "github.com/uber/athenadriver/go"
)

type Config struct {
	OutputBucket    string
	Region          string
	AccessID        string
	SecretAccessKey string
	SessionToken    string
	Database        string
	Workgroup       string
	Endpoint        string
}

func (c *Config) ToDBConnectionURI() (string, error) {
	conf, err := drv.NewDefaultConfig(c.OutputBucket, c.Region, c.AccessID, c.SecretAccessKey)
	if err != nil {
		log.Fatalf("Failed to create Athena config: %v", err)
		return "", err
	}

	if c.SessionToken != "" {
		conf.SetSessionToken(c.SessionToken)
	}

	conf.SetDB(c.Database)
	if c.Workgroup != "" {
		conf.SetWGRemoteCreationAllowed(false)
		if wgErr := conf.SetWorkGroup(drv.NewWG(c.Workgroup, nil, nil)); wgErr != nil {
			return "", wgErr
		}
	}

	return conf.Stringify(), nil
}

func (c *Config) GetIngestrURI() string {
	q := url.Values{}
	q.Set("bucket", c.OutputBucket)
	q.Set("access_key_id", c.AccessID)
	q.Set("secret_access_key", c.SecretAccessKey)
	q.Set("region_name", c.Region)
	if c.SessionToken != "" {
		q.Set("session_token", c.SessionToken)
	}
	if c.Endpoint != "" {
		q.Set("endpoint_url", c.Endpoint)
	}
	return "athena://?" + q.Encode()
}
