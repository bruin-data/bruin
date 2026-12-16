package athena

import (
	"fmt"
	"log"
	"net/url"
	"strings"

	drv "github.com/uber/athenadriver/go"
)

const (
	// EngineTrino is Athena Engine Version 3 (Trino-based, default).
	EngineTrino = "trino"
	// EngineDuckDB is Amazon Athena powered by DuckDB.
	EngineDuckDB = "duckdb"
)

// NormalizeEngine normalizes an Athena engine setting to lowercase, defaulting empty values to EngineTrino.
func NormalizeEngine(engine string) string {
	normalized := strings.ToLower(strings.TrimSpace(engine))
	if normalized == "" {
		return EngineTrino
	}
	return normalized
}

// ValidateEngine validates an optional Athena engine value ("", "trino", or "duckdb").
func ValidateEngine(engine string) error {
	normalized := strings.ToLower(strings.TrimSpace(engine))
	if normalized == "" || normalized == EngineTrino || normalized == EngineDuckDB {
		return nil
	}
	return fmt.Errorf("athena.engine must be %q or %q, got %q", EngineTrino, EngineDuckDB, engine)
}

type Config struct {
	OutputBucket    string
	Region          string
	AccessID        string
	SecretAccessKey string
	SessionToken    string
	Database        string
	Workgroup       string
	Engine          string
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
