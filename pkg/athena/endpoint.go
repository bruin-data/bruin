package athena

import (
	"context"
	"database/sql/driver"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/athena"
	"github.com/aws/aws-sdk-go/service/athena/athenaiface"
	drv "github.com/uber/athenadriver/go"
)

// endpointConnector runs queries directly through the AWS Athena API instead of athenadriver's
// connection setup. It is used for custom Athena-compatible endpoints and for connections without
// an S3 query_results_path (Athena Managed Query Results, the default on DuckDB workgroups),
// while reusing athenadriver's row decoding.
type endpointConnector struct {
	api          athenaiface.AthenaAPI
	config       *drv.Config
	outputBucket string
	tracer       *drv.DriverTracer
}

// validateEndpoint checks the custom endpoint and its credentials for every path that uses it.
func (c *Config) validateEndpoint() (*url.URL, error) {
	endpoint, err := parseEndpointURL(c.Endpoint)
	if err != nil {
		return nil, err
	}
	// Never fall back to the default credential chain: it would sign requests to an arbitrary
	// host with ambient credentials, such as an instance role. A profile is resolved into
	// these keys when the connection is created.
	if c.AccessID == "" || c.SecretAccessKey == "" {
		return nil, errors.New("endpoint_url requires access_key_id and secret_access_key, or a profile")
	}
	return endpoint, nil
}

func buildDirectDriverConfig(c *Config) (*drv.Config, error) {
	if strings.TrimSpace(c.OutputBucket) != "" {
		dsn, err := c.ToDBConnectionURI()
		if err != nil {
			return nil, err
		}
		return drv.NewConfig(dsn)
	}

	conf := drv.NewNoOpsConfig()
	if c.Region != "" {
		if err := conf.SetRegion(c.Region); err != nil {
			return nil, err
		}
	}
	conf.SetDB(c.Database)
	conf.SetResultPollIntervalSeconds(drv.PoolInterval)
	if c.Workgroup != "" {
		conf.SetWGRemoteCreationAllowed(false)
		if err := conf.SetWorkGroup(drv.NewWG(c.Workgroup, nil, nil)); err != nil {
			return nil, err
		}
	}
	return conf, nil
}

func newDirectConnector(c *Config) (*endpointConnector, error) {
	awsCfg := &aws.Config{
		Region: aws.String(c.Region),
	}

	if c.Endpoint != "" {
		endpoint, err := c.validateEndpoint()
		if err != nil {
			return nil, err
		}
		awsCfg.Endpoint = aws.String(endpoint.String())
		awsCfg.Credentials = credentials.NewStaticCredentials(c.AccessID, c.SecretAccessKey, c.SessionToken)
		awsCfg.HTTPClient = newEndpointHTTPClient(endpoint.Scheme == "http")
	} else if c.AccessID != "" || c.SecretAccessKey != "" {
		awsCfg.Credentials = credentials.NewStaticCredentials(c.AccessID, c.SecretAccessKey, c.SessionToken)
	}

	driverConfig, err := buildDirectDriverConfig(c)
	if err != nil {
		return nil, err
	}

	sess, err := session.NewSession(awsCfg)
	if err != nil {
		return nil, err
	}

	return &endpointConnector{
		api:          athena.New(sess),
		config:       driverConfig,
		outputBucket: strings.TrimSpace(c.OutputBucket),
		tracer:       drv.NewNoOpsObservability(),
	}, nil
}

func (c *endpointConnector) Connect(context.Context) (driver.Conn, error) {
	return &endpointConn{connector: c}, nil
}

func (c *endpointConnector) Driver() driver.Driver {
	return &drv.SQLDriver{}
}

type endpointConn struct {
	connector *endpointConnector
}

var errEndpointArgs = errors.New("query arguments are not supported with a custom Athena endpoint")

func (c *endpointConn) Prepare(string) (driver.Stmt, error) {
	return nil, errEndpointArgs
}

func (c *endpointConn) Close() error {
	return nil
}

func (c *endpointConn) Begin() (driver.Tx, error) {
	return nil, errors.New("athena does not support transactions")
}

func (c *endpointConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if len(args) > 0 {
		return nil, errEndpointArgs
	}

	queryID, err := c.run(ctx, query)
	if err != nil {
		return nil, err
	}
	return drv.NewRows(ctx, c.connector.api, queryID, c.connector.config, c.connector.tracer)
}

func (c *endpointConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if len(args) > 0 {
		return nil, errEndpointArgs
	}

	queryID, err := c.run(ctx, query)
	if err != nil {
		return nil, err
	}
	rows, err := drv.NewRows(ctx, c.connector.api, queryID, c.connector.config, c.connector.tracer)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	if rows.ResultOutput != nil && rows.ResultOutput.UpdateCount != nil {
		return driver.RowsAffected(*rows.ResultOutput.UpdateCount), nil
	}
	return driver.RowsAffected(0), nil
}

// run starts the query and waits for it to succeed, returning its execution ID.
func (c *endpointConn) run(ctx context.Context, query string) (string, error) {
	api := c.connector.api
	config := c.connector.config

	workgroup := drv.DefaultWGName
	if wg := config.GetWorkgroup().Name; wg != "" {
		workgroup = wg
	}

	input := &athena.StartQueryExecutionInput{
		QueryString:           aws.String(query),
		QueryExecutionContext: &athena.QueryExecutionContext{Database: aws.String(config.GetDB())},
		WorkGroup:             aws.String(workgroup),
	}
	if c.connector.outputBucket != "" {
		input.ResultConfiguration = &athena.ResultConfiguration{OutputLocation: aws.String(c.connector.outputBucket)}
	}
	resp, err := api.StartQueryExecutionWithContext(ctx, input)
	if err != nil {
		return "", err
	}
	queryID := aws.StringValue(resp.QueryExecutionId)

	for {
		status, err := api.GetQueryExecutionWithContext(ctx, &athena.GetQueryExecutionInput{
			QueryExecutionId: aws.String(queryID),
		})
		if err != nil {
			// The query may still be running, e.g. when ctx was canceled mid-request.
			c.stop(ctx, queryID)
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			return "", err
		}

		execStatus := status.QueryExecution.Status
		switch aws.StringValue(execStatus.State) {
		case athena.QueryExecutionStateSucceeded:
			return queryID, nil
		case athena.QueryExecutionStateFailed:
			return "", errors.New(aws.StringValue(execStatus.StateChangeReason))
		case athena.QueryExecutionStateCancelled:
			return "", context.Canceled
		}

		select {
		case <-ctx.Done():
			c.stop(ctx, queryID)
			return "", ctx.Err()
		case <-time.After(config.GetResultPollIntervalSeconds()):
		}
	}
}

// stop makes a best-effort attempt to stop an unfinished query. ctx may already be done,
// so the request runs on a detached context with its own deadline.
func (c *endpointConn) stop(ctx context.Context, queryID string) {
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, _ = c.connector.api.StopQueryExecutionWithContext(stopCtx, &athena.StopQueryExecutionInput{
		QueryExecutionId: aws.String(queryID),
	})
}
