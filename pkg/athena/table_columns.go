package athena

import (
	"context"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/athena"
	"github.com/aws/aws-sdk-go/service/athena/athenaiface"
	"github.com/bruin-data/bruin/pkg/tablename"
	"github.com/pkg/errors"
	drv "github.com/uber/athenadriver/go"
)

const defaultDataCatalog = "AwsDataCatalog" // Athena's Glue catalog

// TableColumnNames reads a table's column names in table order for the by-name insert, from the Data Catalog
// (GetTableMetadata) instead of a query. When that call fails, RelationExists decides: missing is a first run.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	cb, ok := tablename.For("athena")
	if !ok {
		return nil, errors.New("athena table-name capability not found")
	}
	database := db.config.Database
	if database == "" {
		database = drv.DefaultDBName
	}
	tn, err := cb.Parse(tableName, tablename.Defaults{Schema: database})
	if err != nil {
		return nil, err
	}
	if strings.Contains(tableName, `"`) || tn.Catalog != "" {
		return db.unreadable(ctx, tableName) // RelationExists' rules: quoted names fail, another catalog is unsupported
	}
	api, err := db.metadataAPI()
	if err != nil {
		return nil, err
	}
	// the Glue Data Catalog stores names in lower case
	out, apiErr := api.GetTableMetadataWithContext(ctx, &athena.GetTableMetadataInput{
		CatalogName:  aws.String(defaultDataCatalog),
		DatabaseName: aws.String(strings.ToLower(tn.Schema)),
		TableName:    aws.String(strings.ToLower(tn.Table)),
	})
	if apiErr == nil && out.TableMetadata != nil {
		if names := metadataColumnNames(out.TableMetadata); len(names) > 0 {
			return names, nil
		}
	}
	if apiErr != nil {
		apiErr = fmt.Errorf("failed to read the columns of table '%s': %w", tableName, apiErr)
	}
	return db.missingOr(ctx, tableName, apiErr)
}

// missingOr asks RelationExists: a missing table is a first run (no names), an existing one fails with err.
func (db *DB) missingOr(ctx context.Context, tableName string, err error) ([]string, error) {
	exists, existsErr := db.RelationExists(ctx, tableName)
	if existsErr != nil {
		return nil, existsErr
	}
	if !exists {
		return []string{}, nil
	}
	if err == nil {
		err = fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	return nil, err
}

func (db *DB) unreadable(ctx context.Context, tableName string) ([]string, error) {
	return db.missingOr(ctx, tableName, fmt.Errorf("cannot read the columns of table '%s': tables in another catalog are not supported", tableName))
}

// metadataColumnNames is the table's columns then its partition columns, the order SELECT * returns them in.
func metadataColumnNames(t *athena.TableMetadata) []string {
	names := make([]string, 0, len(t.Columns)+len(t.PartitionKeys))
	for _, c := range append(append([]*athena.Column{}, t.Columns...), t.PartitionKeys...) {
		names = append(names, aws.StringValue(c.Name))
	}
	return names
}

// metadataAPI is an Athena client with the credentials the connection queries with: the custom endpoint's,
// the access keys, or AWS's default chain, as athenadriver does.
func (db *DB) metadataAPI() (athenaiface.AthenaAPI, error) { //nolint:ireturn // the endpoint client and tests share this interface
	if db.metadata != nil {
		return db.metadata, nil
	}
	if db.config.Endpoint != "" {
		c, err := newEndpointConnector(db.config)
		if err != nil {
			return nil, err
		}
		return c.api, nil
	}
	cfg := &aws.Config{Region: aws.String(db.config.Region)}
	if db.config.AccessID != "" {
		cfg.Credentials = credentials.NewStaticCredentials(db.config.AccessID, db.config.SecretAccessKey, db.config.SessionToken)
	}
	sess, err := session.NewSession(cfg)
	if err != nil {
		return nil, err
	}
	return athena.New(sess), nil
}
