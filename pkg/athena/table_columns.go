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
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/tablename"
	"github.com/pkg/errors"
	drv "github.com/uber/athenadriver/go"
)

const defaultDataCatalog = "AwsDataCatalog" // Athena's Glue catalog

// TableColumnNames reads a table's column names in table order for the by-name insert, from the Data Catalog
// (GetTableMetadata) instead of a query. Only a failed read asks RelationExists.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, db.readColumnNames, db.RelationExists)
}

func (db *DB) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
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
		return nil, fmt.Errorf("cannot read the columns of table '%s': tables in another catalog are not supported", tableName)
	}
	api, err := db.metadataAPI()
	if err != nil {
		return nil, err
	}
	// the Glue Data Catalog stores names in lower case
	out, err := api.GetTableMetadataWithContext(ctx, &athena.GetTableMetadataInput{
		CatalogName:  aws.String(defaultDataCatalog),
		DatabaseName: aws.String(strings.ToLower(tn.Schema)),
		TableName:    aws.String(strings.ToLower(tn.Table)),
	})
	if err != nil {
		// e.g. a role without athena:GetTableMetadata: read with SQL, as before
		columns, sqlErr := db.GetColumns(ctx, strings.ToLower(tn.Schema), strings.ToLower(tn.Table))
		if sqlErr != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w; %w", tableName, err, sqlErr)
		}
		names := make([]string, len(columns))
		for i, c := range columns {
			names[i] = c.Name
		}
		return names, nil
	}
	if out.TableMetadata == nil {
		return nil, nil
	}
	return metadataColumnNames(out.TableMetadata), nil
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
