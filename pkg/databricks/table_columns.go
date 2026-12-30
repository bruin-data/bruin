package databricks

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/databricks/databricks-sql-go/auth"
	"github.com/databricks/databricks-sql-go/auth/oauth/m2m"
	"github.com/databricks/databricks-sql-go/auth/pat"
)

// TableColumnNames reads a table's column names in table order for the by-name insert: Unity Catalog's tables API
// first (no SQL warehouse), else DESCRIBE TABLE. Only a failed read asks RelationExists.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	if !strings.Contains(tableName, ".") && db.config.Schema != "" {
		tableName = quoteIdentifier(db.config.Schema) + "." + tableName // a source in the connection's schema
	}
	return byname.ReadColumns(ctx, tableName, db.readColumnNames, db.RelationExists)
}

func (db *DB) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	if names, ok := db.catalogColumnNames(ctx, tableName); ok {
		return names, nil
	}
	dot := strings.LastIndex(tableName, ".")
	if dot < 0 {
		return nil, fmt.Errorf("cannot read the columns of table '%s' without its schema", tableName)
	}
	columns, err := db.GetColumns(ctx, tableName[:dot], tableName[dot+1:])
	if err != nil {
		return nil, err
	}
	names := []string{}
	seen := map[string]bool{}
	for _, c := range columns {
		// DESCRIBE lists partition and clustering columns a second time, under "# Partition Information"
		if !seen[c.Name] {
			seen[c.Name] = true
			names = append(names, c.Name)
		}
	}
	return names, nil
}

// catalogColumnNames reads the columns from Unity Catalog's tables API, without the SQL warehouse. ok is false when it
// can't (a two-part name without the connection's catalog, hive_metastore, or any error): the SQL path then decides.
func (db *DB) catalogColumnNames(ctx context.Context, tableName string) ([]string, bool) {
	rel, err := parseRelationName(tableName)
	if err != nil {
		return nil, false
	}
	catalog := rel.catalog
	if catalog == "" {
		catalog = db.config.Catalog // the session's catalog, as the INSERT resolves a two-part name
	}
	if catalog == "" || strings.EqualFold(catalog, "hive_metastore") || strings.EqualFold(catalog, "spark_catalog") || db.catalogDenied.Load() {
		return nil, false
	}
	base := db.catalogBase
	if base == "" {
		base = "https://" + strings.TrimSuffix(strings.TrimPrefix(db.config.Host, "https://"), "/")
	}
	// a stalled API must leave the SQL fallback time within the caller's deadline
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/2.1/unity-catalog/tables/"+url.PathEscape(catalog+"."+rel.schema+"."+rel.table), nil)
	if err != nil || db.authenticator().Authenticate(req) != nil {
		return nil, false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		db.catalogDenied.Store(true) // a token without the unity-catalog scope: SQL only from now on
		return nil, false
	}
	var table struct {
		Columns []struct {
			Name     string `json:"name"`
			Position int    `json:"position"`
		} `json:"columns"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&table) != nil || len(table.Columns) == 0 {
		return nil, false
	}
	sort.SliceStable(table.Columns, func(i, j int) bool { return table.Columns[i].Position < table.Columns[j].Position })
	names := make([]string, len(table.Columns))
	for i, c := range table.Columns {
		names[i] = c.Name
	}
	return names, true
}

// authenticator signs a request as the SQL connection does: OAuth M2M with client credentials, else the token.
func (db *DB) authenticator() auth.Authenticator {
	if db.config.ClientID != "" && db.config.ClientSecret != "" {
		return m2m.NewAuthenticator(db.config.ClientID, db.config.ClientSecret, db.config.Host)
	}
	return &pat.PATAuth{AccessToken: db.config.Token}
}

// QueryColumns describes the query's output columns and their types without running it.
func (db *DB) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	return query.DescribeQueryColumns(ctx, db.Select, q)
}

// TableSchema reads the table's columns, types, NOT NULL without a default and primary key from SHOW CREATE TABLE,
// for schema evolution, with the table named as TableColumnNames names it.
func (db *DB) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	if !strings.Contains(tableName, ".") && db.config.Schema != "" {
		tableName = quoteIdentifier(db.config.Schema) + "." + tableName
	}
	return byname.ReadSchema(ctx, tableName, db.readTableSchema, db.TableColumnNames)
}

func (db *DB) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	rows, err := db.Select(ctx, &query.Query{Query: "SHOW CREATE TABLE " + tableName})
	if err != nil {
		// information_schema has no defaults or identity columns, which managed Iceberg tables don't have either.
		if strings.Contains(err.Error(), "MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED") {
			return db.readCatalogSchema(ctx, tableName)
		}
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if len(rows) == 0 || len(rows[0]) == 0 {
		return nil, fmt.Errorf("failed to read the columns of table '%s': SHOW CREATE TABLE returned no rows", tableName)
	}
	create, _ := rows[0][0].(string)
	cols, err := byname.CreateTableColumns(create, "databricks")
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return cols, nil
}

// readCatalogSchema reads the columns, NOT NULL and primary key from Unity Catalog's information_schema.
func (db *DB) readCatalogSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	relation, err := parseRelationName(tableName)
	if err != nil {
		return nil, err
	}
	catalog := "information_schema"
	if relation.catalog != "" {
		catalog = quoteIdentifier(relation.catalog) + ".information_schema"
	}
	schema, err := sqlengine.LiteralString(strings.ToLower(relation.schema)).SQL("databricks", nil)
	if err != nil {
		return nil, err
	}
	table, err := sqlengine.LiteralString(strings.ToLower(relation.table)).SQL("databricks", nil)
	if err != nil {
		return nil, err
	}
	rows, err := db.Select(ctx, &query.Query{Query: fmt.Sprintf(catalogSchemaQuery, catalog, schema, table)})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	cols := make([]sqlparser.Column, 0, len(rows))
	for _, row := range rows {
		if len(row) < 4 {
			return nil, fmt.Errorf("failed to read the columns of table '%s': unexpected row %v", tableName, row)
		}
		name, _ := row[0].(string)
		typ, _ := row[1].(string)
		nullable, _ := row[2].(bool)
		key, _ := row[3].(bool)
		cols = append(cols, sqlparser.Column{Name: name, Type: typ, Required: !nullable, PrimaryKey: key})
	}
	return cols, nil
}

const catalogSchemaQuery = `SELECT c.column_name, c.full_data_type, c.is_nullable = 'YES', k.column_name IS NOT NULL
FROM %[1]s.columns c
LEFT JOIN (
  SELECT u.column_name FROM %[1]s.table_constraints t
  JOIN %[1]s.key_column_usage u ON u.constraint_catalog = t.constraint_catalog
    AND u.constraint_schema = t.constraint_schema AND u.constraint_name = t.constraint_name
  WHERE t.table_schema = %[2]s AND t.table_name = %[3]s AND t.constraint_type = 'PRIMARY KEY'
) k ON k.column_name = c.column_name
WHERE c.table_schema = %[2]s AND c.table_name = %[3]s
ORDER BY c.ordinal_position`
