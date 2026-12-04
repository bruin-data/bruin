//go:build !bruin_no_duckdb

package duck

import (
	"context"
	"strings"
	"sync"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/tablename"
	"github.com/pkg/errors"
)

type DuckDBSchemaCreator struct {
	schemaNameCache *sync.Map
}

func NewDuckDBSchemaCreator() *DuckDBSchemaCreator {
	return &DuckDBSchemaCreator{
		schemaNameCache: &sync.Map{},
	}
}

type queryRunner interface {
	RunQueryWithoutResult(ctx context.Context, query *query.Query) error
}

func (sc *DuckDBSchemaCreator) CreateSchemaIfNotExist(ctx context.Context, qr queryRunner, asset *pipeline.Asset) error {
	return sc.CreateSchemaIfNotExistWithSetup(ctx, qr, asset, "")
}

// CreateSchemaIfNotExistWithSetup runs setup statements (such as ATTACH) before
// CREATE SCHEMA in the same script, because each query runs on a fresh session.
func (sc *DuckDBSchemaCreator) CreateSchemaIfNotExistWithSetup(ctx context.Context, qr queryRunner, asset *pipeline.Asset, setup string) error {
	// Three-part DuckDB names are `catalog.schema.table` (attached databases).
	// Qualify the schema with the catalog so it is created in the named catalog,
	// and keep the qualifier in the cache key so the same schema name in two
	// catalogs is not deduped into a single creation.
	schemaName, ok := tablename.SchemaToCreate(asset.Name, strings.ToLower)
	if !ok {
		return nil
	}
	// Asset-defined setup (e.g. ATTACH 'a.duckdb' AS aux) decides which database a
	// catalog name refers to, so the same schema name under different setups is a
	// different schema and must not share a cache entry.
	setup = strings.TrimSpace(setup)
	cacheKey := schemaName
	if setup != "" {
		cacheKey = schemaName + "\x00" + setup
	}
	if _, exists := sc.schemaNameCache.Load(cacheKey); exists {
		return nil
	}
	createQuery := query.Query{
		Query: "CREATE SCHEMA IF NOT EXISTS " + schemaName,
	}
	if setup != "" {
		createQuery.Query = setup + "\n" + createQuery.Query + ";"
	}
	if err := qr.RunQueryWithoutResult(ctx, &createQuery); err != nil {
		return errors.Wrapf(err, "failed to create or ensure schema: %s", schemaName)
	}
	sc.schemaNameCache.Store(cacheKey, true)

	return nil
}
