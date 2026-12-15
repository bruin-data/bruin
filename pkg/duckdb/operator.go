package duck

import (
	"context"
	"io"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/devenv"
	"github.com/bruin-data/bruin/pkg/executor"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
)

type materializer interface {
	Render(task *pipeline.Asset, query string) (string, error)
	LogIfFullRefreshAndDDL(writer interface{}, asset *pipeline.Asset) error
}

type DuckDBClient interface {
	RunQueryWithoutResult(ctx context.Context, query *query.Query) error
	Select(ctx context.Context, query *query.Query) ([][]interface{}, error)
	SelectWithSchema(ctx context.Context, queryObj *query.Query) (*query.QueryResult, error)
	CreateSchemaIfNotExist(ctx context.Context, asset *pipeline.Asset) error
	Close()
}

type devEnv interface {
	Modify(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *query.Query) (*query.Query, error)
	RegisterAssetForSchemaCache(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *query.Query) error
}

type BasicOperator struct {
	connection   config.ConnectionGetter
	extractor    query.QueryExtractor
	materializer materializer
	devEnv       devEnv
}

func NewBasicOperator(conn config.ConnectionGetter, extractor query.QueryExtractor, materializer materializer, parser *sqlparser.SQLParser) *BasicOperator {
	return &BasicOperator{
		connection:   conn,
		extractor:    extractor,
		materializer: materializer,
		devEnv: &devenv.DevEnvQueryModifier{
			Dialect: "duckdb",
			Conn:    conn,
			Parser:  parser,
		},
	}
}

func (o BasicOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	return o.RunTask(ctx, ti.GetPipeline(), ti.GetAsset())
}

func (o BasicOperator) RunTask(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) error {
	extractor, err := o.extractor.CloneForAsset(ctx, p, t)
	if err != nil {
		return errors.Wrapf(err, "failed to clone extractor for asset %s", t.Name)
	}
	queries, err := extractor.ExtractQueriesFromString(t.ExecutableFile.Content)
	if err != nil {
		return errors.Wrap(err, "cannot extract queries from the task file")
	}

	if len(queries) == 0 {
		return nil
	}

	if len(queries) > 1 && t.Materialization.Type != pipeline.MaterializationTypeNone {
		return errors.New("cannot enable materialization for tasks with multiple queries")
	}

	q := queries[0]
	writer := ctx.Value(executor.KeyPrinter)
	err = o.materializer.LogIfFullRefreshAndDDL(writer, t)
	if err != nil {
		return err
	}
	rawQuery := q.String()
	connName, err := p.GetConnectionNameForAsset(t)
	if err != nil {
		return err
	}
	insertNames, err := o.checkByName(ctx, writer, p, t, connName, rawQuery)
	if err != nil {
		return err
	}
	materialized, err := o.materializer.Render(t.WithInsertColumns(insertNames), rawQuery)
	if err != nil {
		return err
	}

	q.Query = materialized
	if t.Materialization.Strategy == pipeline.MaterializationStrategyTimeInterval {
		renderedQueries, err := extractor.ExtractQueriesFromString(materialized)
		if err != nil {
			return errors.Wrap(err, "cannot re-extract/render materialized query for time_interval strategy")
		}

		if len(renderedQueries) == 0 {
			return errors.New("rendered queries unexpectedly empty")
		}

		q.Query = renderedQueries[0].Query
	}

	materializedQueries := []string{q.Query}

	rawConn := o.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	conn, ok := rawConn.(DuckDBClient)
	if !ok {
		return errors.Errorf("connection '%s' is not a duckdb connection", connName)
	}

	if q, ok := rawConn.(interface{ HasQuack() bool }); ok && q.HasQuack() {
		return errors.Errorf("connection '%s' uses quack: true, which supports ingestr assets and quality checks but not duckdb.sql assets yet", connName)
	}

	createsRelation := CreatesRelation(t)
	if createsRelation {
		err = conn.CreateSchemaIfNotExist(ctx, t)
		if err != nil {
			return err
		}
	}

	defer conn.Close()

	var lastQuery *query.Query
	for _, queryString := range materializedQueries {
		queryObj := &query.Query{Query: queryString}

		if o.devEnv != nil {
			queryObj, err = o.devEnv.Modify(ctx, p, t, queryObj)
			if err != nil {
				return err
			}
		}

		ansisql.LogQueryIfVerbose(ctx, writer, queryObj.Query)

		err = conn.RunQueryWithoutResult(ctx, queryObj)
		if err != nil {
			return err
		}
		lastQuery = queryObj
	}

	if o.devEnv == nil {
		return nil
	}

	// A plain external export only writes files; registering it would point
	// development-environment lookups at a table that does not exist.
	if lastQuery == nil || (t.Materialization.Type == pipeline.MaterializationTypeExternal && !createsRelation) {
		return nil
	}

	err = o.devEnv.RegisterAssetForSchemaCache(ctx, p, t, lastQuery)
	if err != nil {
		return errors.Wrap(err, "cannot register asset for schema cache")
	}

	return nil
}

// checkByName is the by-name check (4d) on the query as the run executes it, with a dev run's table names.
// It returns the names to insert by, or nil to insert by position.
func (o BasicOperator) checkByName(ctx context.Context, writer any, p *pipeline.Pipeline, t *pipeline.Asset, connName, rawQuery string) ([]string, error) {
	devNames := func(ctx context.Context, a *pipeline.Asset, q string) (string, error) {
		if o.devEnv == nil {
			return q, nil
		}
		m, err := o.devEnv.Modify(ctx, p, a, &query.Query{Query: q})
		if err != nil {
			return "", err
		}
		return m.Query, nil
	}
	render := query.AssetRenderer(o.extractor, p)
	up := byname.Upstreams{Pipeline: p, Render: func(ctx context.Context, a *pipeline.Asset) (string, error) {
		q, err := render(ctx, a)
		if err != nil {
			return "", err
		}
		return devNames(ctx, a, q)
	}}
	w, _ := writer.(io.Writer)
	return byname.Check(ctx, w, up, connName, t, func(ctx context.Context) (string, error) { return devNames(ctx, t, rawQuery) })
}

func NewColumnCheckOperator(manager config.ConnectionGetter) *ansisql.ColumnCheckOperator {
	return ansisql.NewColumnCheckOperator(map[string]ansisql.CheckRunner{
		"not_null":        ansisql.NewNotNullCheck(manager),
		"unique":          ansisql.NewUniqueCheck(manager),
		"relationships":   ansisql.NewRelationshipsCheck(manager, ansisql.QuoteIdentifierWithDoubleQuotes),
		"positive":        ansisql.NewPositiveCheck(manager),
		"non_negative":    ansisql.NewNonNegativeCheck(manager),
		"negative":        ansisql.NewNegativeCheck(manager),
		"min":             ansisql.NewMinCheck(manager),
		"max":             ansisql.NewMaxCheck(manager),
		"accepted_values": &AcceptedValuesCheck{conn: manager},
		"pattern":         &PatternCheck{conn: manager},
	})
}
