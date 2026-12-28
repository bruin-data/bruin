package clickhouse

import (
	"context"
	"time"

	"github.com/bruin-data/bruin/pkg/ansisql"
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
	Render(task *pipeline.Asset, query string) ([]string, error)
	LogIfFullRefreshAndDDL(writer interface{}, asset *pipeline.Asset) error
}

type materializerWithCleanup interface {
	RenderWithCleanup(task *pipeline.Asset, query string) ([]string, []string, error)
}

type ClickHouseClient interface {
	RunQueryWithoutResult(ctx context.Context, query *query.Query) error
	Select(ctx context.Context, query *query.Query) ([][]interface{}, error)
	Ping(ctx context.Context) error
	SelectWithSchema(ctx context.Context, queryObj *query.Query) (*query.QueryResult, error)
}

type devEnv interface {
	Modify(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *query.Query) (*query.Query, error)
	RegisterAssetForSchemaCache(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *query.Query) error
}

type BasicOperator struct {
	connection          config.ConnectionGetter
	extractor           query.QueryExtractor
	materializer        materializer
	materializerFactory func(cluster string) materializer
	devEnv              devEnv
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
	connName, err := p.GetConnectionNameForAsset(t)
	if err != nil {
		return err
	}

	rawConn := o.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	conn, ok := rawConn.(ClickHouseClient)
	if !ok {
		return errors.Errorf("connection '%s' is not a clickhouse connection", connName)
	}

	mat := o.materializer
	if o.materializerFactory != nil {
		cluster := ""
		if clusterConn, ok := rawConn.(interface{ GetCluster() string }); ok {
			cluster = clusterConn.GetCluster()
		}
		mat = o.materializerFactory(cluster)
	}
	writer := ctx.Value(executor.KeyPrinter)
	err = mat.LogIfFullRefreshAndDDL(writer, t)
	if err != nil {
		return err
	}

	q := queries[0]
	insertNames, err := query.CheckByName(ctx, writer, o.extractor, o.devEnv, p, t, connName, q.String())
	if err != nil {
		return err
	}
	rendered := t.WithInsertColumns(insertNames)
	var materializedQueries, cleanupQueries []string
	if cleanupMaterializer, ok := mat.(materializerWithCleanup); ok {
		materializedQueries, cleanupQueries, err = cleanupMaterializer.RenderWithCleanup(rendered, q.String())
	} else {
		materializedQueries, err = mat.Render(rendered, q.String())
	}
	if err != nil {
		return err
	}

	if t.Materialization.Strategy == pipeline.MaterializationStrategyTimeInterval {
		materializedQueries, err = extractor.ReextractQueriesFromSlice(materializedQueries)
		if err != nil {
			return err
		}
	}

	if err := query.AddNewColumns(ctx, o.devEnv, p, t, connName, conn.RunQueryWithoutResult); err != nil {
		return err
	}

	var lastQuery *query.Query
	for _, queryString := range materializedQueries {
		q := &query.Query{Query: queryString}
		if o.devEnv != nil {
			q, err = o.devEnv.Modify(ctx, p, t, q)
			if err != nil {
				return o.cleanupAfterFailure(ctx, p, t, conn, writer, cleanupQueries, err)
			}
		}

		ansisql.LogQueryIfVerbose(ctx, writer, q.Query)

		err = conn.RunQueryWithoutResult(ctx, q)
		if err != nil {
			return o.cleanupAfterFailure(ctx, p, t, conn, writer, cleanupQueries, err)
		}
		lastQuery = q
	}

	if o.devEnv == nil {
		return nil
	}

	if lastQuery == nil {
		return nil
	}

	err = o.devEnv.RegisterAssetForSchemaCache(ctx, p, t, lastQuery)
	if err != nil {
		return errors.Wrap(err, "cannot register asset for schema cache")
	}

	return nil
}

func (o BasicOperator) cleanupAfterFailure(
	ctx context.Context,
	p *pipeline.Pipeline,
	t *pipeline.Asset,
	conn ClickHouseClient,
	writer interface{},
	cleanupQueries []string,
	originalErr error,
) error {
	if len(cleanupQueries) == 0 {
		return originalErr
	}

	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()

	for _, queryString := range cleanupQueries {
		cleanupQuery := &query.Query{Query: queryString}
		if o.devEnv != nil {
			var err error
			cleanupQuery, err = o.devEnv.Modify(cleanupCtx, p, t, cleanupQuery)
			if err != nil {
				return errors.Wrapf(originalErr, "failed to prepare cleanup query after ClickHouse query failure: %v", err)
			}
		}

		ansisql.LogQueryIfVerbose(cleanupCtx, writer, cleanupQuery.Query)
		if err := conn.RunQueryWithoutResult(cleanupCtx, cleanupQuery); err != nil {
			return errors.Wrapf(originalErr, "failed to clean up after ClickHouse query failure: %v", err)
		}
	}

	return originalErr
}

func NewBasicOperator(conn config.ConnectionGetter, extractor query.QueryExtractor, fullRefresh bool, hoister pipeline.DeclareHoister, parser *sqlparser.SQLParser) *BasicOperator {
	return &BasicOperator{
		connection: conn,
		extractor:  extractor,
		materializerFactory: func(cluster string) materializer {
			return pipeline.HookWrapperMaterializerList{
				Mat:     NewMaterializer(fullRefresh, cluster),
				Hoister: hoister,
			}
		},
		devEnv: &devenv.DevEnvQueryModifier{
			Dialect: "clickhouse",
			Conn:    conn,
			Parser:  parser,
		},
	}
}
