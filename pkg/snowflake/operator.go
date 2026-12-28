package snowflake

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/devenv"
	"github.com/bruin-data/bruin/pkg/executor"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scd2migration"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
	"github.com/snowflakedb/gosnowflake/v2"
)

type warehouseConnectionGetter interface {
	GetSfConnectionWithWarehouse(name, warehouse string) (SfClient, error)
}

type materializer interface {
	Render(task *pipeline.Asset, query string) (string, error)
	IsFullRefresh() bool
	LogIfFullRefreshAndDDL(writer interface{}, asset *pipeline.Asset) error
}

type SfClient interface {
	RunQueryWithoutResult(ctx context.Context, query *query.Query) error
	Select(ctx context.Context, query *query.Query) ([][]interface{}, error)
	Ping(ctx context.Context) error
	SelectWithSchema(ctx context.Context, queryObj *query.Query) (*query.QueryResult, error)
	CreateSchemaIfNotExist(ctx context.Context, asset *pipeline.Asset) error
	PushColumnDescriptions(ctx context.Context, asset *pipeline.Asset) error
	RecreateTableOnMaterializationTypeMismatch(ctx context.Context, asset *pipeline.Asset) error
	EnsureIcebergTable(ctx context.Context, asset *pipeline.Asset) error
	SelectOnlyLastResult(ctx context.Context, query *query.Query) ([][]interface{}, error)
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
			Dialect: "snowflake",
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

	// Set the tag before any query runs so setup queries are attributed to the asset too.
	ctx, err = WithAssetQueryTag(ctx, p, t)
	if err != nil {
		return err
	}

	q := queries[0]
	connName, err := p.GetConnectionNameForAsset(t)
	if err != nil {
		return err
	}
	writer := ctx.Value(executor.KeyPrinter)
	insertNames, err := query.CheckByName(ctx, writer, o.extractor, o.devEnv, p, t, connName, q.String())
	if err != nil {
		return err
	}
	materialized, err := o.materializer.Render(t.WithInsertColumns(insertNames), q.String())
	if err != nil {
		return err
	}
	err = o.materializer.LogIfFullRefreshAndDDL(writer, t)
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

	rawConn := o.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	conn, ok := rawConn.(SfClient)
	if !ok {
		return errors.Errorf("connection '%s' is not a snowflake connection", connName)
	}

	if warehouse := resolveWarehouse(t); warehouse != "" {
		conn = o.connectionForWarehouse(ctx, ctx.Value(executor.KeyPrinter), conn, connName, warehouse)
	}

	if t.Materialization.Type != pipeline.MaterializationTypeNone {
		err = conn.CreateSchemaIfNotExist(ctx, t)
		if err != nil {
			return err
		}
	}

	fullRefresh := t.FullRefreshEnabled(o.materializer.IsFullRefresh())
	if fullRefresh {
		err = conn.RecreateTableOnMaterializationTypeMismatch(ctx, t)
		if err != nil {
			return err
		}
	} else if t.Materialization.IsIceberg() && t.Materialization.Type == pipeline.MaterializationTypeTable {
		// Snowflake can't turn a regular table into an Iceberg table in place.
		err = conn.EnsureIcebergTable(ctx, t)
		if err != nil {
			return err
		}
	}

	// The migration converts legacy validity columns to TIMESTAMP_TZ, which Iceberg tables don't support.
	if t.Materialization.IsSCD2() && !fullRefresh && !t.Materialization.IsIceberg() {
		if err = scd2migration.Snowflake(ctx, conn, t.Name); err != nil {
			return err
		}
	}

	if err := query.AddNewColumns(ctx, o.devEnv, p, t, connName, conn.RunQueryWithoutResult); err != nil {
		return err
	}
	if o.devEnv == nil {
		ansisql.LogQueryIfVerbose(ctx, writer, q.Query)
		return conn.RunQueryWithoutResult(ctx, q)
	}

	q, err = o.devEnv.Modify(ctx, p, t, q)
	if err != nil {
		return err
	}

	ansisql.LogQueryIfVerbose(ctx, writer, q.Query)

	err = conn.RunQueryWithoutResult(ctx, q)
	if err != nil {
		return err
	}

	err = o.devEnv.RegisterAssetForSchemaCache(ctx, p, t, q)
	if err != nil {
		return errors.Wrap(err, "cannot register asset for schema cache")
	}

	return nil
}

// WithAssetQueryTag returns ctx with the Snowflake QUERY_TAG for the asset's queries, if any.
func WithAssetQueryTag(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) (context.Context, error) {
	tagFields := map[string]interface{}{
		"asset":    t.Name,
		"type":     "main",
		"pipeline": p.Name,
	}
	for k, v := range t.Meta {
		tagFields[k] = v
	}
	if len(t.Tags) > 0 {
		tagFields["tags"] = t.Tags
	}
	if customTag := strings.TrimSpace(t.Snowflake.QueryTag); customTag != "" {
		tagFields["query_tag"] = customTag
	}
	queryTag, err := ansisql.BuildAnnotationJSON(ctx, tagFields)
	if err != nil {
		return ctx, errors.Wrap(err, "failed to build annotation query tag")
	}
	if queryTag == "" {
		queryTag = strings.TrimSpace(t.Snowflake.QueryTag)
	}
	queryTag = FitQueryTag(queryTag)
	if queryTag == "" {
		return ctx, nil
	}
	return gosnowflake.WithQueryTag(ctx, queryTag), nil
}

// QueryTagOperator sets the asset's QUERY_TAG before running inner, so queries a wrapper sends
// before the asset runs, such as autocreate's table lookup, are attributed to the asset too.
type QueryTagOperator struct {
	inner executor.Operator
}

func NewQueryTagOperator(inner executor.Operator) *QueryTagOperator {
	return &QueryTagOperator{inner: inner}
}

func (o *QueryTagOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	ctx, err := WithAssetQueryTag(ctx, ti.GetPipeline(), ti.GetAsset())
	if err != nil {
		return err
	}
	return o.inner.Run(ctx, ti)
}

// connectionForWarehouse returns a Snowflake client bound to the overridden
// warehouse. If the connection getter can't provide one, or the overridden
// client can't run a query (e.g. the warehouse is inaccessible or the account
// can't resume it), it logs a warning and falls back to the default client.
func (o BasicOperator) connectionForWarehouse(ctx context.Context, writer interface{}, fallback SfClient, connName, warehouse string) SfClient {
	getter, ok := o.connection.(warehouseConnectionGetter)
	if !ok {
		return fallback
	}

	overridden, err := getter.GetSfConnectionWithWarehouse(connName, warehouse)
	if err != nil {
		logWarehouseFallback(writer, warehouse, err)
		return fallback
	}

	if err := overridden.Ping(ctx); err != nil {
		logWarehouseFallback(writer, warehouse, err)
		return fallback
	}

	return overridden
}

func logWarehouseFallback(writer interface{}, warehouse string, err error) {
	w, ok := writer.(io.Writer)
	if !ok || w == nil {
		return
	}
	_, _ = fmt.Fprintf(w, "warning: could not use warehouse override '%s', falling back to the connection's default warehouse: %v\n", warehouse, err)
}

func NewColumnCheckOperator(manager config.ConnectionGetter) *ansisql.ColumnCheckOperator {
	return ansisql.NewColumnCheckOperator(map[string]ansisql.CheckRunner{
		"not_null":        ansisql.NewNotNullCheck(manager),
		"unique":          ansisql.NewUniqueCheck(manager),
		"relationships":   ansisql.NewRelationshipsCheck(manager, ansisql.QuoteIdentifierWithDoubleQuotesWhenNeeded),
		"positive":        ansisql.NewPositiveCheck(manager),
		"non_negative":    ansisql.NewNonNegativeCheck(manager),
		"negative":        ansisql.NewNegativeCheck(manager),
		"min":             ansisql.NewMinCheck(manager),
		"max":             ansisql.NewMaxCheck(manager),
		"accepted_values": &AcceptedValuesCheck{conn: manager},
		"pattern":         &PatternCheck{conn: manager},
	})
}

type QuerySensor struct {
	connection     config.ConnectionGetter
	extractor      query.QueryExtractor
	secondsToSleep int64
}

func NewQuerySensor(conn config.ConnectionGetter, extractor query.QueryExtractor, secondsToSleep int64) *QuerySensor {
	return &QuerySensor{
		connection:     conn,
		extractor:      extractor,
		secondsToSleep: secondsToSleep,
	}
}

func (o *QuerySensor) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	return o.RunTask(ctx, ti.GetPipeline(), ti.GetAsset())
}

func (o *QuerySensor) RunTask(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) error {
	qq, ok := t.Parameters.GetString("query")
	if !ok {
		return errors.New("query sensor requires a parameter named 'query'")
	}
	extractor, err := o.extractor.CloneForAsset(ctx, p, t)
	if err != nil {
		return errors.Wrapf(err, "failed to clone extractor for asset %s", t.Name)
	}
	qry, err := extractor.ExtractQueriesFromString(qq)
	if err != nil {
		return errors.Wrap(err, "failed to render query sensor query")
	}
	if len(qry) == 0 {
		return errors.New("no queries extracted from query sensor query")
	}
	sensorQuery, err := ansisql.AddSensorAnnotationComment(ctx, qry[0], t.Name, "query", p.Name)
	if err != nil {
		return errors.Wrap(err, "failed to add query sensor annotation comment")
	}

	connName, err := p.GetConnectionNameForAsset(t)
	if err != nil {
		return err
	}

	rawConn := o.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	conn, ok := rawConn.(SfClient)
	if !ok {
		return errors.Errorf("connection '%s' is not a snowflake connection", connName)
	}

	sensorTimeout := helpers.GetSensorTimeout(t)
	timeout := time.After(sensorTimeout)
	for {
		select {
		case <-timeout:
			return &helpers.SensorTimeoutError{Timeout: sensorTimeout}
		default:
			res, err := conn.SelectOnlyLastResult(ctx, sensorQuery)
			if err != nil {
				return err
			}

			intRes, err := helpers.CastResultToInteger(res, true)
			if err != nil {
				return errors.Wrap(err, "failed to parse query sensor result")
			}

			if intRes > 0 {
				return nil
			}

			time.Sleep(time.Duration(o.secondsToSleep) * time.Second)
		}
	}
}

type MetadataOperator struct {
	connection config.ConnectionGetter
}

func NewMetadataPushOperator(conn config.ConnectionGetter) *MetadataOperator {
	return &MetadataOperator{
		connection: conn,
	}
}

func (o *MetadataOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	connName, err := ti.GetPipeline().GetConnectionNameForAsset(ti.GetAsset())
	if err != nil {
		return err
	}

	rawConn := o.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	client, ok := rawConn.(SfClient)
	if !ok {
		return errors.Errorf("connection '%s' is not a snowflake connection", connName)
	}

	writer := ctx.Value(executor.KeyPrinter).(io.Writer)
	if writer == nil {
		return errors.New("no writer found in context, please create an issue for this: https://github.com/bruin-data/bruin/issues")
	}

	// Skip metadata push for views
	if ti.GetAsset().Materialization.Type == pipeline.MaterializationTypeView {
		_, _ = writer.Write([]byte("\"Skipping metadata update: Column comments are not supported for Views.\n"))
		return nil
	}

	err = client.PushColumnDescriptions(ctx, ti.GetAsset())
	if err != nil {
		_, _ = writer.Write([]byte("Failed to push metadata to Snowflake, skipping...\n"))
		return err
	}

	return nil
}
