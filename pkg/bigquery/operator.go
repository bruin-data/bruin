package bigquery

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/devenv"
	"github.com/bruin-data/bruin/pkg/executor"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
)

const CharacterLimit = 10000

type materializer interface {
	Render(task *pipeline.Asset, query string) (string, error)
	IsFullRefresh() bool
	LogIfFullRefreshAndDDL(writer interface{}, asset *pipeline.Asset) error
}

type devEnv interface {
	Modify(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *query.Query) (*query.Query, error)
	RegisterAssetForSchemaCache(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *query.Query) error
}

type queryLimitChecker interface {
	CheckQueryLimits(ctx context.Context, q *query.Query) error
}

// rebuilder rebuilds a table through a staging table, to give its columns types ALTER doesn't make.
type rebuilder interface {
	RebuildStaging(ctx context.Context, table, staging string, changes []byname.TypeChange) error
	SwapRebuildStaging(ctx context.Context, table, staging string) error
	DropRebuildStaging(ctx context.Context, staging string) error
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
			Dialect: "bigquery",
			Conn:    conn,
			Parser:  parser,
		},
	}
}

func (o BasicOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	return o.RunTask(ctx, ti.GetPipeline(), ti.GetAsset())
}

func (o BasicOperator) RunTask(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) error {
	ctx = query.WithQueryType(ctx, query.QueryTypeMain)
	ctx = WithJobOptions(ctx, t.BigQuery)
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

	connName, err := p.GetConnectionNameForAsset(t)
	if err != nil {
		return err
	}

	rawConn := o.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	conn, ok := rawConn.(DB)
	if !ok {
		return errors.Errorf("connection '%s' is not a bigquery connection", connName)
	}

	renderAsset := t
	if preparer, ok := conn.(interface {
		PrepareAssetForRender(asset *pipeline.Asset) *pipeline.Asset
	}); ok {
		renderAsset = preparer.PrepareAssetForRender(t)
	}
	if renderAsset.Materialization.IsIceberg() && renderAsset.BigQuery.StorageURI == "" {
		return errors.Errorf("asset '%s' is an Iceberg table but has no storage URI, set bigquery.storage_uri on the asset or storage_uri on the '%s' connection", t.Name, connName)
	}

	writer := ctx.Value(executor.KeyPrinter)
	insertNames, err := query.CheckByName(ctx, writer, o.extractor, o.devEnv, p, t, connName, q.String())
	if err != nil {
		return err
	}
	// the query with the values a type change converts, as the table takes them
	source := ConvertQuery(q.String(), byname.ValueConversions(byname.CacheFromContext(ctx), connName, t))
	rebuild := byname.RebuildChanges(byname.CacheFromContext(ctx), connName, t)
	var rb rebuilder
	var rebuilt, staging string
	if len(rebuild) > 0 && !t.FullRefreshEnabled(o.materializer.IsFullRefresh()) {
		if rb, ok = conn.(rebuilder); !ok {
			return errors.Errorf("connection '%s' can't rebuild a table to change its column types", connName)
		}
		// the insert writes the staging table, which then replaces the table
		if rebuilt, err = query.DevTable(ctx, o.devEnv, p, t); err != nil {
			return err
		}
		staging = RebuildStaging(rebuilt)
		staged := *renderAsset
		staged.Name = staging
		renderAsset = &staged
	}
	materialized, err := o.materializer.Render(renderAsset.WithInsertColumns(insertNames), source)
	if err != nil {
		return err
	}
	err = o.materializer.LogIfFullRefreshAndDDL(writer, t)
	if err != nil {
		return err
	}
	plain := q.String()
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

	queryToRun := q
	if o.devEnv != nil {
		queryToRun, err = o.devEnv.Modify(ctx, p, t, q)
		if err != nil {
			return err
		}
	}

	annotatedQuery, err := ansisql.AddAnnotationComment(ctx, queryToRun, t.Name, "main", p.Name)
	if err != nil {
		return err
	}

	if checker, ok := conn.(queryLimitChecker); ok {
		limited := annotatedQuery
		adds, _ := byname.AddColumns(byname.CacheFromContext(ctx), connName, t)
		if len(adds) > 0 || staging != "" {
			// the insert names columns the table gets just before it: estimate the query it reads now, and the
			// whole statement (a merge also reads the table) when it runs, after the ALTER
			if limited, err = o.plainQuery(ctx, p, t, plain); err != nil {
				return err
			}
		}
		if err := checker.CheckQueryLimits(ctx, limited); err != nil {
			return err
		}
		if len(adds) == 0 && staging == "" {
			ctx = context.WithValue(ctx, queryLimitsCheckedContextKey{}, true)
		}
	}

	if t.Materialization.Type != pipeline.MaterializationTypeNone {
		if err := conn.CreateDataSetIfNotExist(t, ctx); err != nil {
			return err
		}
	}

	if t.FullRefreshEnabled(o.materializer.IsFullRefresh()) {
		err = conn.DropTableOnMismatch(ctx, t.Name, t)
		if err != nil {
			return errors.Wrapf(err, "failed to check for mismatches for table '%s'", t.Name)
		}
	} else if t.Materialization.IsIceberg() && t.Materialization.Type == pipeline.MaterializationTypeTable {
		// BigQuery can't turn a regular table into an Iceberg table in place.
		if err := conn.EnsureIcebergTable(ctx, t.Name, t); err != nil {
			return err
		}
	}

	// Print SQL query in verbose mode
	if verbose := ctx.Value(executor.KeyVerbose); verbose != nil && verbose.(bool) {
		if w, ok := writer.(io.Writer); ok {
			queryPreview := strings.TrimSpace(annotatedQuery.Query)
			if len(queryPreview) > CharacterLimit {
				queryPreview = queryPreview[:CharacterLimit] + "\n... (truncated)"
			}
			fmt.Fprintf(w, "Executing SQL query:\n%s\n\n", queryPreview)
		}
	}

	if err := query.EvolveTable(ctx, o.devEnv, p, t, connName, conn.RunQueryWithoutResult); err != nil {
		return err
	}
	if staging != "" {
		if err := rb.RebuildStaging(ctx, rebuilt, staging, rebuild); err != nil {
			return err
		}
	}
	err = conn.RunQueryWithoutResult(ctx, annotatedQuery)
	if err != nil {
		if staging != "" {
			_ = rb.DropRebuildStaging(ctx, staging) // the table is unchanged
		}
		return err
	}
	if staging != "" {
		if err := rb.SwapRebuildStaging(ctx, rebuilt, staging); err != nil {
			_ = rb.DropRebuildStaging(ctx, staging) // the table is unchanged, without the run's rows
			return err
		}
	}

	if o.devEnv != nil {
		err = o.devEnv.RegisterAssetForSchemaCache(ctx, p, t, queryToRun)
		if err != nil {
			return errors.Wrap(err, "cannot register asset for schema cache")
		}
	}

	return nil
}

// plainQuery is the asset's query as the run reads it, without the insert: dev names and the annotation comment.
func (o BasicOperator) plainQuery(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset, raw string) (*query.Query, error) {
	q := &query.Query{Query: raw}
	if o.devEnv != nil {
		var err error
		if q, err = o.devEnv.Modify(ctx, p, t, q); err != nil {
			return nil, err
		}
	}
	return ansisql.AddAnnotationComment(ctx, q, t.Name, "main", p.Name)
}

// WithIcebergSettings fills in the storage URI from the connection's prefix when the asset doesn't set one.
// It becomes <prefix>/<dataset>/<table>, so every table has its own folder.
func WithIcebergSettings(asset *pipeline.Asset, storageURIPrefix string) *pipeline.Asset {
	if !asset.Materialization.IsIceberg() {
		return asset
	}

	withSettings := *asset
	storageURIPrefix = strings.TrimSuffix(storageURIPrefix, "/")
	if withSettings.BigQuery.StorageURI == "" && storageURIPrefix != "" {
		nameParts := strings.Split(asset.Name, ".")
		if len(nameParts) > 2 {
			nameParts = nameParts[len(nameParts)-2:]
		}
		withSettings.BigQuery.StorageURI = storageURIPrefix + "/" + strings.Join(nameParts, "/")
	}
	return &withSettings
}

type checkRunner interface {
	Check(ctx context.Context, ti *scheduler.ColumnCheckInstance) error
}

type ColumnCheckOperator struct {
	checkRunners map[string]checkRunner
}

func NewColumnCheckOperator(manager config.ConnectionGetter) (*ColumnCheckOperator, error) {
	return &ColumnCheckOperator{
		checkRunners: map[string]checkRunner{
			"not_null":        ansisql.NewNotNullCheck(manager),
			"unique":          ansisql.NewUniqueCheck(manager),
			"relationships":   ansisql.NewRelationshipsCheck(manager, ansisql.QuoteIdentifierWithBackticks),
			"positive":        ansisql.NewPositiveCheck(manager),
			"non_negative":    ansisql.NewNonNegativeCheck(manager),
			"negative":        ansisql.NewNegativeCheck(manager),
			"min":             ansisql.NewMinCheck(manager),
			"max":             ansisql.NewMaxCheck(manager),
			"accepted_values": &AcceptedValuesCheck{conn: manager},
			"pattern":         &PatternCheck{conn: manager},
		},
	}, nil
}

func (o ColumnCheckOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	ctx = query.WithQueryType(ctx, query.QueryTypeColumn)
	test, ok := ti.(*scheduler.ColumnCheckInstance)
	if !ok {
		return errors.New("cannot run a non-column check instance")
	}

	executor, ok := o.checkRunners[test.Check.Name]
	if !ok {
		return errors.New("there is no executor configured for the check type, check cannot be run: " + test.Check.Name)
	}

	return executor.Check(ctx, test)
}

type MetadataPushOperator struct {
	connection config.ConnectionGetter
}

func NewMetadataPushOperator(conn config.ConnectionGetter) *MetadataPushOperator {
	return &MetadataPushOperator{
		connection: conn,
	}
}

func (o *MetadataPushOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	connName, err := ti.GetPipeline().GetConnectionNameForAsset(ti.GetAsset())
	if err != nil {
		return err
	}

	rawConn := o.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	client, ok := rawConn.(DB)
	if !ok {
		return errors.Errorf("connection '%s' is not a bigquery connection", connName)
	}

	writer := ctx.Value(executor.KeyPrinter).(io.Writer)
	if writer == nil {
		return errors.New("no writer found in context, please create an issue for this: https://github.com/bruin-data/bruin/issues")
	}

	err = client.UpdateTableMetadataIfNotExist(ctx, ti.GetAsset())
	if err != nil {
		var noMetadata NoMetadataUpdatedError
		if errors.As(err, &noMetadata) {
			_, _ = writer.Write([]byte("No metadata found to be pushed to BigQuery, skipping...\n"))
			return nil
		}

		return err
	}

	return nil
}

type QuerySensor struct {
	connection config.ConnectionGetter
	extractor  query.QueryExtractor
	sensorMode string
}

func NewQuerySensor(conn config.ConnectionGetter, extractor query.QueryExtractor, sensorMode string) *QuerySensor {
	return &QuerySensor{
		connection: conn,
		extractor:  extractor,
		sensorMode: sensorMode,
	}
}

func (o *QuerySensor) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	return o.RunTask(ctx, ti.GetPipeline(), ti.GetAsset())
}

func (o *QuerySensor) RunTask(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) error {
	ctx = query.WithQueryType(ctx, query.QueryTypeSensor)
	if o.sensorMode == "skip" {
		return nil
	}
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
	connName, err := p.GetConnectionNameForAsset(t)
	if err != nil {
		return err
	}

	rawConn := o.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	conn, ok := rawConn.(DB)
	if !ok {
		return errors.Errorf("connection '%s' is not a bigquery connection", connName)
	}

	printer, printerExists := ctx.Value(executor.KeyPrinter).(io.Writer)
	if printerExists {
		fmt.Fprintln(printer, "Poking:", qry[0].Query)
	}

	sensorTimeout := helpers.GetSensorTimeout(t)
	timeout := time.After(sensorTimeout)
	var lastJobID string
	if checker, ok := conn.(queryLimitChecker); ok {
		if err := checker.CheckQueryLimits(ctx, qry[0]); err != nil {
			return err
		}
		ctx = context.WithValue(ctx, queryLimitsCheckedContextKey{}, true)
	}
	sinkCtx := query.WithQueryIDSink(ctx, &lastJobID)
	transientErrors := 0
	for {
		select {
		case <-timeout:
			query.LogQueryID(ctx, "BigQuery", lastJobID)
			return &helpers.SensorTimeoutError{Timeout: sensorTimeout}
		default:
			res, err := conn.Select(sinkCtx, qry[0])
			if err != nil {
				query.LogQueryID(ctx, "BigQuery", lastJobID)
				transientErrors++
				if stop := pokeAgainAfter(ctx, err, o.sensorMode, t, transientErrors, timeout, sensorTimeout); stop != nil {
					return stop
				}
				continue
			}
			transientErrors = 0
			intRes, err := helpers.CastResultToInteger(res, true)
			if err != nil {
				return errors.Wrap(err, "failed to parse query sensor result")
			}

			if intRes > 0 {
				query.LogQueryID(ctx, "BigQuery", lastJobID)
				return nil
			}
			if o.sensorMode == "once" || o.sensorMode == "" {
				query.LogQueryID(ctx, "BigQuery", lastJobID)
				return errors.New("Sensor didn't return the expected result")
			}

			pokeInterval := helpers.GetPokeInterval(ctx, t)
			time.Sleep(time.Duration(pokeInterval) * time.Second)
			if printerExists {
				fmt.Fprintln(printer, "Info: Sensor didn't return the expected result, waiting for", pokeInterval, "seconds")
			}
		}
	}
}

// maxTransientPollRetries is how many times in a row a sensor polls again after a transient
// BigQuery error. A query that keeps failing this way isn't a passing glitch, so the sensor fails
// rather than polling until its timeout; a successful poll starts the count over.
const maxTransientPollRetries = 10

// pokeAgainAfter decides whether a waiting sensor polls again after its query failed with err,
// the inARow-th failure in a row, and waits the poke interval if so. A transient BigQuery error,
// such as a job that failed inside BigQuery, says nothing about the data the sensor waits for;
// failing the sensor would throw away the time it already waited. It returns nil to poll again,
// and otherwise the error to fail the sensor with: err itself, or the sensor's timeout or the
// task's cancellation if either cuts the wait short.
func pokeAgainAfter(ctx context.Context, err error, sensorMode string, t *pipeline.Asset, inARow int, timeout <-chan time.Time, sensorTimeout time.Duration) error {
	if sensorMode == "once" || sensorMode == "" || ctx.Err() != nil || !isTransient(err) {
		return err
	}
	printer, hasPrinter := ctx.Value(executor.KeyPrinter).(io.Writer)
	if inARow > maxTransientPollRetries {
		if hasPrinter {
			fmt.Fprintln(printer, "Info: Sensor query failed with a transient BigQuery error", inARow, "times in a row, giving up")
		}
		return err
	}
	pokeInterval := helpers.GetPokeInterval(ctx, t)
	if hasPrinter {
		fmt.Fprintf(printer, "Info: Sensor query failed with a transient BigQuery error, trying again in %d seconds (retry %d of %d): %v\n",
			pokeInterval, inARow, maxTransientPollRetries, err)
	}
	wait := time.NewTimer(time.Duration(pokeInterval) * time.Second)
	defer wait.Stop()
	select {
	case <-wait.C:
		return nil
	case <-timeout:
		return &helpers.SensorTimeoutError{Timeout: sensorTimeout}
	case <-ctx.Done():
		return ctx.Err()
	}
}

type TableSensor struct {
	connection config.ConnectionGetter
	sensorMode string
	extractor  query.QueryExtractor
}

func NewTableSensor(conn config.ConnectionGetter, sensorMode string, extractor query.QueryExtractor) *TableSensor {
	return &TableSensor{
		connection: conn,
		sensorMode: sensorMode,
		extractor:  extractor,
	}
}

func (ts *TableSensor) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	return ts.RunTask(ctx, ti.GetPipeline(), ti.GetAsset())
}

func (ts *TableSensor) RunTask(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) error {
	ctx = query.WithQueryType(ctx, query.QueryTypeSensor)
	if ts.sensorMode == "skip" {
		return nil
	}
	tableName, ok := t.Parameters.GetString("table")
	if !ok {
		return errors.New("table sensor requires a parameter named 'table'")
	}

	connName, err := p.GetConnectionNameForAsset(t)
	if err != nil {
		return err
	}

	rawConn := ts.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	conn, ok := rawConn.(DB)
	if !ok {
		return errors.Errorf("connection '%s' is not a bigquery connection", connName)
	}

	qq, err := conn.BuildTableExistsQuery(tableName)
	if err != nil {
		return err
	}
	extractedQueries, err := ts.extractor.ExtractQueriesFromString(qq)
	if err != nil {
		return err
	}
	extractedQuery := extractedQueries[0]
	printer, printerExists := ctx.Value(executor.KeyPrinter).(io.Writer)
	if printerExists {
		fmt.Fprintln(printer, "Poking:", tableName)
	}

	sensorTimeout := helpers.GetSensorTimeout(t)
	timeout := time.After(sensorTimeout)
	var lastJobID string
	if checker, ok := conn.(queryLimitChecker); ok {
		if err := checker.CheckQueryLimits(ctx, extractedQuery); err != nil {
			return err
		}
		ctx = context.WithValue(ctx, queryLimitsCheckedContextKey{}, true)
	}
	sinkCtx := query.WithQueryIDSink(ctx, &lastJobID)
	transientErrors := 0
	for {
		select {
		case <-timeout:
			query.LogQueryID(ctx, "BigQuery", lastJobID)
			return &helpers.SensorTimeoutError{Timeout: sensorTimeout}
		default:
			res, err := conn.Select(sinkCtx, extractedQuery)
			if err != nil {
				query.LogQueryID(ctx, "BigQuery", lastJobID)
				transientErrors++
				if stop := pokeAgainAfter(ctx, err, ts.sensorMode, t, transientErrors, timeout, sensorTimeout); stop != nil {
					return stop
				}
				continue
			}
			transientErrors = 0
			intRes, err := helpers.CastResultToInteger(res, true)
			if err != nil {
				return errors.Wrap(err, "failed to parse query sensor result")
			}

			if intRes > 0 {
				query.LogQueryID(ctx, "BigQuery", lastJobID)
				return nil
			}
			if ts.sensorMode == "once" || ts.sensorMode == "" {
				query.LogQueryID(ctx, "BigQuery", lastJobID)
				return errors.New("Sensor didn't return the expected result")
			}

			pokeInterval := helpers.GetPokeInterval(ctx, t)
			time.Sleep(time.Duration(pokeInterval) * time.Second)
			if printerExists {
				fmt.Fprintln(printer, "Info: Sensor didn't return the expected result, waiting for", pokeInterval, "seconds")
			}
		}
	}
}
