package athena

import (
	"context"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/autocreate"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/devenv"
	"github.com/bruin-data/bruin/pkg/executor"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
)

type materializer interface {
	Render(task *pipeline.Asset, query, location string) ([]string, error)
	LogIfFullRefreshAndDDL(writer interface{}, asset *pipeline.Asset) error
}

type Client interface {
	RunQueryWithoutResult(ctx context.Context, query *query.Query) error
	Select(ctx context.Context, query *query.Query) ([][]interface{}, error)
	GetResultsLocation() string
	Ping(ctx context.Context) error
	SelectWithSchema(ctx context.Context, queryObject *query.Query) (*query.QueryResult, error)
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
			Dialect: "athena",
			DialectForAsset: func(a *pipeline.Asset) string {
				if IsDuckDBEngine(a) {
					return "duckdb"
				}
				return "athena"
			},
			Conn:   conn,
			Parser: parser,
		},
	}
}

type engineProvider interface {
	GetEngine() string
}

// assetWithEngine returns a shallow copy of asset with Athena.Engine defaulted from connEngine
// when the asset itself does not specify an engine.
func assetWithEngine(asset *pipeline.Asset, connEngine string) *pipeline.Asset {
	if asset == nil || strings.TrimSpace(asset.Athena.Engine) != "" || strings.TrimSpace(connEngine) == "" {
		return asset
	}
	copied := *asset
	copied.Athena.Engine = strings.TrimSpace(connEngine)
	return &copied
}

func connectionEngineForAsset(p *pipeline.Pipeline, asset *pipeline.Asset, getter config.ConnectionGetter) string {
	if p == nil || asset == nil || getter == nil {
		return ""
	}
	connName, err := p.GetConnectionNameForAsset(asset)
	if err != nil {
		return ""
	}
	if ep, ok := getter.GetConnection(connName).(engineProvider); ok {
		return ep.GetEngine()
	}
	return ""
}

func (o BasicOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	return o.RunTask(ctx, ti.GetPipeline(), ti.GetAsset())
}

func (o BasicOperator) RunTask(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) error {
	effectiveAsset := assetWithEngine(t, connectionEngineForAsset(p, t, o.connection))

	extractor, err := o.extractor.CloneForAsset(ctx, p, effectiveAsset)
	if err != nil {
		return errors.Wrapf(err, "failed to clone extractor for asset %s", t.Name)
	}
	queries, err := extractor.ExtractQueriesFromString(effectiveAsset.ExecutableFile.Content)
	if err != nil {
		return errors.Wrap(err, "cannot extract queries from the task file")
	}

	if len(queries) == 0 {
		return nil
	}

	if len(queries) > 1 && effectiveAsset.Materialization.Type != pipeline.MaterializationTypeNone {
		return errors.New("cannot enable materialization for tasks with multiple queries")
	}
	writer := ctx.Value(executor.KeyPrinter)
	err = o.materializer.LogIfFullRefreshAndDDL(writer, effectiveAsset)
	if err != nil {
		return err
	}
	connName, err := p.GetConnectionNameForAsset(effectiveAsset)
	if err != nil {
		return err
	}

	rawConn := o.connection.GetConnection(connName)
	if rawConn == nil {
		return config.NewConnectionNotFoundError(ctx, "", connName)
	}

	conn, ok := rawConn.(Client)
	if !ok {
		return errors.Errorf("connection '%s' is not an athena connection", connName)
	}

	if wgConn, ok := clientForAsset(conn, effectiveAsset).(Client); ok {
		conn = wgConn
	}
	if ep, ok := conn.(engineProvider); ok {
		effectiveAsset = assetWithEngine(effectiveAsset, ep.GetEngine())
	}

	q := queries[0]
	insertNames, err := query.CheckByName(ctx, writer, o.extractor, o.devEnv, p, effectiveAsset, connName, q.String())
	if err != nil {
		return err
	}
	materializedQueries, err := o.materializer.Render(effectiveAsset.WithInsertColumns(insertNames), q.String(), conn.GetResultsLocation())
	if err != nil {
		return err
	}

	if effectiveAsset.Materialization.Strategy == pipeline.MaterializationStrategyTimeInterval {
		materializedQueries, err = extractor.ReextractQueriesFromSlice(materializedQueries)
		if err != nil {
			return err
		}
	}

	var dev query.Modifier
	if o.devEnv != nil {
		dev = devModifier{o: o, conn: conn}
	}
	if err := query.AddNewColumns(ctx, dev, p, effectiveAsset, connName, conn.RunQueryWithoutResult); err != nil {
		return err
	}

	var lastQuery *query.Query
	for _, queryString := range materializedQueries {
		queryObj := &query.Query{Query: queryString}
		if o.devEnv != nil {
			queryObj, err = o.modifyForDevEnv(ctx, p, effectiveAsset, conn, queryObj)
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

	if lastQuery == nil {
		return nil
	}

	err = o.devEnv.RegisterAssetForSchemaCache(ctx, p, effectiveAsset, lastQuery)
	if err != nil {
		return errors.Wrap(err, "cannot register asset for schema cache")
	}

	return nil
}

// connectionDevEnv is implemented by dev environments that can look up schemas through the
// client the asset runs on.
type connectionDevEnv interface {
	ModifyWithConnection(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, conn any, q *query.Query) (*query.Query, error)
}

// modifyForDevEnv rewrites the query for the developer environment, looking up schemas in the
// asset's athena.workgroup when one is set.
// devModifier rewrites a statement for a dev run as the asset's own statements are rewritten.
type devModifier struct {
	o    BasicOperator
	conn Client
}

func (m devModifier) Modify(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset, q *query.Query) (*query.Query, error) {
	return m.o.modifyForDevEnv(ctx, p, t, m.conn, q)
}

func (o BasicOperator) modifyForDevEnv(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset, conn Client, q *query.Query) (*query.Query, error) {
	if withConn, ok := o.devEnv.(connectionDevEnv); ok && assetHasWorkgroup(t) {
		return withConn.ModifyWithConnection(ctx, p, t, conn, q)
	}
	return o.devEnv.Modify(ctx, p, t, q)
}

type workgroupClient interface {
	ForWorkgroup(workgroup string) Client
}

// clientForAsset routes the connection to the asset's athena.workgroup when one is set.
func clientForAsset(conn any, asset *pipeline.Asset) any {
	if !assetHasWorkgroup(asset) {
		return conn
	}
	if wgClient, ok := conn.(workgroupClient); ok {
		return wgClient.ForWorkgroup(strings.TrimSpace(asset.Athena.Workgroup))
	}
	return conn
}

// assetWorkgroupConnectionGetter returns connections bound to an asset's athena.workgroup, so the
// asset's checks run in the same workgroup as the asset itself.
type assetWorkgroupConnectionGetter struct {
	base  config.ConnectionGetter
	asset *pipeline.Asset
}

func (g assetWorkgroupConnectionGetter) GetConnection(name string) any {
	return clientForAsset(g.base.GetConnection(name), g.asset)
}

func assetHasWorkgroup(asset *pipeline.Asset) bool {
	return asset != nil && strings.TrimSpace(asset.Athena.Workgroup) != ""
}

func newColumnCheckOperator(manager config.ConnectionGetter) *ansisql.ColumnCheckOperator {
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

// AutocreateOperator wraps an operator with autocreate and checks whether the asset's table exists
// in the asset's athena.workgroup, the same workgroup the asset itself runs in.
type AutocreateOperator struct {
	inner       executor.Operator
	connections config.ConnectionGetter
	base        *autocreate.Operator
}

func WrapAutocreate(inner executor.Operator, connections config.ConnectionGetter) *AutocreateOperator {
	return &AutocreateOperator{inner: inner, connections: connections, base: autocreate.Wrap(inner, connections)}
}

func (o *AutocreateOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	if asset := ti.GetAsset(); assetHasWorkgroup(asset) {
		return autocreate.Wrap(o.inner, assetWorkgroupConnectionGetter{base: o.connections, asset: asset}).Run(ctx, ti)
	}
	return o.base.Run(ctx, ti)
}

// ColumnCheckOperator runs column checks in the asset's athena.workgroup when one is set.
type ColumnCheckOperator struct {
	manager config.ConnectionGetter
	base    *ansisql.ColumnCheckOperator
}

func NewColumnCheckOperator(manager config.ConnectionGetter) *ColumnCheckOperator {
	return &ColumnCheckOperator{manager: manager, base: newColumnCheckOperator(manager)}
}

func (o *ColumnCheckOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	if asset := ti.GetAsset(); assetHasWorkgroup(asset) {
		return newColumnCheckOperator(assetWorkgroupConnectionGetter{base: o.manager, asset: asset}).Run(ctx, ti)
	}
	return o.base.Run(ctx, ti)
}

// CustomCheckOperator runs custom checks in the asset's athena.workgroup when one is set.
type CustomCheckOperator struct {
	manager  config.ConnectionGetter
	renderer jinja.RendererInterface
	base     *ansisql.CustomCheckOperator
}

func NewCustomCheckOperator(manager config.ConnectionGetter, r jinja.RendererInterface) *CustomCheckOperator {
	return &CustomCheckOperator{manager: manager, renderer: r, base: ansisql.NewCustomCheckOperator(manager, r)}
}

func (o *CustomCheckOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	if asset := ti.GetAsset(); assetHasWorkgroup(asset) {
		return ansisql.NewCustomCheckOperator(assetWorkgroupConnectionGetter{base: o.manager, asset: asset}, o.renderer).Run(ctx, ti)
	}
	return o.base.Run(ctx, ti)
}

type renderer interface {
	Render(query string) (string, error)
}

type QuerySensor struct {
	connection     config.ConnectionGetter
	renderer       renderer
	secondsToSleep int64
}

func NewQuerySensor(conn config.ConnectionGetter, renderer renderer, secondsToSleep int64) *QuerySensor {
	return &QuerySensor{
		connection:     conn,
		renderer:       renderer,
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

	qq, err := o.renderer.Render(qq)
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

	conn, ok := rawConn.(Client)
	if !ok {
		return errors.Errorf("connection '%s' is not an athena connection", connName)
	}

	for {
		res, err := conn.Select(ctx, &query.Query{Query: qq})
		if err != nil {
			return err
		}

		intRes, err := helpers.CastResultToInteger(res, true)
		if err != nil {
			return errors.Wrap(err, "failed to parse query sensor result")
		}

		if intRes > 0 {
			break
		}

		time.Sleep(time.Duration(o.secondsToSleep) * time.Second)
	}

	return nil
}
