package pipeline

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/path"
	"github.com/pkg/errors"
	"github.com/spf13/afero"
	"gopkg.in/yaml.v3"
)

var ValidQualityChecks = map[string]bool{
	"not_null":        true,
	"unique":          true,
	"positive":        true,
	"min":             true,
	"max":             true,
	"accepted_values": true,
	"relationships":   true,
	"negative":        true,
	"non_negative":    true,
	"pattern":         true,
}

func mustBeStringArray(fieldName string, value *yaml.Node) ([]string, error) {
	var multi []string
	err := value.Decode(&multi)
	if err != nil {
		return nil, &ParseError{Msg: "`" + fieldName + "` field must be an array of strings"}
	}
	return multi, nil
}

type columns []upstreamColumn

type upstreamColumn struct {
	Name  string
	Usage string
}

type depends []upstream

type UpstreamMode int

const (
	UpstreamModeFull UpstreamMode = iota
	UpstreamModeSymbolic
	// UpstreamModeLast, UpstreamModeFirst and UpstreamModeAny only change how a
	// cross-pipeline dependency is evaluated by the orchestrator; locally they
	// behave like UpstreamModeFull.
	UpstreamModeLast
	UpstreamModeFirst
	UpstreamModeAny
)

func (m *UpstreamMode) IsValid() bool {
	switch *m {
	case UpstreamModeFull, UpstreamModeSymbolic, UpstreamModeLast, UpstreamModeFirst, UpstreamModeAny:
		return true
	default:
		return false
	}
}

func (m *UpstreamMode) String() string {
	switch *m {
	case UpstreamModeFull:
		return "full"
	case UpstreamModeSymbolic:
		return "symbolic"
	case UpstreamModeLast:
		return "last"
	case UpstreamModeFirst:
		return "first"
	case UpstreamModeAny:
		return "any"
	default:
		return "full" // default to full mode for safety
	}
}

func (m *UpstreamMode) MarshalJSON() ([]byte, error) {
	return json.Marshal(m.String())
}

func (m *UpstreamMode) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	*m = MarshalUpstreamMode(s)
	return nil
}

func MarshalUpstreamMode(s string) UpstreamMode {
	switch strings.ToLower(s) {
	case "full":
		return UpstreamModeFull
	case "symbolic":
		return UpstreamModeSymbolic
	case "last":
		return UpstreamModeLast
	case "first":
		return UpstreamModeFirst
	case "any":
		return UpstreamModeAny
	default:
		return UpstreamModeFull // default to full mode for safety
	}
}

type upstream struct {
	Value   string       `yaml:"value"`
	Type    string       `yaml:"type"`
	Mode    UpstreamMode `yaml:"mode"`
	Columns columns      `yaml:"columns"`
}

func (a *depends) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.SequenceNode:
		var multi []upstream
		if err := value.Decode(&multi); err != nil {
			return &ParseError{Msg: "Malformed `depends` items"}
		}
		*a = multi
		return nil
	case yaml.ScalarNode, yaml.MappingNode:
		var single upstream
		if err := value.Decode(&single); err != nil {
			return &ParseError{Msg: "Malformed `depends` items"}
		}
		*a = []upstream{single}
		return nil
	case yaml.DocumentNode, yaml.AliasNode:
		return &ParseError{Msg: "Malformed `depends` items"}
	default:
		return &ParseError{Msg: "Malformed `depends` items"}
	}
}

func (u *upstream) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.ScalarNode {
		*u = upstream{Value: value.Value, Type: "asset", Columns: columns(nil), Mode: UpstreamModeFull}
		return nil
	}

	var us map[string]any
	err := value.Decode(&us)
	if err != nil {
		return &ParseError{Msg: "Malformed `depends` field"}
	}

	uri, foundURI := us["uri"]
	asset, foundAsset := us["asset"]
	cols, foundColumns := us["columns"]
	colsStruct := columns(nil)

	mode, foundMode := us["mode"]
	upstreamMode := UpstreamModeFull
	if foundMode {
		if modeString, ok := mode.(string); ok {
			upstreamMode = MarshalUpstreamMode(modeString)
		}
	}

	if foundColumns {
		colsSlice, ok := cols.([]any)
		if !ok {
			return &ParseError{Msg: "`columns` is malformed"}
		}

		for _, col := range colsSlice {
			colString, ok := col.(string)
			if ok {
				colsStruct = append(colsStruct, upstreamColumn{Name: colString, Usage: ""})
				continue
			}
			colMap, ok := col.(map[string]any)
			if !ok {
				return &ParseError{Msg: "'columns' is malformed"}
			}
			name, ok := colMap["name"]
			if !ok {
				return &ParseError{Msg: "Missing 'name' in column"}
			}
			nameString, ok := name.(string)
			if !ok {
				return &ParseError{Msg: "Malformed 'name' in column"}
			}
			usage, ok := colMap["usage"]
			if !ok {
				usage = ""
			}

			colsStruct = append(colsStruct, upstreamColumn{Name: nameString, Usage: usage.(string)})
		}
	}

	if foundURI && !foundAsset {
		uriString, ok := uri.(string)
		if !ok {
			return &ParseError{Msg: "`uri` field must be a string"}
		}
		*u = upstream{Value: uriString, Type: "uri", Columns: colsStruct, Mode: upstreamMode}
		return nil
	}

	if foundAsset && !foundURI {
		assetString, ok := asset.(string)
		if !ok {
			return &ParseError{Msg: "`uri` field must be a string"}
		}
		*u = upstream{Value: assetString, Type: "asset", Columns: colsStruct, Mode: upstreamMode}
		return nil
	}

	return &ParseError{Msg: "Malformed \"depends\" field"}
}

type clusterBy []string

func (a *clusterBy) UnmarshalYAML(value *yaml.Node) error {
	multi, err := mustBeStringArray("cluster_by", value)
	*a = multi
	return err
}

type materialization struct {
	Type                 string           `yaml:"type"`
	Strategy             string           `yaml:"strategy"`
	PartitionBy          string           `yaml:"partition_by"`
	ClusterBy            clusterBy        `yaml:"cluster_by"`
	IncrementalKey       string           `yaml:"incremental_key"`
	IncrementalPredicate string           `yaml:"incremental_predicate"`
	TimeGranularity      string           `yaml:"time_granularity,omitempty"`
	TableFormat          string           `yaml:"table_format,omitempty"`
	SchemaEvolution      *SchemaEvolution `yaml:"schema_evolution,omitempty"`
}

type columnCheckValue struct {
	IntArray    *[]int
	Int         *int
	Float       *float64
	StringArray *[]string
	String      *string
	Bool        *bool
}

func (a *columnCheckValue) UnmarshalYAML(value *yaml.Node) error {
	var val interface{}
	err := value.Decode(&val)
	if err != nil {
		return err
	}

	switch v := val.(type) {
	case []interface{}:
		var multiInt []int
		err := value.Decode(&multiInt)
		if err == nil {
			*a = columnCheckValue{IntArray: &multiInt}
			return nil
		}

		var multi []string
		err = value.Decode(&multi)
		if err != nil {
			return &ParseError{Msg: err.Error()}
		}

		*a = columnCheckValue{StringArray: &multi}
	case string:
		*a = columnCheckValue{String: &v}
	case int:
		*a = columnCheckValue{Int: &v}
	case float64:
		*a = columnCheckValue{Float: &v}
	case bool:
		*a = columnCheckValue{Bool: &v}
	default:
		return &ParseError{Msg: fmt.Sprintf("unexpected type %T", v)}
	}

	return nil
}

type columnCheck struct {
	Name          string           `yaml:"name"`
	Value         columnCheckValue `yaml:"value"`
	Blocking      *bool            `yaml:"blocking"`
	Description   string           `yaml:"description,omitempty"`
	Retries       *int             `yaml:"retries,omitempty"`
	Notifications Notifications    `yaml:"notifications"`
}

type columnUpstream struct {
	Column string `yaml:"column"`
	Table  string `yaml:"table"`
}

type columnForeignKey struct {
	Table  string `yaml:"table"`
	Column string `yaml:"column"`
}

type column struct {
	Inference     *ColumnInference  `yaml:"inference"`
	Extends       string            `yaml:"extends"`
	Name          string            `yaml:"name"`
	SourceColumn  string            `yaml:"source_column"`
	Type          string            `yaml:"type"`
	Mask          string            `yaml:"mask"`
	Description   string            `yaml:"description"`
	Tests         []columnCheck     `yaml:"checks"`
	PrimaryKey    bool              `yaml:"primary_key"`
	NullSafeMerge bool              `yaml:"null_safe_merge"`
	UpdateOnMerge bool              `yaml:"update_on_merge"`
	MergeSQL      string            `yaml:"merge_sql"`
	Nullable      *bool             `yaml:"nullable"`
	Default       string            `yaml:"default"`
	Precision     *int              `yaml:"precision"`
	Scale         *int              `yaml:"scale"`
	Length        *int              `yaml:"length"`
	Collation     string            `yaml:"collation"`
	ForeignKey    *columnForeignKey `yaml:"foreign_key"`
	Upstreams     []columnUpstream  `yaml:"upstreams"`
	Tags          []string          `yaml:"tags"`
	Domains       []string          `yaml:"domains"`
	Meta          map[string]string `yaml:"meta"`
	Owner         string            `yaml:"owner"`
}

type secretMapping struct {
	SecretKey   string `yaml:"key"`
	InjectedKey string `yaml:"inject_as"`
}

type customCheck struct {
	Name          string        `yaml:"name"`
	Description   string        `yaml:"description"`
	Query         string        `yaml:"query"`
	Value         CheckNumber   `yaml:"value"`
	Count         *int64        `yaml:"count"`
	Blocking      *bool         `yaml:"blocking"`
	Retries       *int          `yaml:"retries,omitempty"`
	Notifications Notifications `yaml:"notifications"`
}

// FixtureRows preserves whether YAML timestamps were written with a timezone.
type FixtureRows []map[string]interface{}

func (r *FixtureRows) UnmarshalYAML(value *yaml.Node) error {
	var rows []map[string]fixtureCell
	if err := value.Decode(&rows); err != nil {
		return err
	}
	*r = make(FixtureRows, len(rows))
	for i, row := range rows {
		if row == nil {
			continue
		}
		(*r)[i] = make(map[string]interface{}, len(row))
		for key, cell := range row {
			(*r)[i][key] = cell.value
		}
	}
	return nil
}

// FixtureTimestamp retains the original scalar so YAML formatting cannot add a
// timezone to a date or a timezone-free timestamp.
type FixtureTimestamp struct {
	time.Time
	literal string
}

func (t FixtureTimestamp) HasTimezone() bool {
	// yaml.v3's zoned timestamp formats use T/t; its timezone-free format uses a space.
	return strings.ContainsAny(t.literal, "Tt")
}

func (t FixtureTimestamp) MarshalYAML() (interface{}, error) {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!timestamp", Value: t.literal}, nil
}

type fixtureCell struct {
	value interface{}
}

func (c *fixtureCell) UnmarshalYAML(value *yaml.Node) error {
	if err := value.Decode(&c.value); err != nil {
		return err
	}
	if t, ok := c.value.(time.Time); ok {
		c.value = FixtureTimestamp{Time: t, literal: value.Value}
	}
	return nil
}

type unitTestInput struct {
	Asset string      `yaml:"asset"`
	Rows  FixtureRows `yaml:"rows"`
}

type unitTestCTEExpected struct {
	Rows  []map[string]interface{} `yaml:"rows"`
	Count *int64                   `yaml:"count"`
	Match string                   `yaml:"match"`
	Order string                   `yaml:"order"`
}

type unitTestExpected struct {
	Rows  []map[string]interface{}       `yaml:"rows"`
	Count *int64                         `yaml:"count"`
	Match string                         `yaml:"match"`
	Order string                         `yaml:"order"`
	CTEs  map[string]unitTestCTEExpected `yaml:"ctes"`
}

type unitTest struct {
	Name          string                 `yaml:"name"`
	Description   string                 `yaml:"description"`
	Engine        string                 `yaml:"engine"`
	Inputs        []unitTestInput        `yaml:"inputs"`
	Fixtures      []string               `yaml:"fixtures"`
	Variables     map[string]interface{} `yaml:"variables"`
	ExecutionTime string                 `yaml:"execution_time"`
	Expected      unitTestExpected       `yaml:"expected"`
}

func convertUnitTestExpected(e unitTestExpected) UnitTestExpected {
	out := UnitTestExpected{
		Rows:  e.Rows,
		Count: e.Count,
		Match: e.Match,
		Order: e.Order,
	}
	if len(e.CTEs) > 0 {
		out.CTEs = make(map[string]UnitTestCTEExpected, len(e.CTEs))
		for name, ce := range e.CTEs {
			out.CTEs[name] = UnitTestCTEExpected(ce)
		}
	}
	return out
}

type athena struct {
	Location         string            `yaml:"location"`
	QueryResultsPath string            `yaml:"query_results_path"`
	TableType        string            `yaml:"table_type"`
	Format           string            `yaml:"format"`
	WriteCompression string            `yaml:"write_compression"`
	BucketedBy       []string          `yaml:"bucketed_by"`
	BucketCount      int               `yaml:"bucket_count"`
	TableProperties  map[string]string `yaml:"table_properties"`
	Workgroup        string            `yaml:"workgroup"`
	Optimize         *bool             `yaml:"optimize"`
	Vacuum           *bool             `yaml:"vacuum"`
}

func (a athena) toConfig() AthenaConfig {
	loc := a.Location
	if loc == "" {
		loc = a.QueryResultsPath
	}
	return AthenaConfig{
		Location:         loc,
		TableType:        a.TableType,
		Format:           a.Format,
		WriteCompression: a.WriteCompression,
		BucketedBy:       a.BucketedBy,
		BucketCount:      a.BucketCount,
		TableProperties:  a.TableProperties,
		Workgroup:        a.Workgroup,
		Optimize:         a.Optimize,
		Vacuum:           a.Vacuum,
	}
}

type doris struct {
	TableModel    string            `yaml:"table_model"`
	DistributedBy []string          `yaml:"distributed_by"`
	Buckets       int               `yaml:"buckets"`
	Properties    map[string]string `yaml:"properties"`
}

func notificationsOrNil(n Notifications) *Notifications {
	if len(n.Slack) == 0 && len(n.MSTeams) == 0 && len(n.Discord) == 0 && len(n.Webhook) == 0 && len(n.Email) == 0 {
		return nil
	}
	return &n
}

type taskDefinition struct {
	Name                  string              `yaml:"name"`
	URI                   string              `yaml:"uri"`
	Enabled               *TemplatedBool      `yaml:"enabled"`
	Description           string              `yaml:"description"`
	Type                  string              `yaml:"type"`
	Depends               depends             `yaml:"depends"`
	Parameters            ParameterMap        `yaml:"parameters"`
	Connections           map[string]string   `yaml:"connections"`
	Secrets               []secretMapping     `yaml:"secrets"`
	Connection            string              `yaml:"connection"`
	Image                 string              `yaml:"image"`
	Instance              string              `yaml:"instance"`
	Materialization       materialization     `yaml:"materialization"`
	Owner                 string              `yaml:"owner"`
	Tier                  int                 `yaml:"tier"`
	StartDate             string              `yaml:"start_date"`
	Extends               []string            `yaml:"extends"`
	Columns               []column            `yaml:"columns"`
	CustomChecks          []customCheck       `yaml:"custom_checks"`
	UnitTests             []unitTest          `yaml:"unit_tests"`
	Hooks                 Hooks               `yaml:"hooks"`
	Tags                  []string            `yaml:"tags"`
	Snowflake             SnowflakeConfig     `yaml:"snowflake"`
	Athena                athena              `yaml:"athena"`
	BigQuery              BigQueryConfig      `yaml:"bigquery"`
	Databricks            DatabricksConfig    `yaml:"databricks"`
	DuckDB                DuckDBConfig        `yaml:"duckdb"`
	ClickHouse            ClickHouseConfig    `yaml:"clickhouse"`
	Doris                 doris               `yaml:"doris"`
	StarRocks             StarRocksConfig     `yaml:"starrocks"`
	Routing               *RoutingConfig      `yaml:"routing"`
	IntervalModifiers     IntervalModifiers   `yaml:"interval_modifiers"`
	Domains               []string            `yaml:"domains"`
	Meta                  map[string]string   `yaml:"meta"`
	Metadata              map[string]string   `yaml:"metadata"`
	Retries               *int                `yaml:"retries"`
	SmartRetries          *SmartRetriesConfig `yaml:"smart_retries"`
	Timeout               DurationSeconds     `yaml:"timeout"`
	StartDelay            DurationSeconds     `yaml:"start_delay"`
	RerunCooldown         *int                `yaml:"rerun_cooldown"`
	RefreshRestricted     *bool               `yaml:"refresh_restricted,omitempty"`
	FullRefreshRestricted *bool               `yaml:"full_refresh_restricted,omitempty"`
	Notifications         Notifications       `yaml:"notifications"`
}

func (d taskDefinition) refreshRestricted() *bool {
	if d.FullRefreshRestricted != nil {
		return d.FullRefreshRestricted
	}
	return d.RefreshRestricted
}

func CreateTaskFromYamlDefinition(fs afero.Fs) TaskCreator {
	return func(filePath string) (*Asset, error) {
		filePath, err := filepath.Abs(filePath)
		if err != nil {
			return nil, errors.Wrap(err, "failed to get absolute path for the definition file")
		}

		buf, err := afero.ReadFile(fs, filePath)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to read file %s", filePath)
		}

		yamlError := new(path.YamlParseError)
		var definition taskDefinition
		err = path.ConvertYamlToObject(buf, &definition)
		if err != nil && errors.As(err, &yamlError) {
			return nil, &ParseError{Msg: err.Error()}
		}
		if err != nil {
			return nil, err
		}

		task, err := taskDefinitionToAsset(definition)
		if err != nil {
			return nil, err
		}

		executableFile := ExecutableFile{
			Name:    filepath.Base(filePath),
			Path:    filePath,
			Content: string(buf),
		}
		task.ExecutableFile = executableFile

		return task, nil
	}
}

func ConvertYamlToTask(content []byte) (*Asset, error) {
	var definition taskDefinition
	err := path.ConvertYamlToObject(content, &definition)
	if err != nil {
		return nil, err
	}

	return taskDefinitionToAsset(definition)
}

func taskDefinitionToAsset(definition taskDefinition) (*Asset, error) {
	mat := Materialization{
		Type:                 MaterializationType(strings.ToLower(definition.Materialization.Type)),
		Strategy:             MaterializationStrategy(strings.ToLower(definition.Materialization.Strategy)),
		ClusterBy:            definition.Materialization.ClusterBy,
		PartitionBy:          definition.Materialization.PartitionBy,
		IncrementalKey:       definition.Materialization.IncrementalKey,
		IncrementalPredicate: definition.Materialization.IncrementalPredicate,
		TimeGranularity:      MaterializationTimeGranularity(strings.ToLower(definition.Materialization.TimeGranularity)),
		TableFormat:          MaterializationTableFormat(strings.ToLower(definition.Materialization.TableFormat)),
		SchemaEvolution:      definition.Materialization.SchemaEvolution,
	}

	columns := make([]Column, len(definition.Columns))
	for index, column := range definition.Columns {
		tests := make([]ColumnCheck, 0, len(column.Tests))

		seenTests := make(map[string]bool)

		for _, test := range column.Tests {
			if !ValidQualityChecks[test.Name] {
				continue
			}

			if seenTests[test.Name] {
				continue
			}

			seenTests[test.Name] = true

			check := NewColumnCheck(definition.Name, column.Name, test.Name, ColumnCheckValue(test.Value), test.Blocking, test.Description)
			check.Notifications = notificationsOrNil(test.Notifications)
			check.Retries = test.Retries
			tests = append(tests, check)
		}

		var entityDefinition *EntityAttribute
		if column.Extends != "" {
			fromBits := strings.Split(column.Extends, ".")
			if len(fromBits) != 2 {
				return nil, &ParseError{Msg: "'from' field must be in the format `entity.attribute`"}
			}

			entityDefinition = &EntityAttribute{
				Entity:    strings.TrimSpace(fromBits[0]),
				Attribute: strings.TrimSpace(fromBits[1]),
			}
		}

		upstreamColumns := make([]*UpstreamColumn, len(column.Upstreams))
		for index, upstream := range column.Upstreams {
			upstreamColumns[index] = &UpstreamColumn{
				Column: upstream.Column,
				Table:  upstream.Table,
			}
		}

		var foreignKey *ColumnReference
		if column.ForeignKey != nil {
			foreignKey = &ColumnReference{
				Table:  strings.TrimSpace(column.ForeignKey.Table),
				Column: strings.TrimSpace(column.ForeignKey.Column),
			}
		}

		columns[index] = Column{
			Inference:       column.Inference,
			Name:            column.Name,
			SourceColumn:    column.SourceColumn,
			Type:            strings.TrimSpace(column.Type),
			Mask:            strings.TrimSpace(column.Mask),
			Description:     column.Description,
			Checks:          tests,
			PrimaryKey:      column.PrimaryKey,
			UpdateOnMerge:   column.UpdateOnMerge,
			NullSafeMerge:   column.NullSafeMerge,
			MergeSQL:        column.MergeSQL,
			Nullable:        DefaultTrueBool{Value: column.Nullable},
			Default:         column.Default,
			Precision:       column.Precision,
			Scale:           column.Scale,
			Length:          column.Length,
			Collation:       column.Collation,
			ForeignKey:      foreignKey,
			EntityAttribute: entityDefinition,
			Extends:         column.Extends,
			Upstreams:       upstreamColumns,
			Tags:            column.Tags,
			Domains:         column.Domains,
			Meta:            column.Meta,
			Owner:           column.Owner,
		}
	}

	upstreams := make([]Upstream, len(definition.Depends))
	for index, dep := range definition.Depends {
		cols := make([]DependsColumn, 0)
		for _, col := range dep.Columns {
			cols = append(cols, DependsColumn(col))
		}

		if !dep.Mode.IsValid() {
			dep.Mode = UpstreamModeFull
		}

		upstreams[index] = Upstream{
			Value:   dep.Value,
			Type:    dep.Type,
			Mode:    dep.Mode,
			Columns: cols,
		}
	}

	task := Asset{
		explicitEmptyDepends: definition.Depends != nil && len(definition.Depends) == 0,

		ID:              hash(definition.Name),
		URI:             definition.URI,
		Name:            definition.Name,
		Enabled:         definition.Enabled,
		Description:     definition.Description,
		Type:            AssetType(definition.Type),
		Parameters:      definition.Parameters,
		Connection:      definition.Connection,
		Secrets:         make([]SecretMapping, len(definition.Secrets)),
		Upstreams:       upstreams,
		ExecutableFile:  ExecutableFile{},
		Materialization: mat,
		Image:           definition.Image,
		Instance:        definition.Instance,
		Owner:           definition.Owner,
		Tier:            definition.Tier,
		StartDate:       definition.StartDate,
		Tags:            definition.Tags,
		Extends:         definition.Extends,
		Columns:         columns,
		CustomChecks:    make([]CustomCheck, len(definition.CustomChecks)),
		Hooks:           definition.Hooks,
		Snowflake:       definition.Snowflake,
		Athena:          definition.Athena.toConfig(),
		BigQuery:        definition.BigQuery,
		Databricks:      definition.Databricks,
		DuckDB:          definition.DuckDB,
		ClickHouse:      definition.ClickHouse,
		Doris: DorisConfig{
			TableModel:    definition.Doris.TableModel,
			DistributedBy: definition.Doris.DistributedBy,
			Buckets:       definition.Doris.Buckets,
			Properties:    definition.Doris.Properties,
		},
		StarRocks:         definition.StarRocks,
		Routing:           definition.Routing,
		IntervalModifiers: definition.IntervalModifiers,
		Domains:           definition.Domains,
		Meta:              definition.Meta,
		Metadata:          definition.Metadata,
		Retries:           definition.Retries,
		SmartRetries:      definition.SmartRetries,
		Timeout:           definition.Timeout,
		StartDelay:        definition.StartDelay,
		RerunCooldown:     definition.RerunCooldown,
		RefreshRestricted: definition.refreshRestricted(),
		Notifications:     notificationsOrNil(definition.Notifications),
	}

	for index, check := range definition.CustomChecks {
		// set the ID as the hash of the name
		task.CustomChecks[index] = CustomCheck{
			ID:            hash(fmt.Sprintf("%s-%s", task.Name, check.Name)),
			Name:          check.Name,
			Description:   check.Description,
			Query:         check.Query,
			Value:         check.Value,
			Count:         check.Count,
			Blocking:      DefaultTrueBool{Value: check.Blocking},
			Retries:       check.Retries,
			Notifications: notificationsOrNil(check.Notifications),
		}
	}

	// Leave UnitTests nil when none are defined so existing assets serialize
	// unchanged (the field is omitempty); only allocate when tests are present.
	if len(definition.UnitTests) > 0 {
		task.UnitTests = make([]UnitTest, len(definition.UnitTests))
		for index, ut := range definition.UnitTests {
			inputs := make([]UnitTestInput, len(ut.Inputs))
			for i, in := range ut.Inputs {
				inputs[i] = UnitTestInput(in)
			}

			task.UnitTests[index] = UnitTest{
				Name:          ut.Name,
				Description:   ut.Description,
				Engine:        ut.Engine,
				Inputs:        inputs,
				Fixtures:      ut.Fixtures,
				Variables:     ut.Variables,
				ExecutionTime: ut.ExecutionTime,
				Expected:      convertUnitTestExpected(ut.Expected),
			}
		}
	}

	for index, m := range definition.Secrets {
		mapping := SecretMapping(m)
		if mapping.InjectedKey == "" {
			mapping.InjectedKey = mapping.SecretKey
		}

		task.Secrets[index] = mapping
	}

	return &task, nil
}

func hash(s string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(s)))[:64]
}
