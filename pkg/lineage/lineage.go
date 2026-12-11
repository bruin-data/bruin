package lineage

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

type sqlParser interface {
	ColumnLineage(sql, dialect string, schema sqlparser.Schema) (*sqlparser.Lineage, error)
}

type LineageExtractor struct {
	sqlParser      sqlParser
	renderer       *jinja.Renderer
	assetDatabases map[string]string
}

type LineageError struct {
	Pipeline *pipeline.Pipeline
	Issues   []*LineageIssue
}

type LineageIssue struct {
	Task        *pipeline.Asset
	Description string
	Context     []string
}

// NewLineageExtractor creates a new LineageExtractor instance.
func NewLineageExtractor(parser sqlParser) *LineageExtractor {
	return &LineageExtractor{
		sqlParser: parser,
		renderer:  jinja.NewRendererWithYesterday("lineage-parser", "lineage-parser"),
	}
}

// WithAssetDatabases attaches an asset-name -> database map used to resolve
// database-qualified table references. Optional.
func (p *LineageExtractor) WithAssetDatabases(assetDatabases map[string]string) *LineageExtractor {
	p.assetDatabases = assetDatabases
	return p
}

// resolveUpstreamAsset matches a table reference to an asset, falling back to a
// database-qualified match (<database>.<name>) when the reference carries a
// leading database the asset name omits. Unmatched references stay external.
func (p *LineageExtractor) resolveUpstreamAsset(foundPipeline *pipeline.Pipeline, table string) *pipeline.Asset {
	if asset := foundPipeline.GetAssetByNameCaseInsensitive(table); asset != nil {
		return asset
	}
	for _, asset := range foundPipeline.Assets {
		db := p.assetDatabases[asset.Name]
		if db == "" {
			continue
		}
		if strings.EqualFold(db+"."+asset.Name, table) {
			return asset
		}
	}
	return nil
}

// TableSchema extracts the table schema from the assets and stores it in the columnMetadata map.
func (p *LineageExtractor) TableSchema(foundPipeline *pipeline.Pipeline) sqlparser.Schema {
	columnMetadata := make(sqlparser.Schema)
	for _, foundAsset := range foundPipeline.Assets {
		if len(foundAsset.Columns) > 0 {
			columnMetadata[foundAsset.Name] = makeColumnMap(foundAsset.Columns)
		}
	}
	return columnMetadata
}

// TableSchemaForUpstreams extracts the table schema for a single asset and returns a sqlparser schema only for its upstreams.
func (p *LineageExtractor) TableSchemaForUpstreams(foundPipeline *pipeline.Pipeline, asset *pipeline.Asset) sqlparser.Schema {
	columnMetadata := make(sqlparser.Schema)
	for _, upstream := range asset.Upstreams {
		if upstream.Type != "asset" {
			continue
		}

		upstreamAsset := foundPipeline.GetAssetByName(upstream.Value)
		if upstreamAsset == nil {
			continue
		}

		if len(upstreamAsset.Columns) > 0 {
			columnMetadata[upstreamAsset.Name] = makeColumnMap(upstreamAsset.Columns)
		}
	}
	return columnMetadata
}

// ColumnLineage processes the lineage of an asset and its upstream dependencies recursively.
func (p *LineageExtractor) ColumnLineage(foundPipeline *pipeline.Pipeline, asset *pipeline.Asset, processedAssets map[string]bool) *LineageError {
	issues := LineageError{
		Issues: []*LineageIssue{},
	}

	if asset == nil {
		return nil
	}
	if processedAssets[asset.Name] {
		return nil
	}

	processedAssets[asset.Name] = true

	for _, upstream := range asset.Upstreams {
		upstreamAsset := foundPipeline.GetAssetByName(upstream.Value)
		if upstreamAsset == nil {
			continue
		}
		if errIssues := p.ColumnLineage(foundPipeline, upstreamAsset, processedAssets); errIssues != nil {
			issues.Issues = append(issues.Issues, errIssues.Issues...)
		}
	}

	lineageError, err := p.parseLineage(foundPipeline, asset, p.TableSchemaForUpstreams(foundPipeline, asset))
	if lineageError != nil {
		issues.Issues = append(issues.Issues, lineageError)
	} else if err != nil {
		issues.Issues = append(issues.Issues, &LineageIssue{Task: asset, Description: err.Error()})
	}

	return &issues
}

// ParseLineage analyzes the column lineage for a given asset within a
// It traces column relationships between the asset and its upstream dependencies.
func (p *LineageExtractor) parseLineage(foundPipeline *pipeline.Pipeline, asset *pipeline.Asset, metadata sqlparser.Schema) (*LineageIssue, error) {
	if asset == nil {
		return nil, errors.New("invalid arguments: asset and pipeline cannot be nil")
	}

	dialect, err := sqlparser.AssetTypeToDialect(asset.Type)
	if err != nil {
		return nil, nil //nolint:nilerr
	}

	for _, upstream := range asset.Upstreams {
		upstreamAsset := foundPipeline.GetAssetByName(upstream.Value)
		if upstreamAsset == nil {
			return &LineageIssue{
				Task:        asset,
				Description: "upstream asset not found: " + upstream.Value,
				Context: []string{
					asset.ExecutableFile.Content,
				},
			}, errors.New("upstream asset not found: " + upstream.Value)
		}
	}

	renderer := p.renderer
	if foundPipeline.DefinitionFile.Path != "" {
		if repo, err := git.FindRepoFromPath(filepath.Dir(foundPipeline.DefinitionFile.Path)); err == nil {
			renderer = renderer.WithRepositoryRoot(repo.Path)
		}
	}
	query, err := renderer.Render(asset.ExecutableFile.Content)
	if err != nil {
		return &LineageIssue{
			Task:        asset,
			Description: err.Error(),
			Context: []string{
				asset.ExecutableFile.Content,
			},
		}, fmt.Errorf("failed to render the query: %w", err)
	}

	lineage, err := p.sqlParser.ColumnLineage(query, dialect, metadata)
	if err != nil {
		return nil, fmt.Errorf("failed to parse lineage: %w", err)
	}

	if err := p.processLineageColumns(foundPipeline, asset, lineage); err != nil {
		return nil, fmt.Errorf("failed to process lineage: %w", err)
	}

	if len(lineage.Errors) > 0 {
		return &LineageIssue{
			Task:        asset,
			Description: strings.Join(lineage.Errors, ", "),
			Context: []string{
				asset.ExecutableFile.Content,
			},
		}, fmt.Errorf("failed to parse lineage: %s", strings.Join(lineage.Errors, ", "))
	}

	return nil, nil
}

func (p *LineageExtractor) mergeAsteriskColumns(foundPipeline *pipeline.Pipeline, asset *pipeline.Asset, lineageCol sqlparser.ColumnLineage) error {
	for _, upstream := range lineageCol.Upstream {
		upstreamAsset := p.resolveUpstreamAsset(foundPipeline, upstream.Table)
		if upstreamAsset == nil {
			return nil
		}

		// If upstream column is *, copy all columns from upstream asset
		if upstream.Column == "*" {
			for _, upstreamCol := range upstreamAsset.Columns {
				upstreamCol.PrimaryKey = false
				upstreamCol.Checks = []pipeline.ColumnCheck{}
				// Foreign keys and defaults are properties of the upstream's own
				// definition, not something that flows through a SELECT.
				upstreamCol.ForeignKey = nil
				upstreamCol.Default = ""
				if err := p.addColumnToAsset(asset, upstreamCol.Name, &upstreamCol); err != nil {
					return err
				}
			}
			return nil
		}
	}
	return nil
}

func (p *LineageExtractor) mergeNonSelectedColumns(asset *pipeline.Asset, lineage *sqlparser.Lineage) []pipeline.Upstream {
	upstreams := make([]pipeline.Upstream, 0, len(asset.Upstreams))
	for _, up := range asset.Upstreams {
		processedColumns := make(map[string]bool)

		// Helper function to process columns
		processColumn := func(table, column string) {
			key := fmt.Sprintf("%s-%s", strings.ToLower(table), strings.ToLower(column))
			if !processedColumns[key] && strings.EqualFold(table, up.Value) {
				// Check if column already exists in up.Columns
				columnExists := false
				for _, existingCol := range up.Columns {
					if strings.EqualFold(existingCol.Name, column) {
						columnExists = true
						break
					}
				}

				if !columnExists {
					processedColumns[key] = true
					up.Columns = append(up.Columns, pipeline.DependsColumn{
						Name: column,
					})
				}
			}
		}

		for _, lineageCol := range lineage.NonSelectedColumns {
			if lineageCol.Name == "*" {
				continue
			}
			for _, lineageUpstream := range lineageCol.Upstream {
				processColumn(lineageUpstream.Table, lineageCol.Name)
			}
		}

		for _, col := range lineage.Columns {
			if col.Name != "*" {
				for _, colUpstream := range col.Upstream {
					processColumn(colUpstream.Table, colUpstream.Column)
				}
				continue
			}
			for _, colUpstream := range asset.Columns {
				processColumn(colUpstream.Name, colUpstream.Name)
			}
		}

		upstreams = append(upstreams, up)
	}
	return upstreams
}

func (p *LineageExtractor) processLineageColumns(foundPipeline *pipeline.Pipeline, asset *pipeline.Asset, lineage *sqlparser.Lineage) error {
	if lineage == nil {
		return nil
	}

	if asset == nil {
		return errors.New("asset cannot be nil")
	}

	for _, lineageCol := range lineage.Columns {
		if lineageCol.Name == "*" {
			err := p.mergeAsteriskColumns(foundPipeline, asset, lineageCol)
			if err != nil {
				return err
			}
			continue
		}

		if len(lineageCol.Upstream) == 0 {
			if err := p.addColumnToAsset(asset, lineageCol.Name, &pipeline.Column{
				Name:       lineageCol.Name,
				Type:       lineageCol.Type,
				PrimaryKey: false,
				Checks:     []pipeline.ColumnCheck{},
				Upstreams:  []*pipeline.UpstreamColumn{},
			}); err != nil {
				return err
			}
			continue
		}

		for _, upstream := range lineageCol.Upstream {
			if upstream.Column == "*" {
				continue
			}

			upstreamAsset := p.resolveUpstreamAsset(foundPipeline, upstream.Table)
			if upstreamAsset == nil {
				if err := p.addColumnToAsset(asset, lineageCol.Name, &pipeline.Column{
					Name:       lineageCol.Name,
					Type:       lineageCol.Type,
					PrimaryKey: false,
					Checks:     []pipeline.ColumnCheck{},
					Upstreams: []*pipeline.UpstreamColumn{
						{
							Column: upstream.Column,
							Table:  strings.ToLower(upstream.Table),
						},
					},
				}); err != nil {
					return err
				}
				continue
			}
			upstreamCol := upstreamAsset.GetColumnWithName(upstream.Column)
			if upstreamCol == nil {
				upstreamCol = &pipeline.Column{
					Name:       lineageCol.Name,
					Type:       lineageCol.Type,
					PrimaryKey: false,
					Checks:     []pipeline.ColumnCheck{},
					Upstreams: []*pipeline.UpstreamColumn{
						{
							Column: upstream.Column,
							Table:  upstreamAsset.Name,
						},
					},
				}
			} else {
				upstreamCol.Name = lineageCol.Name
				upstreamCol.PrimaryKey = false
				upstreamCol.Checks = []pipeline.ColumnCheck{}
				// Foreign keys and defaults belong to the upstream column's own
				// definition and must not be inherited by a derived column.
				upstreamCol.ForeignKey = nil
				upstreamCol.Default = ""
				upstreamCol.Upstreams = []*pipeline.UpstreamColumn{
					{
						Column: upstream.Column,
						Table:  upstreamAsset.Name,
					},
				}
			}

			if err := p.addColumnToAsset(asset, lineageCol.Name, upstreamCol); err != nil {
				return err
			}
		}
	}

	asset.Upstreams = p.mergeNonSelectedColumns(asset, lineage)
	return nil
}

func (p *LineageExtractor) addColumnToAsset(asset *pipeline.Asset, colName string, upstreamCol *pipeline.Column) error {
	if err := validateInputs(asset, colName); err != nil {
		return err
	}

	return p.handleUpstreamColumns(asset, upstreamCol)
}

func validateInputs(asset *pipeline.Asset, colName string) error {
	if asset == nil || colName == "" {
		return errors.New("invalid arguments: all parameters must be non-nil and colName must not be empty")
	}
	if colName == "*" {
		return nil
	}
	return nil
}

func (p *LineageExtractor) handleUpstreamColumns(asset *pipeline.Asset, upstreamCol *pipeline.Column) error {
	existingCol := asset.GetColumnWithName(upstreamCol.Name)

	if upstreamCol.Type == "UNKNOWN" {
		upstreamCol.Type = ""
	}

	if existingCol == nil {
		asset.Columns = append(asset.Columns, *upstreamCol)
		return nil
	}

	if err := p.handleExistingOrNewColumn(asset, upstreamCol, existingCol); err != nil {
		return err
	}
	return nil
}

func (p *LineageExtractor) handleExistingOrNewColumn(asset *pipeline.Asset, upstreamCol *pipeline.Column, existingCol *pipeline.Column) error {
	updateExistingColumn(existingCol, upstreamCol)
	for _, upstream := range upstreamCol.Upstreams {
		if !upstreamExists(existingCol.Upstreams, upstream) {
			existingCol.Upstreams = append(existingCol.Upstreams, upstream)
		}
	}

	p.updateAssetColumn(asset, existingCol)
	return nil
}

func updateExistingColumn(existingCol *pipeline.Column, upstreamCol *pipeline.Column) {
	if len(existingCol.Description) == 0 {
		existingCol.Description = upstreamCol.Description
	}
	if len(existingCol.Type) == 0 {
		existingCol.Type = upstreamCol.Type
	}
	// Type-detail metadata travels together with the data type itself.
	if existingCol.Precision == nil {
		existingCol.Precision = upstreamCol.Precision
	}
	if existingCol.Scale == nil {
		existingCol.Scale = upstreamCol.Scale
	}
	if existingCol.Length == nil {
		existingCol.Length = upstreamCol.Length
	}
	if existingCol.Collation == "" {
		existingCol.Collation = upstreamCol.Collation
	}
	if existingCol.EntityAttribute == nil {
		existingCol.EntityAttribute = upstreamCol.EntityAttribute
	}

	if !existingCol.PrimaryKey {
		existingCol.PrimaryKey = upstreamCol.PrimaryKey
	}

	if existingCol.Tags == nil {
		existingCol.Tags = upstreamCol.Tags
	} else {
		for _, tag := range upstreamCol.Tags {
			if !slices.Contains(existingCol.Tags, tag) {
				existingCol.Tags = append(existingCol.Tags, tag)
			}
		}
	}

	if existingCol.Domains == nil {
		existingCol.Domains = upstreamCol.Domains
	} else {
		for _, domain := range upstreamCol.Domains {
			if !slices.Contains(existingCol.Domains, domain) {
				existingCol.Domains = append(existingCol.Domains, domain)
			}
		}
	}

	if existingCol.Owner == "" {
		existingCol.Owner = upstreamCol.Owner
	}

	existingCol.UpdateOnMerge = upstreamCol.UpdateOnMerge
}

func (p *LineageExtractor) updateAssetColumn(asset *pipeline.Asset, col *pipeline.Column) {
	for key, assetCol := range asset.Columns {
		if strings.EqualFold(assetCol.Name, col.Name) {
			asset.Columns[key] = *col
			break
		}
	}
}

func upstreamExists(upstreams []*pipeline.UpstreamColumn, newUpstream *pipeline.UpstreamColumn) bool {
	for _, existing := range upstreams {
		if strings.EqualFold(existing.Column, newUpstream.Column) &&
			strings.EqualFold(existing.Table, newUpstream.Table) {
			return true
		}
	}
	return false
}

// makeColumnMap creates a map of column names to their types from a slice of columns.
func makeColumnMap(columns []pipeline.Column) map[string]string {
	if len(columns) == 0 {
		return make(map[string]string)
	}

	columnMap := make(map[string]string, len(columns))
	for _, col := range columns {
		if col.Name != "" {
			columnMap[col.Name] = col.Type
		}
	}
	return columnMap
}
