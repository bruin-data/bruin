package pipeline

import (
	"fmt"
	"maps"
	"strings"
)

// RenderStarRocksConfig renders the Jinja templates in an asset's string-valued StarRocks settings.
// Variant builds call it while materializing the variant, and ordinary runs call it from the asset
// mutator so values such as `refresh_method: "ASYNC EVERY (INTERVAL {{ var.hours }} HOUR)"` are
// resolved before they reach SQL. Values without template markers are left untouched, so rendering
// twice is a no-op for plain values. Slices and maps are copied rather than mutated in place because
// they may be shared with pipeline defaults.
func RenderStarRocksConfig(render RenderFunc, assetName string, cfg *StarRocksConfig) error {
	renderField := func(field, value string) (string, error) {
		return maybeRender(render, fmt.Sprintf("asset[%s].starrocks.%s", assetName, field), value)
	}
	renderSlice := func(name string, values []string) ([]string, error) {
		if len(values) == 0 {
			return values, nil
		}
		out := make([]string, len(values))
		for i, value := range values {
			rendered, err := renderField(fmt.Sprintf("%s[%d]", name, i), value)
			if err != nil {
				return nil, err
			}
			out[i] = rendered
		}
		return out, nil
	}
	renderMap := func(name string, values map[string]string) (map[string]string, error) {
		if len(values) == 0 {
			return values, nil
		}
		out := make(map[string]string, len(values))
		for key, value := range values {
			rendered, err := renderField(fmt.Sprintf("%s[%s]", name, key), value)
			if err != nil {
				return nil, err
			}
			out[key] = rendered
		}
		return out, nil
	}

	fields := []struct {
		name  string
		value *string
	}{
		{"engine", &cfg.Engine},
		{"table_model", &cfg.TableModel},
		{"distributed_type", &cfg.DistributedType},
		{"partition_type", &cfg.PartitionType},
		{"refresh_method", &cfg.RefreshMethod},
	}
	for _, f := range fields {
		rendered, err := renderField(f.name, *f.value)
		if err != nil {
			return err
		}
		*f.value = rendered
	}

	// Defaults held back until the templates they depend on were rendered apply now.
	pending := cfg.pending
	cfg.pending = nil
	if pending == nil {
		pending = &starRocksPendingDefaults{}
	}
	isRandom := func(value string) bool { return strings.EqualFold(strings.TrimSpace(value), "random") }
	if len(pending.distributedBy) > 0 && len(cfg.DistributedBy) == 0 && !isRandom(cfg.DistributedType) {
		cfg.DistributedBy = append([]string(nil), pending.distributedBy...)
	}
	if pending.distributedType != "" && cfg.DistributedType == "" {
		renderedType, err := renderField("distributed_type", pending.distributedType)
		if err != nil {
			return err
		}
		if len(cfg.DistributedBy) == 0 || !isRandom(renderedType) {
			cfg.DistributedType = renderedType
		}
	}

	slices := []struct {
		name  string
		value *[]string
	}{
		{"keys", &cfg.Keys},
		{"distributed_by", &cfg.DistributedBy},
		{"partition_by", &cfg.PartitionBy},
		{"order_by", &cfg.OrderBy},
	}
	for _, s := range slices {
		rendered, err := renderSlice(s.name, *s.value)
		if err != nil {
			return err
		}
		*s.value = rendered
	}

	var err error
	if cfg.Aggregations, err = renderAggregations(renderField, cfg.Aggregations); err != nil {
		return err
	}
	if len(pending.aggregations) > 0 && isStarRocksAggregateKeyModel(cfg.TableModel) {
		// Asset and default column names are rendered separately, so a default never conflicts
		// with the asset's own method for the same rendered column.
		defaultAggregations, err := renderAggregations(renderField, pending.aggregations)
		if err != nil {
			return err
		}
		merged := maps.Clone(cfg.Aggregations)
		mergeStringMapDefaults(&merged, defaultAggregations)
		cfg.Aggregations = merged
	}
	if cfg.Properties, err = renderMap("properties", cfg.Properties); err != nil {
		return err
	}

	if len(cfg.Indexes) > 0 {
		indexes := make([]StarRocksIndex, len(cfg.Indexes))
		for i, idx := range cfg.Indexes {
			prefix := fmt.Sprintf("indexes[%d]", i)
			if idx.Name, err = renderField(prefix+".name", idx.Name); err != nil {
				return err
			}
			if idx.Columns, err = renderSlice(prefix+".columns", idx.Columns); err != nil {
				return err
			}
			if idx.Type, err = renderField(prefix+".type", idx.Type); err != nil {
				return err
			}
			if idx.Properties, err = renderMap(prefix+".properties", idx.Properties); err != nil {
				return err
			}
			if idx.Comment, err = renderField(prefix+".comment", idx.Comment); err != nil {
				return err
			}
			indexes[i] = idx
		}
		cfg.Indexes = indexes
	}

	if len(cfg.Grants) > 0 {
		grants := make(map[string][]string, len(cfg.Grants))
		for priv, roles := range cfg.Grants {
			if grants[priv], err = renderSlice(fmt.Sprintf("grants[%s]", priv), roles); err != nil {
				return err
			}
		}
		cfg.Grants = grants
	}

	return nil
}

// renderAggregations renders both the column names and the methods of `aggregations`. The keys are
// column references, so they have to render the same way as the asset's `columns[].name` to stay
// aligned with the declared columns.
func renderAggregations(renderField func(field, value string) (string, error), aggregations map[string]string) (map[string]string, error) {
	if len(aggregations) == 0 {
		return aggregations, nil
	}
	out := make(map[string]string, len(aggregations))
	for column, method := range aggregations {
		renderedColumn, err := renderField(fmt.Sprintf("aggregations[%s].column", column), column)
		if err != nil {
			return nil, err
		}
		renderedMethod, err := renderField(fmt.Sprintf("aggregations[%s]", column), method)
		if err != nil {
			return nil, err
		}
		if existing, ok := out[renderedColumn]; ok && existing != renderedMethod {
			return nil, fmt.Errorf("starrocks.aggregations has conflicting methods %q and %q for column %q after rendering", existing, renderedMethod, renderedColumn)
		}
		out[renderedColumn] = renderedMethod
	}
	return out, nil
}
