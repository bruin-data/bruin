package pipeline

import "fmt"

// RenderDatabricksConfig renders the Jinja templates in an asset's string-valued Databricks settings.
// Variant builds call it while materializing the variant, and ordinary runs call it from the asset
// mutator so values such as `location_root: "{{ var.root }}"` are resolved before they reach SQL.
// Values without template markers are left untouched, so rendering twice is a no-op for plain values.
// Slices and maps are copied rather than mutated in place because they may be shared with pipeline defaults.
func RenderDatabricksConfig(render RenderFunc, assetName string, cfg *DatabricksConfig) error {
	return renderDatabricksConfig(render, assetName, cfg, true)
}

// renderDatabricksBuildTimeConfig renders the Databricks settings for a variant build. The build-time
// renderer only knows `var` and `variant`, so run-time SQL expressions such as
// `replace_where: "dt >= '{{ start_date }}'"` are left for RenderDatabricksConfig at run time.
func renderDatabricksBuildTimeConfig(render RenderFunc, assetName string, cfg *DatabricksConfig) error {
	return renderDatabricksConfig(render, assetName, cfg, false)
}

func renderDatabricksConfig(render RenderFunc, assetName string, cfg *DatabricksConfig, includeRunTimeExpressions bool) error {
	renderField := func(field, value string) (string, error) {
		return maybeRender(render, fmt.Sprintf("asset[%s].databricks.%s", assetName, field), value)
	}

	fields := []struct {
		name  string
		value *string
	}{
		{"file_format", &cfg.FileFormat},
		{"location", &cfg.Location},
		{"location_root", &cfg.LocationRoot},
	}
	if includeRunTimeExpressions {
		fields = append(fields, struct {
			name  string
			value *string
		}{"replace_where", &cfg.ReplaceWhere})
	}
	for _, f := range fields {
		rendered, err := renderField(f.name, *f.value)
		if err != nil {
			return err
		}
		*f.value = rendered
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

	var err error
	if cfg.LiquidClusteredBy, err = renderSlice("liquid_clustered_by", cfg.LiquidClusteredBy); err != nil {
		return err
	}
	if cfg.BucketedBy, err = renderSlice("bucketed_by", cfg.BucketedBy); err != nil {
		return err
	}
	if cfg.ZOrder, err = renderSlice("zorder", cfg.ZOrder); err != nil {
		return err
	}
	if cfg.TblProperties, err = renderMap("tblproperties", cfg.TblProperties); err != nil {
		return err
	}
	if cfg.Tags, err = renderMap("tags", cfg.Tags); err != nil {
		return err
	}

	if cfg.Schedule != nil {
		schedule := *cfg.Schedule
		if schedule.Cron, err = renderField("schedule.cron", schedule.Cron); err != nil {
			return err
		}
		if schedule.Timezone, err = renderField("schedule.timezone", schedule.Timezone); err != nil {
			return err
		}
		if schedule.Every, err = renderField("schedule.every", schedule.Every); err != nil {
			return err
		}
		cfg.Schedule = &schedule
	}

	if len(cfg.Grants) > 0 {
		grants := make(map[string][]string, len(cfg.Grants))
		for priv, principals := range cfg.Grants {
			if grants[priv], err = renderSlice(fmt.Sprintf("grants[%s]", priv), principals); err != nil {
				return err
			}
		}
		cfg.Grants = grants
	}

	return nil
}
