package pipeline

import "fmt"

// RenderDuckDBConfig renders the Jinja templates in an asset's string-valued DuckDB settings.
// Variant builds call it while materializing the variant, and ordinary runs and `bruin render`
// call it so values such as `location: "s3://bucket/{{ var.env }}/orders"` are resolved before
// they reach SQL. Values without template markers are left untouched, so rendering twice is a
// no-op for plain values. Slices and maps are copied rather than mutated in place because they
// may be shared with pipeline defaults.
func RenderDuckDBConfig(render RenderFunc, assetName string, cfg *DuckDBConfig) error {
	return renderDuckDBConfig(render, assetName, cfg, true)
}

// renderDuckDBBuildTimeConfig renders the DuckDB settings for a variant build. The build-time
// renderer only knows `var` and `variant`, so values that commonly reference run-time context,
// such as `location: "out/{{ start_date }}/orders.parquet"`, COPY options, and attach paths, are
// left for RenderDuckDBConfig at run time.
func renderDuckDBBuildTimeConfig(render RenderFunc, assetName string, cfg *DuckDBConfig) error {
	return renderDuckDBConfig(render, assetName, cfg, false)
}

func renderDuckDBConfig(render RenderFunc, assetName string, cfg *DuckDBConfig, includeRunTimeFields bool) error {
	renderField := func(field, value string) (string, error) {
		return maybeRender(render, fmt.Sprintf("asset[%s].duckdb.%s", assetName, field), value)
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
		{"format", &cfg.Format},
		{"delimiter", &cfg.Delimiter},
	}
	if includeRunTimeFields {
		fields = append(fields, struct {
			name  string
			value *string
		}{"location", &cfg.Location})
	}
	for _, f := range fields {
		rendered, err := renderField(f.name, *f.value)
		if err != nil {
			return err
		}
		*f.value = rendered
	}

	var err error
	if cfg.PartitionBy, err = renderSlice("partition_by", cfg.PartitionBy); err != nil {
		return err
	}
	if cfg.Extensions, err = renderSlice("extensions", cfg.Extensions); err != nil {
		return err
	}
	if includeRunTimeFields {
		if cfg.Options, err = renderMap("options", cfg.Options); err != nil {
			return err
		}
	}
	if cfg.Settings, err = renderMap("settings", cfg.Settings); err != nil {
		return err
	}

	if len(cfg.Attach) > 0 {
		attach := make([]DuckDBAttach, len(cfg.Attach))
		for i, att := range cfg.Attach {
			prefix := fmt.Sprintf("attach[%d]", i)
			if includeRunTimeFields {
				if att.Path, err = renderField(prefix+".path", att.Path); err != nil {
					return err
				}
			}
			if att.Alias, err = renderField(prefix+".alias", att.Alias); err != nil {
				return err
			}
			if att.Type, err = renderField(prefix+".type", att.Type); err != nil {
				return err
			}
			attach[i] = att
		}
		cfg.Attach = attach
	}

	return nil
}
