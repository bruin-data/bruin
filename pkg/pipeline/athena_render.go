package pipeline

import "fmt"

// RenderAthenaConfig renders the Jinja templates in an asset's string-valued Athena settings.
// Variant builds call it while materializing the variant, and ordinary runs and `bruin render`
// call it so values such as `location: "s3://bucket/{{ var.env }}/orders"` are resolved before
// they reach SQL. Values without template markers are left untouched, so rendering twice is a
// no-op for plain values. Slices and maps are copied rather than mutated in place because they
// may be shared with pipeline defaults.
func RenderAthenaConfig(render RenderFunc, assetName string, cfg *AthenaConfig) error {
	renderField := func(field, value string) (string, error) {
		return maybeRender(render, fmt.Sprintf("asset[%s].athena.%s", assetName, field), value)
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

	fields := []struct {
		name  string
		value *string
	}{
		{"location", &cfg.Location},
		{"table_type", &cfg.TableType},
		{"format", &cfg.Format},
		{"write_compression", &cfg.WriteCompression},
		{"workgroup", &cfg.Workgroup},
	}
	for _, f := range fields {
		rendered, err := renderField(f.name, *f.value)
		if err != nil {
			return err
		}
		*f.value = rendered
	}

	var err error
	if cfg.PartitionedBy, err = renderSlice("partitioned_by", cfg.PartitionedBy); err != nil {
		return err
	}
	if cfg.BucketedBy, err = renderSlice("bucketed_by", cfg.BucketedBy); err != nil {
		return err
	}
	if len(cfg.TableProperties) > 0 {
		props := make(map[string]string, len(cfg.TableProperties))
		for key, value := range cfg.TableProperties {
			if props[key], err = renderField(fmt.Sprintf("table_properties[%s]", key), value); err != nil {
				return err
			}
		}
		cfg.TableProperties = props
	}

	return nil
}
