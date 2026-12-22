package pipeline

import "fmt"

// RenderSnowflakeConfig renders the Jinja templates in an asset's string-valued Snowflake settings.
// Variant builds call it while materializing the variant, and ordinary runs call it from the asset
// mutator so values such as `warehouse: "{{ var.warehouse }}"` are resolved before they reach SQL.
// Values without template markers are left untouched, so rendering twice is a no-op for plain values.
func RenderSnowflakeConfig(render RenderFunc, assetName string, cfg *SnowflakeConfig) error {
	fields := []struct {
		name  string
		value *string
	}{
		{"warehouse", &cfg.Warehouse},
		{"external_volume", &cfg.ExternalVolume},
		{"base_location", &cfg.BaseLocation},
		{"query_tag", &cfg.QueryTag},
		{"target_lag", &cfg.TargetLag},
		{"refresh_mode", &cfg.RefreshMode},
		{"initialize", &cfg.Initialize},
		{"row_access_policy", &cfg.RowAccessPolicy},
	}
	for _, f := range fields {
		rendered, err := maybeRender(render, fmt.Sprintf("asset[%s].snowflake.%s", assetName, f.name), *f.value)
		if err != nil {
			return err
		}
		*f.value = rendered
	}

	if len(cfg.Tags) > 0 {
		tags := make(map[string]string, len(cfg.Tags))
		for key, value := range cfg.Tags {
			rendered, err := maybeRender(render, fmt.Sprintf("asset[%s].snowflake.tags[%s]", assetName, key), value)
			if err != nil {
				return err
			}
			tags[key] = rendered
		}
		cfg.Tags = tags
	}

	if len(cfg.Grants) > 0 {
		// Copy rather than mutate in place: the role slices may be shared with pipeline defaults.
		grants := make(map[string][]string, len(cfg.Grants))
		for priv, roles := range cfg.Grants {
			renderedRoles := make([]string, len(roles))
			for i, role := range roles {
				rendered, err := maybeRender(render, fmt.Sprintf("asset[%s].snowflake.grants[%s][%d]", assetName, priv, i), role)
				if err != nil {
					return err
				}
				renderedRoles[i] = rendered
			}
			grants[priv] = renderedRoles
		}
		cfg.Grants = grants
	}

	return nil
}
