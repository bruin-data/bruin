# Patch Command

The `patch` command provides utilities for updating asset metadata and dependencies. It has two subcommands: `fill-asset-dependencies` and `fill-columns-from-db`.

## Subcommands

### fill-asset-dependencies

The command adds missing upstream dependencies based on each asset's SQL. It skips tables that already depend on the asset through declared execution dependencies, since adding them would create a cycle. An explicit `depends: []` skips the asset. Remove the empty list to let the command fill its dependencies.

If ordinary and full-refresh runs require different upstreams, the command reports the conflict and leaves the asset file unchanged. For variant pipelines, pass `--variant <name>`. The command preserves templated upstream names and reports an error if other variants need different source assets.

Bruin checks that it can resolve the same dependencies without variables you can override with `--var`. If the query, its pre hooks, the pipeline macros or an upstream name use those values, the command leaves the file unchanged and reports an error. For a query such as <code v-pre>SELECT * FROM {{ var.source }}</code>, leave `depends` out so each run uses its own source. Variables set by a variant take precedence over `--var` and remain available during this check.

**Flags:**

| Flag                 | Alias | Description                                                                 |
|----------------------|-------|-----------------------------------------------------------------------------|
| `--output [format]`  | `-o`  | Specifies the output type, possible values: `plain`, `json`. Default: `plain` |

**Example:**

```bash
# Update dependencies for a single asset
bruin patch fill-asset-dependencies path/to/asset.yml

# Update dependencies for all assets in a pipeline
bruin patch fill-asset-dependencies path/to/pipeline
```

**Example output (JSON):**

```json
{
    "status": "success",
    "skipped_assets": 0,
    "updated_assets": 2,
    "failed_assets": 0,
    "processed_assets": 2
}
```

### fill-columns-from-db

Retrieves column metadata from the database and updates the asset's column definitions. For existing assets, it only adds new columns that don't already exist.

**Flags:**

| Flag                 | Alias | Description                                                                 |
|----------------------|-------|-----------------------------------------------------------------------------|
| `--output [format]`  | `-o`  | Specifies the output type, possible values: `plain`, `json`. Default: `plain` |
| `--environment`      | `-e`  | Target environment name as defined in .bruin.yml                            |
| `--connection`       | `-c`  | Override the connection used to read the schema. Defaults to the asset's destination connection. Useful when you want to seed columns from a source database (e.g. when copying MSSQL → MSSQL and you want to clone the source table's schema). |

**Example:**

```bash
# Update columns for a single asset
bruin patch fill-columns-from-db path/to/asset.yml 

# Update columns for all assets in a pipeline
bruin patch fill-columns-from-db path/to/pipeline 

# Fill columns from a specific connection (e.g. the source database)
bruin patch fill-columns-from-db --connection my_postgres path/to/asset.yml
```

**Example output (JSON):**

```json
{
    "status": "partial",
    "skipped_assets": 1,
    "updated_assets": 2,
    "failed_assets": 1,
    "processed_assets": 4
}
```

**Status values:**

- `success`: All assets were successfully updated
- `partial`: Some assets were updated, some failed or were skipped
- `failed`: All assets failed to update
- `skipped`: No assets needed updates

**Notes:**

- Column names are compared case-insensitively to prevent duplicates
- Existing column metadata (descriptions, checks, etc.) is preserved
