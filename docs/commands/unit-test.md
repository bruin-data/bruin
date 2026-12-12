# `unit-test` Command

`bruin unit-test` runs an asset's [unit tests](/quality/unit-tests). Each test replaces the tables the query reads with inline fixture CTEs and runs one read-only `SELECT` — either against the asset's configured warehouse connection (`engine: warehouse`, the default) or locally in an isolated in-memory DuckDB instance via SQL transpilation (`engine: duckdb`, requiring no warehouse credentials).

For how to write unit tests (the `unit_tests:` block, `engine:`, inputs, shared fixtures, CTE assertions, and freezing time), see the [Unit Tests](/quality/unit-tests) guide. This page covers the command itself.

## Usage

```bash
bruin unit-test [FLAGS] [path]
```

The path is optional and behaves like `bruin validate`:

- **No path or a directory** runs the unit tests of every pipeline found beneath it. With no path it defaults to the current directory, so running `bruin unit-test` from a repo root tests the whole repo — convenient in CI.
- **A single asset file** runs only that asset's `unit_tests:`.

The command exits non-zero if any test fails.

## Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--engine` | str | - | Override the execution engine for all tests (`warehouse` or `duckdb`). When omitted, each test uses its own `engine:` setting (defaulting to `warehouse`). |
| `--environment` | str | default environment | The environment from `.bruin.yml` to use for `warehouse`-engine tests. Loaded lazily only when a warehouse test runs. |
| `--var` | str | - | Override a pipeline variable for the run. Same syntax as `bruin run`'s `--var`; repeatable. |
| `--start-date` | str | Beginning of the previous UTC day | Start date passed to the asset's Jinja render. |
| `--end-date` | str | End of the previous UTC day | End date passed to the asset's Jinja render. |
