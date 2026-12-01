# 1Password

::: warning Experimental
Reading connection settings from 1Password is experimental and may change.
:::

A connection in [`.bruin.yml`](./bruinyml) can read some or all of its settings from a [1Password](https://1password.com/) item, so secrets don't have to be written in the file. Unlike the [`--secrets-backend`](./overview) options, this works per connection: everything else in `.bruin.yml` stays as it is.

## Requirements

Bruin reads items with the [1Password CLI](https://developer.1password.com/docs/cli/get-started/) (`op`), so `op` must be installed and signed in. The simplest way is to turn on **Settings → Developer → Integrate with 1Password CLI** in the 1Password desktop app; 1Password then asks you to approve access when Bruin first reads an item. Any other way `op` can sign in, such as a service account token, works too.

## Linking a connection to an item

Add `bruin_external_vault` to the connection and remove the settings that are now in the item:

```yaml
environments:
  default:
    connections:
      postgres:
        - name: analytics_pg
          database: analytics
          bruin_external_vault: op://Employee/analytics-postgres
```

The link is `op://<vault>/<item>`, using the vault and item names as they appear in 1Password, or their IDs. Each connection in each environment can point to its own item.

To add a linked connection from the command line, pass the link with the other settings:

```bash
bruin connections add --env default --name analytics_pg --type postgres \
  --credentials '{"database": "analytics", "bruin_external_vault": "op://Employee/analytics-postgres"}'
```

## How item fields are matched

Each field of the item whose label is a setting name is used for that setting, for example a field labelled `password` sets `password`.

- Labels are matched ignoring case, and spaces or dashes count as underscores: `Password` and `pool max conns` both match.
- 1Password's built-in labels `server` and `hostname` set `host`, so a 1Password **Database** item works as it is.
- Fields that match no setting, such as notes, are ignored.
- A setting can't be both in `.bruin.yml` and in the item, and two fields can't set the same setting. Bruin reports either case as an error, without showing the values.
- Relative file paths read from the item, such as a DuckDB `path`, are resolved against the folder of `.bruin.yml`, like paths written in the file.
- Settings that point to a credential file, such as `service_account_file` or `private_key_path`, can't come from the item. Store the file's contents instead, in `service_account_json` or `private_key`.

## When Bruin contacts 1Password

Bruin reads an item only when a command opens that connection, for example when running an asset that uses it or testing it with `bruin connections test`. Commands that don't open connections, such as `render`, `lineage`, `validate --fast` and `connections list`, never contact 1Password. Each item is read at most once per command.

- `bruin validate` without `--fast` dry-runs queries, so it reads the items of the connections those queries use.
- `bruin run` also reads the items of every connection used anywhere in the pipeline, even when running a single asset. Values read from an item are hidden in the run's output and log file as soon as they are read. `--mask-credentials=false` turns this off.

Values read from 1Password are never written back to `.bruin.yml`, and commands that change other connections or environments keep each link as it is.

`bruin connections list -o json` shows each linked connection's `bruin_external_vault`, but never the values that come from the item. To change a linked connection with `bruin connections delete` and `bruin connections add`, pass `bruin_external_vault` again in `--credentials`; without it, the connection is saved without its link.

## Settings to keep in `.bruin.yml`

Some settings are read straight from `.bruin.yml` without opening the connection, so keep them in the file:

- `database`, `catalog` and `project_id`, used by column lineage
- `max_concurrent_assets`
- `use_cloud`
- `query_results_path` for Athena, and `cluster` for ClickHouse

Values in the item are used as they are: `${ENV_VAR}` references in them are not expanded.
