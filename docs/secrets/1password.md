# 1Password

::: warning Experimental
Reading connection settings from 1Password is experimental and may change.
:::

A connection in [`.bruin.yml`](./bruinyml) can read some or all of its settings from a [1Password](https://1password.com/) item, so secrets don't have to be written in the file. Unlike the [`--secrets-backend`](./overview) options, this works per connection: everything else in `.bruin.yml` stays as it is.

## Requirements

Bruin v0.11.845 or later. Key files attached to an item, and moving them with `move-to-vault`, need v0.11.846 or later.

Bruin reads items with the [1Password CLI](https://developer.1password.com/docs/cli/get-started/) (`op`), so `op` must be installed and signed in. The simplest way is to turn on **Settings → Developer → Integrate with 1Password CLI** in the 1Password desktop app; 1Password then asks you to approve access when Bruin first reads an item. Any other way `op` can sign in, such as a service account token, works too.

### Scripts, CI and other tools

- Without a terminal, for example when another tool or a CI job runs Bruin, `op` can't ask for a password, so Bruin gives it no input and `op` fails right away instead of waiting. Approval in the 1Password desktop app still works.
- For CI and other unattended runs, set `OP_SERVICE_ACCOUNT_TOKEN` to a [service account](https://developer.1password.com/docs/service-accounts/) token. `op` then reads items without any prompt.
- Each call to `op` is stopped after 2 minutes, for example when a 1Password prompt is never answered, and Bruin reports which step timed out.
- If you are signed in to several 1Password accounts, set `OP_ACCOUNT` to the one to read from.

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

The link is `op://<vault>/<item>`, using the vault and item names as they appear in 1Password, or their IDs. `bruin connections vaults` lists the vaults you can use, with the start of the link for each. `bruin connections vaults create --name <name>` creates a new one; only you can open it until you share it in 1Password. Each connection in each environment can point to its own item.

To add a linked connection from the command line, pass the link with the other settings:

```bash
bruin connections add --env default --name analytics_pg --type postgres \
  --credentials '{"database": "analytics", "bruin_external_vault": "op://Employee/analytics-postgres"}'
```

## Moving a connection into 1Password

To see what moving a connection into 1Password would do, without changing anything or contacting 1Password:

```bash
bruin connections move-to-vault --env dev --name analytics_pg --vault op://acme_dev --dry-run
```

The item is called `<environment>_<connection>`, here `dev_analytics_pg`. Every setting written in the connection's entry moves, except the ones Bruin can't read from an item, which stay in `.bruin.yml` with the reason: `max_concurrent_assets` and `use_cloud`, paths on this machine other than key files, `${ENV_VAR}` values, values with a YAML tag such as `!!binary`, and anything shared with other parts of the file through YAML anchors. Settings that are empty, `0` or `false` count as not set and aren't listed. If another environment already links to the same vault, a warning says that anyone who can open it can read both environments' connections.

A key file the connection points to, such as `service_account_file: keys/bq.json` or a Snowflake `private_key_path`, moves too: the file is attached to the item and its setting is replaced by a field naming the attachment, as described in [Key files attached to the item](#key-files-attached-to-the-item). The file must be text and at most 1 MiB, and its path absolute or one Bruin resolves itself, such as a relative `service_account_file` or `private_key_path`; otherwise the setting stays in `.bruin.yml` with the reason. Bruin doesn't delete your local copy; delete it yourself once nothing else uses it.

Without `--dry-run`, Bruin shows the plan and asks before moving; `--yes` skips the question, and is required when there is no terminal. Then it:

1. checks that the vault has no item with that name,
2. creates the item, tagged `bruin`, with secrets as concealed fields; the values go to `op` over standard input, never as command arguments, and key files are attached by their path,
3. reads the item back and compares every value, including each attached key,
4. replaces the moved settings in `.bruin.yml` with the link. Like every command that edits `.bruin.yml`, it keeps the other values, `${ENV_VAR}` references and comments, and writes text shared through YAML anchors out in full.

If a step after creating the item fails, `.bruin.yml` is left as it was and the error names the new item, which then holds a copy of the settings. Bruin never deletes items. The settings used by lineage and render are remembered as soon as the move succeeds.

To have an AI agent do the move, install the `move-secrets-to-1password` skill with [`bruin ai skills move-secrets-to-1password`](../commands/ai-skills.md). It follows the steps above, waits for your approval before moving, and never calls `op` or edits `.bruin.yml` itself.

## How item fields are matched

Each field of the item whose label is a setting name is used for that setting, for example a field labelled `password` sets `password`.

- Labels are matched ignoring case, and spaces or dashes count as underscores: `Password` and `pool max conns` both match.
- 1Password's built-in labels `server` and `hostname` set `host`, so a 1Password **Database** item works as it is.
- Fields that match no setting, such as notes, are ignored.
- A setting that has a value in `.bruin.yml` can't also come from the item, and two fields can't set the same setting. Bruin reports either case as an error, without showing the values. A setting left empty, `false` or `0` in `.bruin.yml` counts as not set, so the item can fill it.
- Paths on your machine can't come from the item: local files such as `service_account_file`, `private_key_path`, the `ssl_*_path` settings, an Oracle `wallet` or a DuckDB `path`, and folders such as `temp_directory`. The item can set anything about the connection, including `ssl_mode`, an AWS `profile` or `use_application_default_credentials`, but not make Bruin read or write files on the machine, and a path wouldn't exist on a teammate's machine anyway. Keep paths in `.bruin.yml`, or store the file in the item instead, as a `service_account_json` or `private_key` field or as an [attached file](#key-files-attached-to-the-item).

### Key files attached to the item

A key file attached to the item can set the connection's key. Give the item a field named after the setting that would hold the file's path, with the attachment's name as its value:

| Field | Value | Sets |
|-------|-------|------|
| `service_account_file` | `keyfile.json` | `service_account_json`, from the attached `keyfile.json` |
| `private_key_path` | `rsa_key.p8` | `private_key`, from the attached `rsa_key.p8` |

The field only picks one of the item's own attachments; it never becomes a path on your machine.

- Attachments no field names are ignored and never downloaded.
- This works for settings that point to a key file and have a setting for the key's contents. Any other path field, or one whose value names no attachment, is refused like any path setting.
- An attachment must be text and at most 1 MiB, and its name may contain only letters, digits, spaces, `-`, `_` and `.`.
- A key from an attachment and a field can't set the same setting.

Anyone who can edit an item decides where its connection points, such as its host, account or bucket, just like anyone who can edit `.bruin.yml`. Share a vault only with people you would let change your connections.

## When Bruin contacts 1Password

Bruin reads an item only when a command opens that connection, for example when running an asset that uses it or testing it with `bruin connections test`. Commands that don't open connections, such as `render`, `lineage`, `validate --fast` and `connections list`, never contact 1Password. Each item is read at most once per command.

- `bruin validate` without `--fast` dry-runs queries, so it reads the items of the connections those queries use.
- `bruin run` hides values read from an item in the run's output and log file as soon as they are read. To do that it also reads, before the run starts, the items of every connection used anywhere in the pipeline, even when running a single asset. `--mask-credentials=false` turns both off.

Values read from 1Password are never written back to `.bruin.yml`, and commands that change other connections or environments keep each link as it is.

To change a linked connection with `bruin connections delete` and `bruin connections add`, pass `bruin_external_vault` again in `--credentials`; without it, the connection is saved without its link.

## Settings to keep in `.bruin.yml`

`max_concurrent_assets` and `use_cloud` are read before any connection is opened, so keep them in the file.

## Settings used by lineage and render

Lineage and `bruin render` read a few settings without opening the connection: `database`, `catalog` and `project_id` for column lineage, `query_results_path` for Athena, `cluster` for ClickHouse and `storage_uri` for BigQuery Iceberg tables. They can live in the item.

Each time Bruin reads an item, it remembers those settings, and only those, in `external_vault_previews.json` in Bruin's home folder (`~/.bruin`, or `BRUIN_HOME`). On macOS and Linux the file is readable only by you. Lineage and render use them from there, so they never contact 1Password. Until Bruin has read the item once, for example with `bruin connections test`, they go without them. After a change in 1Password, they use the old value until Bruin next reads the item. Settings are remembered per 1Password account only when `OP_ACCOUNT` picks the account.

The Bruin Cloud connection (`bruin`) can be linked too: the cloud commands read its `api_token`, and `api_url` or `team` if the item sets them, from the item. `bruin cloud login --repo` can't write a new token into a linked connection; sign in with `--global`, or save the new token in the item yourself.

Connections read from a secrets backend with `--secrets-backend` can't be linked either.

Values in the item are used as they are: `${ENV_VAR}` references in them are not expanded.
