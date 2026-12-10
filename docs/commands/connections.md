# Connections

Bruin has various commands to handle connections via its CLI.

Bruin CLI offers convenience methods to manage connections when using `.bruin.yml` as our [secrets backend](../secrets/overview.md).

An explicit `--config-file` path (also supported through `BRUIN_CONFIG_FILE`) must exist unless configuration is supplied through `BRUIN_CONFIG_FILE_CONTENT`; a missing file returns an error. Without a specified path, the default `.bruin.yml` is still created when needed.

## List Connections

To list all the connections in the `.bruin.yml` file, run the following command:

```bash
bruin connections list
```

The output will look like this. `FILLED FIELDS` lists the names of the fields that are set on each connection, never their values:

```plaintext
Environment: default
+---------+-----------+------------------------+
| TYPE    | NAME      | FILLED FIELDS          |
+---------+-----------+------------------------+
| generic | MY_SECRET | value                  |
| gorgias | my_conn   | api_key, domain, email |
+---------+-----------+------------------------+

Environment: someother
+---------+-----------+---------------+
| TYPE    | NAME      | FILLED FIELDS |
+---------+-----------+---------------+
| generic | MY_SECRET | value         |
+---------+-----------+---------------+
```

### Listing from a secrets backend

With `--secrets-backend vault`, `aws`, `azure` or `gcp`, connections are listed directly from the secrets backend instead of `.bruin.yml`, so no local config file or git repository is required:

```bash
bruin connections list --secrets-backend vault -o json
```

This uses the same settings as `bruin run` for that backend, and the credentials must be allowed to list secrets in addition to reading them:

- [Vault](../secrets/vault.md#listing-secrets): **list** on the keys under `BRUIN_VAULT_PATH`.
- [AWS Secrets Manager](../secrets/aws-secrets-manager.md#listing-connections): `secretsmanager:ListSecrets`. Only secrets under `BRUIN_AWS_SECRET_PREFIX` are listed, if set.
- [Azure Key Vault](../secrets/azure-key-vault.md#listing-connections): the **List** secret permission (included in **Key Vault Secrets User**). Only secrets under `BRUIN_AZURE_SECRET_PREFIX` are listed, if set.
- [GCP Secret Manager](../secrets/gcp-secret-manager.md#listing-connections): `secretmanager.secrets.list` on the project (included in `roles/secretmanager.viewer`, not in `roles/secretmanager.secretAccessor`). Only secrets under `BRUIN_GCP_SECRET_PREFIX` are listed, if set.

For AWS, Azure and GCP, secrets that aren't in the Bruin secret format are skipped.

> [!NOTE]
> The `doppler` backend doesn't support listing and returns an "unsupported" error for `connections list`.

### Listing settings as written

With `-o json`, connections show the values Bruin uses: `${VAR}` references are replaced, relative paths are made absolute, and the contents of a Snowflake or GCP key file are read in. A tool that shows connections for editing, and saves them back with `connections delete` and `connections add`, would then write those values into `.bruin.yml`.

Add `--as-written` to get the settings as the file writes them instead:

```bash
bruin connections list -o json --env dev --as-written
```

```json
{"dev":{"connections":{"postgres":[{"name":"pg","host":"db.internal","port":5432,"password":"${PG_PASSWORD}"}]}}}
```

Text settings keep the file's own text, such as `${VAR}` references and relative paths, and key files aren't read. Names, numbers and other settings that aren't text show their values. Without a config file, as with a secrets backend, the settings show as loaded.

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--output`, `-o` | str | `plain` | Output format: `plain` or `json`. |
| `--environment`, `-e`, `--env` | str | - | The environment to list connections for. |
| `--config-file` | str | - | The path to the .bruin.yml file. |
| `--as-written` | bool | `false` | With `-o json`, show text settings as the config file writes them, keeping `${VAR}` references and relative paths. See [Listing settings as written](#listing-settings-as-written). |
| `--secrets-backend` | str | - | List connections from a secrets backend instead of `.bruin.yml`. Supported: `vault`, `aws`, `azure`, `gcp`. |

## Add Connection

### Interactive mode

When run without flags in a terminal, `bruin connections add` launches an interactive wizard that walks you through:

1. Selecting an environment
2. Entering a connection name
3. Choosing a connection type (with search/filter)
4. Filling in the credential fields for that type

```bash
bruin connections add
```

### Flag-based mode

You can also provide all parameters via flags for scripting and CI/CD usage:

```bash
bruin connections add --env someother --type generic --name MY_SECRET --credentials '{"value": "someothersecret"}'
```

This will add the connection to the `.bruin.yml` file and the connection will be available in the given environment.

The parameter after `--credentials` is the value of the connection in JSON format, as you would write it in the `.bruin.yml` file. For further reference, you can check the [Connections](/core-concepts/connections) documentation.

> [!INFO]
> When using flags, all four of `--env`, `--name`, `--type`, and `--credentials` must be provided together. Providing only some of them will result in an error.

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--environment`, `-e`, `--env` | str | - | The name of the environment to add the connection to. |
| `--name` | str | - | The name of the connection. |
| `--type` | str | - | The type of the connection. |
| `--credentials` | str | - | The JSON object containing the credentials. |
| `--config-file` | str | - | The path to the .bruin.yml file. |

### Example: a GCP connection

```bash
bruin connections add \
    --env default \
    --type google_cloud_platform \
    --name MY_GCP_CONNECTION \
    --credentials '{"project_id": "my-gcp-project", "service_account_file": "path/to/service/account/file.json"}'
```

### Example: a generic secret

```bash
bruin connections add \
    --env staging \
    --type generic \
    --name MY_SECRET \
    --credentials '{"value": "secret-password"}'
```

## Delete Connection

To delete a connection from a specific environment, use the following command:

```bash
bruin connections delete --env staging --name MY_SECRET
```

You can define a different path for the repo with an extra argument if you'd like:

```bash
bruin connections delete --env staging --name MY_SECRET <path-to-repo>
```

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--environment`, `-e`, `--env` | str | - | The environment to delete the connection from. |
| `--name`, `-n` | str | - | The name of the connection to delete. |
| `--output`, `-o` | str | `plain` | Output format: `plain` or `json`. |
| `--config-file` | str | - | The path to the .bruin.yml file. |

### Example

Delete a connection named "test-connection" from the "staging" environment:

```bash
bruin connections delete -e staging -n test-connection -o json
```

## List Vaults

To list the vaults you can link connections to with `bruin_external_vault`, together with the link prefix for each:

```bash
bruin connections vaults
```

```
op://z9x8c7         Clients/Acme
op://Private        Private
op://acme_dev   acme_dev
```

Each vault is linked by its name. A vault whose name another vault shares, or that can't be used in a link, such as one containing `/`, is linked by its ID instead. The command runs `op vault list`, so 1Password may ask you to approve access.

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--provider` | str | `op` | The vault provider. `op` (1Password) is the only one so far. |
| `--output`, `-o` | str | `plain` | Output format: `plain` or `json`. |

With `-o json`, each vault has an `id`, a `name` and the `uri` to use in `bruin_external_vault`, followed by `/<item>`:

```json
[{"id":"q2w3e4","name":"Private","uri":"op://Private"}]
```

### Create a vault

To create a vault for your connections' items:

```bash
bruin connections vaults create --name "Bruin Demo"
```

```
Created the vault 'Bruin Demo'. Link connections to its items with op://Bruin Demo/<item>.
Only you can open it for now; share it with your team in the provider.
```

With `-o json`, it prints the new vault like `bruin connections vaults -o json` does: `{"id":"...","name":"Bruin Demo","uri":"op://Bruin Demo"}`. Links name the vault, so the name can't contain `/` or start with `-`, and Bruin refuses a name another vault already has. The command runs `op vault create`, so 1Password may ask you to approve access, and on a business account you need permission to create vaults. Who else can open the vault is managed in 1Password.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--name`, `-n` | str | - | The name of the vault. |
| `--provider` | str | `op` | The vault provider. `op` (1Password) is the only one so far. |
| `--output`, `-o` | str | `plain` | Output format: `plain` or `json`. |

## Move a Connection to a Vault

To move a connection's settings into a new 1Password item and link the connection to it:

```bash
bruin connections move-to-vault --env dev --name analytics_pg --vault op://acme_dev --dry-run
bruin connections move-to-vault --env dev --name analytics_pg --vault op://acme_dev --yes
```

To move several connections in one run, repeat `--name`, or use `--all` for every connection of the environment that isn't linked yet:

```bash
bruin connections move-to-vault --env dev --all --vault op://acme_dev --dry-run
bruin connections move-to-vault --env dev --name analytics_pg --name events_pg --vault op://acme_dev --yes
```

Bruin plans every connection first and asks once, then moves them one after another in the same process, so 1Password asks you to approve access once for the whole run. A connection that can't move is skipped with the reason, and a failed move doesn't stop the others.

The item is called `<environment>_<connection>`. `--dry-run` lists the settings that would move and the ones that stay in `.bruin.yml`, with the reason, without contacting 1Password. See [1Password](../secrets/1password.md#moving-a-connection-into-1password) for what stays and how the move works.

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--environment`, `-e`, `--env` | str | - | The environment of the connection. |
| `--name`, `-n` | str | - | The name of a connection to move. Repeat it to move several. |
| `--all` | bool | `false` | Move every connection of the environment that isn't linked yet, instead of naming them. |
| `--vault` | str | - | The vault to create the item in, such as `op://acme_dev`. |
| `--dry-run` | bool | `false` | Show the plan without changing anything. |
| `--yes`, `-y` | bool | `false` | Move without asking; required without a terminal. |
| `--output`, `-o` | str | `plain` | Output format: `plain` or `json`. |
| `--config-file` | str | - | The path to the `.bruin.yml` file. |

With `-o json`, `--dry-run` prints the plan: `environment`, `name`, `type`, `bruin_external_vault`, `moves` and `stays`, each setting with its `name`, whether it is a `secret`, and for settings that stay the `reason`, and `warnings`.

With several connections, `-o json` prints one object: `--dry-run` gives `{"plans": [...], "skipped": [...]}`, and moving gives `{"moved": [...], "failed": [...], "skipped": [...]}`, each entry with the connection's `name` and either its link, attached files and warnings, or its `error`. The command exits with 1 if a move failed or a connection named with `--name` was skipped.

## Test Connection

To test if a connection is valid, you can use the test command. This command runs a simple validation check for the connection.

```bash
bruin connections test --name <connection-name> [--env <environment>]
```

If no environment flag (`--env`) is provided, the default environment from our `.bruin.yml` will be used.

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--name`, `-n` | str | - | The name of the connection to test. |
| `--environment`, `-e`, `--env` | str | - | The environment to use. |
| `--output`, `-o` | str | `plain` | Output format: `plain` or `json`. |
| `--config-file` | str | - | The path to the `.bruin.yml` file. |

### Examples

Test a connection in the default environment:

```bash
bruin connections test --name my-bigquery-conn
```

Test a connection in a specific environment:

```bash
bruin connections test --name my-snowflake-conn --env production
```

You can also get the output in JSON format:

```bash
bruin connections test --name my-postgres-conn --env staging --output json
```
