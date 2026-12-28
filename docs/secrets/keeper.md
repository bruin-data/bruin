# Using Keeper as a Secrets Backend

Bruin supports using [Keeper Secrets Manager](https://docs.keeper.io/en/keeperpam/secrets-manager/overview) as a secrets backend for managing connection credentials. This is controlled via the `--secrets-backend` flag.

## Enabling Keeper

To use Keeper as your secrets backend, pass the flag:

```bash
bruin run --secrets-backend keeper
```

You can also set the backend via environment variable:

```bash
export BRUIN_SECRETS_BACKEND=keeper
bruin run
```

## Configuring the Keeper Connection

Bruin reads Keeper as a device of a Secrets Manager application. In the Keeper Vault:

1. Put Bruin's records in a shared folder.
2. Under **Secrets Manager**, create an application and share that folder with it. Read-only access is enough.
3. Open the application, add a device, choose **Configuration File** as the method, and copy the configuration as Base64 or JSON.

Then pass the configuration to Bruin:

```bash
export BRUIN_KEEPER_CONFIG='<base64 or JSON configuration>'

bruin run --secrets-backend keeper
```

### Environment Variables

Set exactly one of these:

| Variable | Description |
|----------|-------------|
| `BRUIN_KEEPER_CONFIG` | The device configuration, as JSON or base64-encoded JSON. |
| `BRUIN_KEEPER_CONFIG_FILE` | Path to a file with the device configuration. Bruin never writes to it, so it can be a read-only mount. |

The configuration gives access to everything shared with the application, so treat it like a password.

### One-Time Access Tokens

Bruin doesn't accept a one-time access token, because a token only works once and has to be exchanged for a configuration. If you have a token, exchange it with the [Keeper Secrets Manager CLI](https://docs.keeper.io/en/keeperpam/secrets-manager/secrets-manager-command-line-interface):

```bash
export BRUIN_KEEPER_CONFIG=$(ksm init default <token>)
```

### IP Address Lock

Keeper can lock a device to the first IP address that uses it. Turn the lock off when you add the device if Bruin runs from changing addresses, such as CI runners or Kubernetes nodes.

## Storing Secrets in Keeper

Each connection is one **Secure Note** record:

- The record's **title** is the connection name. It is case-sensitive.
- The record's **Secured Note** field is a JSON object with two required fields:
  - `type`: The connection type (must match a valid Bruin connection type)
  - `details`: An object containing the connection-specific configuration

Bruin reads only the Secured Note field. It ignores other record types and the general notes of a record.

### Example: PostgreSQL Connection

Create a Secure Note titled `my-postgres` with this secured note:

```json
{
  "type": "postgres",
  "details": {
    "host": "localhost",
    "port": 5432,
    "username": "myuser",
    "password": "mypassword",
    "database": "mydatabase",
    "schema": "public"
  }
}
```

### Example: Snowflake Connection

Create a Secure Note titled `my-snowflake` with this secured note:

```json
{
  "type": "snowflake",
  "details": {
    "account": "my-account",
    "username": "myuser",
    "password": "mypassword",
    "warehouse": "my-warehouse",
    "database": "my-database",
    "schema": "my-schema"
  }
}
```

### Separating Environments

Keeper allows several records with the same title, but Bruin refuses to choose between two Secure Notes with the title of the connection it needs. To keep the same connection names in several environments, use one shared folder and one application per environment, and give each environment its own application's configuration.

## Listing Connections

`bruin connections list` works without a local `.bruin.yml`:

```bash
bruin connections list --secrets-backend keeper
```

Records without a secured note, secured notes that aren't in the Bruin [format](#storing-secrets-in-keeper), and Secure Notes that share a title are skipped. Run with `--debug` to see which secured notes were skipped and why.

## How It Works

When you run Bruin with `--secrets-backend keeper`:

1. Bruin reads the records shared with the application. Keeper encrypts titles, so there is no way to request a single record by its title.
2. Records are decrypted on your machine and kept in memory for the duration of the run. Changes made in Keeper during a run are picked up by the next one.
3. For each connection referenced in your pipeline, Bruin looks up the Secure Note with that title, then parses and validates it according to the connection type.

Because every shared record is read, share only the folder Bruin needs.

## Troubleshooting

### Record Not Found

```text
record 'my-connection' not found in Keeper Secrets Manager: none of the 4 records shared with the application has this title
```

Check that the title matches the connection name exactly, and that the record is in a folder shared with the application. If the message says 0 records, nothing is shared with it yet.

### Access Denied

```text
failed to read records from Keeper Secrets Manager: access denied; check that the configuration's device still exists ...
```

The device was removed from the application, or it is locked to another IP address. Add a new device and use its configuration.

### Token Not Used Yet

```text
invalid Keeper configuration in BRUIN_KEEPER_CONFIG: its one-time access token hasn't been used yet; ...
```

The configuration was saved before its token was exchanged. Create a new one as described in [One-Time Access Tokens](#one-time-access-tokens), or download a configuration file from the Vault.
