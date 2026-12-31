# `cloud` Command

Run Bruin Cloud commands from your terminal:

```bash
bruin cloud <subcommand> [flags]
```

## Authentication

[Sign in to Cloud](./login), then run a command:

```bash
bruin cloud login
bruin cloud projects list
```

In a Git repository, login offers to create `.bruin.yml` if it is missing. Outside a Git repository, or to sign in across projects, use `bruin cloud login --global`.

For CI or an existing API token, set `BRUIN_CLOUD_API_KEY` or pass `--api-key`:

```bash
export BRUIN_CLOUD_API_KEY="your-api-key-here"
bruin cloud projects list
```

Authentication priority is `--api-key` → `BRUIN_CLOUD_API_KEY` → [act-as session](#act-as) → repository login → global login. Run `bruin cloud auth status` to check which one you are using. If several environments have a `bruin` connection, Cloud commands use the one in `default_environment`; pick another with `--environment` (or `--env`). Cloud commands read the `.bruin.yml` at the Git repository root, or the file named by `--config-file` or `BRUIN_CONFIG_FILE`.

To save an existing token for a repository, add a `bruin` connection to its `.bruin.yml`:

```yaml
# .bruin.yml
environments:
  default:
    connections:
      bruin:
        - name: "cloud"
          api_token: "your-api-key-here"
          team: "acme" # optional: the team (company prefix) this connection acts on
```

`team` is optional. Set it when the token belongs to more than one team and this repository should always act on one of them. A `--team` flag still overrides it. See [how the team is resolved](#config).

To keep the token in 1Password instead, link the connection with `bruin_external_vault: op://<vault>/<item>` and put `api_token` in the item; see [1Password](/secrets/1password). Check the token with `bruin connections test --name cloud`, which reads the token's permissions like [`cloud permissions`](#permissions).

Then run Cloud commands from that repository:

```bash
bruin cloud projects list
```

## Global Flags

These flags are available on Cloud API subcommands. `cloud login` and `cloud logout` have their own flags; see [login options](./login#options) and [Sign out](./login#sign-out).

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--api-key` | str | - | Bruin Cloud API key. Also reads from `BRUIN_CLOUD_API_KEY` env var or `.bruin.yml`. |
| `--team` | str | - | Act on this team (company prefix) instead of your current team. Also reads from `BRUIN_CLOUD_TEAM`. Only applies to personal API keys, and only for teams you belong to. Omit it to fall back to the `team` on the repository's `bruin` connection, then the default set with [`cloud config set-team`](#config). |
| `--environment`, `--env` | str | `default_environment` | The `.bruin.yml` environment whose `bruin` connection to use when several environments have one. |
| `--config-file` | str | `.bruin.yml` at the Git repository root | The `.bruin.yml` file to read the `bruin` connection and default team from. Also reads from `BRUIN_CONFIG_FILE`. `cloud login` and `cloud logout` take it too. |
| `--output`, `-o` | str | `plain` | Output format: `plain` or `json`. Use `json` for scripting. |

## Subcommands

### `login`

Sign in through your browser:

```bash
bruin cloud login
```

See the [login instructions](./login) for repository and global login options.

### `logout`

Choose a repository or global login to sign out of:

```bash
bruin cloud logout
```

Use a flag to skip the selection menu:

```bash
bruin cloud logout --repo
bruin cloud logout --global
```

By default, logout only removes the local login. To also revoke the token in Bruin Cloud, run:

```bash
bruin cloud logout --revoke
```

The selection menu still opens. Bruin reports token revocation and local login removal separately. Other copies of the revoked token also stop working. If revocation fails, the local login is kept. See [Sign out](./login#sign-out) for details.

### `auth status`

Show the active credential source, repository connection, and default team without printing the token:

```bash
bruin cloud auth status
```

Use `--api-key` or `--team` to inspect an explicit override. This checks local credentials; Cloud validates the token and permissions when an API command runs.

### `act-as`

Run cloud commands as one of your team's agents, with its permissions instead of your login's; Cloud logs the actions as the agent. Needs a global login with the `agent:act-as` permission (choose Full access, or Custom with `agent:act-as` ticked, on the login page); in a terminal, `act-as` opens that login page for you when your login lacks it.

```bash
bruin cloud act-as --agent-id 12   # start
bruin cloud act-as                 # show the session
bruin cloud act-as --stop          # use your own login again
```

The session stays on the team it started on and renews automatically with your own login. When the agent isn't allowed to do something, the error names the missing permission; add it to the agent's Cloud CLI permissions rather than stopping the session, since stopping switches back to your own login. `--api-key` and `BRUIN_CLOUD_API_KEY` still take precedence, and `bruin cloud logout --global` ends the session. Add `--output json` for machine-readable output.

### `permissions`

Show what your token can do on the team: its permissions limited to your current role, plus the team, role and group roles. Use it to find which permission is missing when a command is refused. It needs no particular permission. During an `act-as` session it shows the agent's permissions.

```bash
bruin cloud permissions
bruin cloud permissions --output json   # adds role_permissions, the most your role allows
bruin cloud permissions catalog         # every permission there is, with what it allows
```

The Bruin Cloud MCP server has the same information in `permission-list-tool`.

### `teams`

List the teams your token can act on. Run this to discover the company prefix to pass to `--team` (or `BRUIN_CLOUD_TEAM`) — needed when your personal API key belongs to more than one team.

```bash
bruin cloud teams list
```

**Example output:**
```
+----+--------+----------------+
| ID | NAME   | COMPANY PREFIX |
+----+--------+----------------+
| 1  | Acme   | acme           |
| 2  | Globex | globex         |
+----+--------+----------------+
```

See the team's roles (built-in and custom, with their permissions) and who has which. Both need **View team settings**; `members` also needs a personal API key, since it shows email addresses. Create roles in Team Settings.

```bash
bruin cloud teams roles
bruin cloud teams members
bruin cloud teams roles --output json   # each role's full permission list
```

`members` also shows the roles someone gets through groups, e.g. `Operator (Finance)`.

Add people with `members add`, the same as Team Settings → Members → Add. It needs the same personal API key as `teams groups` below, and you can only give roles whose permissions you have yourself. People without a Bruin account get an email to set their password. It exits with an error if anyone wasn't added, or was added but not put into the groups.

```bash
bruin cloud teams members add --email alex@example.com --email sam@example.com --role viewer
bruin cloud teams members add --email alex@example.com --role viewer --group-id 4 --expires-in-days 30
```

#### `teams groups`

Manage the team's groups, the same as Team Settings → Groups. A group can carry a team role that everyone in it gets on top of their own role. Needs a personal API key with **Add, remove and change team members**: it comes with **Full access** (including at `bruin login`), or tick it under **Custom**. **Edit, no delete** doesn't include it.

```bash
bruin cloud teams groups list
bruin cloud teams groups create --name Finance --member alex@example.com --member sam@example.com --role operator
bruin cloud teams groups update --group-id 4 --name "Finance team"        # only what you pass changes
bruin cloud teams groups update --group-id 4 --member alex@example.com    # replaces the member list
bruin cloud teams groups update --group-id 4 --add-member sam@example.com --remove-member alex@example.com   # keeps everyone else
bruin cloud teams groups update --group-id 4 --no-role                    # take the team role away
bruin cloud teams groups delete --group-id 4
```

The same rules as the web app apply: a group can't have a role that manages members or tokens, and you can only give a group (or someone joining it) a role whose permissions you have yourself.

> [!TIP]
> If your token belongs to more than one team, set a default once with
> `bruin cloud config set-team <company_prefix>` and you can skip `--team` on
> every command. See [`config`](#config) below.

---

### `config`

Manage local CLI settings for Bruin Cloud. The main use is a **default team**: set it once and every `cloud` command targets that team unless you override it with `--team`.

The default team is stored under a top-level `cloud` key in your `.bruin.yml`, alongside the cloud token:

```yaml
# .bruin.yml
cloud:
  default_team: acme
```

#### `set-team`

Set the default team (its company prefix — see `bruin cloud teams list`):

```bash
bruin cloud config set-team acme
```

Bruin does a best-effort check that your current token can reach that team and warns if it can't, but still saves the value — tokens and team membership change, and the API validates the team on each request.

#### `get-team`

Print the current default team, or `none` if unset:

```bash
bruin cloud config get-team
```

#### `unset-team`

Clear the default team:

```bash
bruin cloud config unset-team
```

**How the team is resolved.** For every command that targets a team, Bruin picks, in order:

1. the `--team` flag (or `BRUIN_CLOUD_TEAM`), which always wins
2. the `team` on the repository's `bruin` connection, when the command uses that connection's token
3. the `cloud.default_team` from `.bruin.yml`
4. nothing, in which case the API infers the team from your token

So a single-team token needs no default at all. A multi-team token can pass `--team` each time, pin a team on the `bruin` connection, or set a default once and forget it. An [act-as](#act-as) session always stays on the team it started on.

---

### `projects`

List all projects you have access to. This is usually the first command you'll run — the project ID you see here is what you'll pass to other commands.

```bash
bruin cloud projects list
```

**Example output:**
```
+--------------------+------+--------+
| ID                 | REPO | STATUS |
+--------------------+------+--------+
| buraktestpipeline  | ...  | active |
| analytics-prod     | ...  | active |
+--------------------+------+--------+
```

#### `projects create`

Connect a Git repository as a new project. Your Bruin Cloud API token needs the `team:update` permission, or `project:create` for the GitHub App.

**GitHub, through the Bruin GitHub App.** Without `--git-token`, Bruin Cloud connects a GitHub repository through your own GitHub App access, so connect GitHub to Bruin Cloud and install the Bruin GitHub app on the repository's owner first. This needs a personal Bruin Cloud API token, not a team token. Unset `BRUIN_CLOUD_GIT_TOKEN` if you exported it. The branch defaults to the repository's default branch.

```bash
bruin cloud projects create --name analytics --repo-url acme/analytics
```

**Any provider, with a personal access token.** The token needs read access to the repository.

```bash
export BRUIN_CLOUD_GIT_TOKEN="ghp_..."
bruin cloud projects create --name analytics --repo-url https://github.com/acme/analytics --branch main
```

| Flag | Description |
|------|-------------|
| `--name` | Project name (required) |
| `--repo-url` | Repository URL (required). Without `--git-token` it can also be an SSH URL or `owner/name` |
| `--branch` | Branch to track. Defaults to the repository's default branch, or `main` with `--git-token` |
| `--git-token` | Personal access token. Prefer the `BRUIN_CLOUD_GIT_TOKEN` environment variable so the token stays out of your shell history. Omit it to use the Bruin GitHub App |
| `--provider` | `github`, `gitlab` or `bitbucket`. Inferred for github.com, gitlab.com and bitbucket.org URLs; required for self-hosted Git with `--git-token`. Without `--git-token` only `github` is accepted |
| `--do-not-parse` | Create the project without parsing its pipelines |

Through the GitHub App, the command fails if GitHub isn't connected to Bruin Cloud, the connection expired, or none of your GitHub App installations can reach the repository. The error message says which.

The command prints the new project ID, which you can pass to other commands as `--project-id`.

---

### `pipelines`

Manage pipelines within a project.

#### `list`

List all pipelines in a project:

```bash
bruin cloud pipelines list --project-id <project-id>
```

#### `get`

Get details for a specific pipeline:

```bash
bruin cloud pipelines get --project-id <project-id> --name <pipeline-name>
```

#### `errors`

Show validation errors for pipelines in a project:

```bash
bruin cloud pipelines errors --project-id <project-id>
```

#### `enable` / `disable`

Enable or disable pipelines. You can target specific pipelines or all of them at once:

```bash
# Enable a specific pipeline
bruin cloud pipelines enable --project-id <project-id> --pipeline <pipeline-name>

# Disable all pipelines in a project
bruin cloud pipelines disable --project-id <project-id>
```

#### `delete`

Delete a pipeline:

```bash
bruin cloud pipelines delete --project-id <project-id> --pipeline <pipeline-name>
```

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--project-id`, `-p` | str | - | Project ID (required) |
| `--name` | str | - | Pipeline name (for `get`) |
| `--pipeline` | str | - | Pipeline name (for `enable`, `disable`, `delete`) |

---

### `runs`

View, trigger, and manage pipeline runs. This is where you'll spend most of your time when debugging.

#### `list`

List recent runs for a pipeline:

```bash
bruin cloud runs list --project-id <project-id> --pipeline <pipeline-name>
```

Status filtering happens on the server before `--limit` and `--offset`, so `--status failed --limit 3` returns the three most recent failed runs:

```bash
bruin cloud runs list --project-id <project-id> --pipeline <pipeline-name> --status failed
```

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--project-id`, `-p` | str | - | Project ID (required) |
| `--pipeline` | str | - | Pipeline name (required) |
| `--status` | str | - | Filter by status: `queued`, `running`, `success`, `failed` |
| `--limit` | int | `20` | Maximum number of results |
| `--offset` | int | `0` | Number of results to skip |

#### `get`

Get detailed information about a specific run:

```bash
bruin cloud runs get --project-id <project-id> --run-id <run-id>
```

#### `trigger`

Manually trigger a new pipeline run:

```bash
bruin cloud runs trigger --project-id <project-id> --pipeline <pipeline-name>
```

You can also specify a date range:

```bash
bruin cloud runs trigger \
  --project-id <project-id> \
  --pipeline <pipeline-name> \
  --start-date 2024-01-01 \
  --end-date 2024-01-31
```

On success, the command prints the created run ID so you can match the invocation to its logs and status. With `--output json`, the response includes the ID in `run_id`.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--start-date` | str | - | Start date for the run (YYYY-MM-DD) |
| `--end-date` | str | - | End date for the run (YYYY-MM-DD) |
| `--asset`, `--assets` | []str | - | Select assets to run by their full name, e.g. `schema.table` (repeatable or comma-separated). |
| `--downstream` | bool | `false` | Also run everything downstream of the selected `--asset`(s). Requires `--asset`. |
| `--tag`, `-t` | []str | - | Tag the run (repeatable). A run-level label shown in the Cloud activity log — **not** an asset filter. |
| `--full-refresh`, `-r` | bool | `false` | Full-refresh the assets in the run: the `--asset` selection if given, otherwise every asset. |
| `--var` | []str | - | Override pipeline variables, as `key=value` where the value is JSON (strings need quotes, e.g. `'env="prod"'`). Can be used multiple times, or pass one JSON object. |
| `--note` | str | - | Attach a note to the run; shown in the Cloud activity log. |
| `--split` | str | - | Trigger a backfill, splitting the date range into one run per interval by unit: `minute`, `hour`, `day`, `week`, `month`, `year`. |
| `--chunk-size` | int | `1` | Number of split units per batch (used with `--split`). |

**Run only selected assets.** Select assets with `--asset` using their **full name** (`schema.table`, repeatable or comma-separated). Without a selection, the whole pipeline runs.

```bash
# Run a single asset (full schema.table name)
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-01-31 \
  --asset analytics.raw_events

# Select several assets at once (comma-separated or repeated --asset)
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-01-31 \
  --asset analytics.raw_events,analytics.daily_summary
```

**Include downstream assets.** Add `--downstream` to also run everything that depends on the selected `--asset`(s), following the pipeline's dependency graph. It requires `--asset`.

```bash
# Run raw_events and everything downstream of it
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-01-31 \
  --asset analytics.raw_events --downstream
```

**Full refresh.** Pass `--full-refresh` (bare, no value) to truncate assets before running. It covers the `--asset` selection when you give one, otherwise every asset in the pipeline.

```bash
# Full-refresh the whole pipeline (every asset)
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-01-31 \
  --full-refresh

# Run only one asset, with full refresh
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-01-31 \
  --asset analytics.standalone_report --full-refresh

# Run two assets and full-refresh both (the selection)
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-01-31 \
  --asset analytics.raw_events,analytics.daily_summary --full-refresh
```

> [!NOTE]
> `--full-refresh` truncates whatever the run covers: with `--asset` it refreshes only
> the selected assets, without it the whole pipeline.

**Override pipeline variables.** Each `--var` is `key=value`, where the **value is parsed as JSON**. So a string must be quoted (`"prod"`), while numbers and booleans are written bare. Repeat `--var` for multiple keys, or pass a whole JSON object at once.

```bash
# String value — note the JSON quotes (wrapped in single quotes for the shell)
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-01-31 \
  --var 'env="prod"'

# Several variables of different types
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-01-31 \
  --var 'env="prod"' --var retries=3 --var debug=true

# Or pass them all as one JSON object
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-01-31 \
  --var '{"env":"prod","retries":3}'
```

**Split a range into batches (monthly, weekly, …).** With `--split`, the trigger becomes a **backfill**: the date range is split into one run per interval (by unit and chunk size) as a single backfill. This is how you backfill selected assets with monthly batches:

```bash
# One run per month across the quarter, for a single asset
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-04-01 \
  --split month \
  --asset my_asset
```

Use `--chunk-size` to group several split units into each batch. For example weekly batches via 7-day chunks, or two-month batches:

```bash
# One run per week (7-day chunks)
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2024-02-12 \
  --split day --chunk-size 7

# One run per two months across the year
bruin cloud runs trigger \
  --project-id <project-id> --pipeline <pipeline-name> \
  --start-date 2024-01-01 --end-date 2025-01-01 \
  --split month --chunk-size 2
```

> [!NOTE]
> `--split` creates a backfill.
> Without `--split`, the command triggers a single normal run.
> A split trigger prints the backfill ID and its Bruin Cloud tracking URL instead
> of a run ID because the individual runs are created asynchronously.

> [!NOTE]
> For a backfill, `--end-date` is **exclusive**: the range is split as
> `[start-date, end-date)`, so the last interval ends just before `--end-date`. To
> include a final period, pass the date one period past it — e.g. `--end-date 2024-01-04`
> to cover `2024-01-03` with `--split day`.

When a `--split` trigger succeeds, the command prints a link to track the backfill in the dashboard:

```text
Successfully triggered backfill (split by day, chunk size 1) for pipeline 'my-pipeline' in project 'my-project'
Track this backfill at: https://cloud.getbruin.com/<company>/projects/my-project/pipelines/my-pipeline/backfills/<backfill-id>
```

Use `bruin cloud backfills` (below) to inspect the backfill and its runs from the CLI.

#### `rerun`

Re-run a previous pipeline run. Useful when a transient issue caused a failure:

```bash
bruin cloud runs rerun --project-id <project-id> --run-id <run-id>
```

To rerun only the assets that failed:

```bash
bruin cloud runs rerun --project-id <project-id> --run-id <run-id> --only-failed
```

#### `mark-status`

Manually mark a run as successful or failed:

```bash
bruin cloud runs mark-status \
  --project-id <project-id> --pipeline <pipeline-name> \
  --run-id <run-id> --status success
```

To mark only one asset instance without affecting the rest of the run, pass its full name with `--asset`:

```bash
bruin cloud runs mark-status \
  --project-id <project-id> --pipeline <pipeline-name> \
  --run-id <run-id> --asset analytics.orders --status success
```

#### `diagnose`

**This is the one you'll reach for when something breaks.** Instead of chaining together `runs list` → `runs get` → `instances list` → `instances get` → `instances logs`, the `diagnose` command does it all in a single shot. It fetches the run, finds every failed asset, and prints the failure details with error messages and check results.

```bash
# Diagnose the latest run of a pipeline
bruin cloud runs diagnose --project-id <project-id> --pipeline <pipeline-name> --latest

# Diagnose a specific run by ID
bruin cloud runs diagnose --project-id <project-id> --run-id <run-id>
```

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--latest` | bool | `false` | Automatically pick the most recent run |
| `--run-id` | str | - | Specific run ID to diagnose |

**Example output:**
```
=== Run Diagnosis ===
  Run ID:    manual__2026-03-06T20:01:11.741565+00:00
  Project:   buraktestpipeline
  Pipeline:  custom-check-test
  Status:    failed
  Start:     2026-03-06 20:22:29
  End:       2026-03-06 20:23:04
  Duration:  00:00:34

=== Assets (1 total, 1 failed) ===
+-------------------------------------+--------+---------------+----------+
| ASSET                               | TYPE   | STATUS        | DURATION |
+-------------------------------------+--------+---------------+----------+
| test_dataset.custom_check_fail_test | bq.sql | checks_failed | 20.8s    |
+-------------------------------------+--------+---------------+----------+

=== Failure Details ===

--- test_dataset.custom_check_fail_test / custom check: this_check_will_fail ---
  Result: 1 (expected: 999)
  Error: custom check 'this_check_will_fail' has returned 1 instead of the expected 999
```

> [!TIP]
> The `diagnose` command is especially handy when used with `--latest` — you don't even need to know the run ID. Just point it at a pipeline and it tells you what went wrong.

---

### `backfills`

Inspect backfills — the grouped runs created by `runs trigger --split`.

#### `list`

List recent backfills, optionally filtered by project and pipeline:

```bash
bruin cloud backfills list --project-id <project-id> --pipeline <pipeline-name>
```

Each row shows the backfill ID (the `multiple_action_id`), its overall interval, and how many runs it fanned out into. Use `--limit` to control how many backfills are returned (default 20).

#### `runs`

List the individual runs that make up a single backfill, using the backfill ID from `backfills list`:

```bash
bruin cloud backfills runs --id <backfill-id>
```

Use `--limit` / `--offset` to page through the runs.

---

### `assets`

Browse assets across your project.

#### `list`

List all assets in a project, optionally filtered to a specific pipeline:

```bash
bruin cloud assets list --project-id <project-id>
bruin cloud assets list --project-id <project-id> --pipeline <pipeline-name>
```

#### `get`

Get details for a specific asset:

```bash
bruin cloud assets get --project-id <project-id> --pipeline <pipeline-name> --asset <asset-name>
```

#### `skip-external-dependencies`

Start an asset in a running run without waiting for its external dependencies (upstream assets from other pipelines). This applies only to that run. The asset's upstreams in the same pipeline must have succeeded, and the asset must not have started yet. Requires `--yes`:

```bash
bruin cloud assets skip-external-dependencies \
  --project-id <project-id> --pipeline <pipeline-name> \
  --run-id <run-id> --asset <asset-name> --yes
```

---

### `instances`

Instances represent individual asset executions within a run. These commands are useful when you need to drill down into exactly what happened during a specific run.

#### `list`

List asset instances for a run:

```bash
bruin cloud instances list --project-id <project-id> --run-id <run-id>
```

#### `get`

Get details for a specific asset instance:

```bash
bruin cloud instances get --project-id <project-id> --run-id <run-id> --asset <asset-name>
```

#### `logs`

View execution logs for an asset instance:

```bash
bruin cloud instances logs --project-id <project-id> --run-id <run-id> --asset <asset-name>
```

You can also filter logs by execution step:

```bash
bruin cloud instances logs \
  --project-id <project-id> \
  --run-id <run-id> \
  --asset <asset-name> \
  --step-name "main"
```

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--asset` | str | - | Asset name |
| `--step-id` | str | - | Filter by step ID |
| `--step-name` | str | - | Filter by step name |
| `--try-number` | int | - | Filter by try number |

#### `failed-logs`

A shortcut to get logs for all failed assets in a run — no need to figure out which assets failed first:

Log lines within each returned page are printed oldest first.

```bash
bruin cloud instances failed-logs --project-id <project-id> --run-id <run-id>
```

---

### `glossary`

Access the data glossary for your project.

#### `list`

List all glossary entities:

```bash
bruin cloud glossary list --project-id <project-id>
```

#### `get`

Get details for a specific glossary entity:

```bash
bruin cloud glossary get --project-id <project-id> --entity <entity-name>
```

---

### `agents`

Interact with Bruin Cloud AI agents from the terminal. Agents are scoped to your account (team) via the API key, not to a specific project, so these commands do not take a `--project-id`.

#### `list`

List available agents:

```bash
bruin cloud agents list
```

#### `usage-stats`

Show AI usage across the agents you can see — total messages/threads, the current month's counters, and a per-agent breakdown. Defaults to the last 30 days; pass `--days`, or an explicit `--start-date`/`--end-date` window. Use `--output json` for the full payload (per-day/per-month/per-user series).

```bash
bruin cloud agents usage-stats
bruin cloud agents usage-stats --days 7
bruin cloud agents usage-stats --start-date 2026-01-01 --end-date 2026-01-31
bruin cloud agents usage-stats --output json
```

#### `delete`

Delete an agent. Cascades to its scheduled agents, dashboards and chat threads, and revokes its Cloud-CLI token. Requires an owner or team admin.

```bash
bruin cloud agents delete --agent-id <agent-id>
```

#### `connections`

List the connections available to an agent — names and types only (never credential values). Use it to pick a connection the agent can actually query, e.g. for a dashboard's `connection`:

```bash
bruin cloud agents connections --agent-id 7
bruin cloud agents connections --agent-id 7 --output json
```

##### `connections add`

Add a connection to an agent's connection set so it can query it. By default the connection is read from your local `.bruin.yml` by name; alternatively pass the credentials inline with `--credentials` (JSON) and `--type`. Credential values are sent to Bruin Cloud but never printed.

```bash
# From local .bruin.yml (reads type + credentials for the named connection)
bruin cloud agents connections add --agent-id 7 --name my_postgres

# Inline
bruin cloud agents connections add \
  --agent-id 7 \
  --name my_postgres \
  --type postgres \
  --credentials '{"username":"u","password":"p","host":"db.example.com","database":"main"}'
```

#### `mcp`

Manage an agent's external MCP servers (Linear, GitHub, Notion, …). Each MCP kind is backed by a `bruin.yml` connection from the agent's dev-env set.

`list` shows the agent's current picks plus the connections eligible for each kind:

```bash
bruin cloud agents mcp list --agent-id 7
bruin cloud agents mcp list --agent-id 7 --output json
```

`set` attaches or updates one kind (leaving the others intact):

```bash
bruin cloud agents mcp set --agent-id 7 --kind linear --connection my-linear
```

`remove` detaches a kind:

```bash
bruin cloud agents mcp remove --agent-id 7 --kind linear
```

#### `send`

Send a message to an agent:

```bash
bruin cloud agents send \
  --agent-id <agent-id> \
  --message "What pipelines failed today?"
```

To continue an existing conversation, pass a thread ID:

```bash
bruin cloud agents send \
  --agent-id <agent-id> \
  --thread-id <thread-id> \
  --message "Tell me more about that failure"
```

To get a structured answer, pass a JSON Schema with `--output-schema` (inline JSON) or `--output-schema-file` when starting a new thread (not with `--thread-id`). The agent's final answers in that thread match the schema and come back as `structured_output` in `agents status` and `agents messages --output json`. Only Claude and Codex agents support it; Codex requires every object to set `"additionalProperties": false` and list all its properties in `required`.

```bash
bruin cloud agents send \
  --agent-id <agent-id> \
  --message "How many pipelines failed today?" \
  --output-schema '{"type":"object","properties":{"failed":{"type":"integer"}},"required":["failed"],"additionalProperties":false}'
```

#### `status`

Check the status of a message (useful for async agent responses):

```bash
bruin cloud agents status \
  --agent-id <agent-id> \
  --thread-id <thread-id> \
  --message-id <message-id>
```

#### `steer`

Send a follow-up into a message the agent is still working on, so it changes course without waiting for the reply:

```bash
bruin cloud agents steer \
  --agent-id <agent-id> \
  --thread-id <thread-id> \
  --message "Only look at EU customers"
```

- `--message-id` picks the message to steer; without it, the command steers the thread's running message.
- `--agent-id` and `--thread-id` default to `BRUIN_CLOUD_AGENT_ID` and `BRUIN_THREAD_ID`, which are set inside Bruin Cloud agent runs.
- `--steer-id` takes a UUID to make retries safe: repeating it returns the saved steer instead of steering twice.

The API token needs the `agent:message:send` permission, plus `agent:message:status` when `--message-id` is omitted. If the message isn't running or its agent can't be steered, the command fails and suggests sending a normal message with `bruin cloud agents send` instead.

#### `stop`

Stop a pending or processing agent message:

```bash
bruin cloud agents stop \
  --agent-id <agent-id> \
  --thread-id <thread-id>
```

- `--message-id` picks a specific message; without it, the command finds the thread's latest pending or processing message, including across paginated history. It fails if there is no message to stop.
- `--agent-id` and `--thread-id` default to `BRUIN_CLOUD_AGENT_ID` and `BRUIN_THREAD_ID`, which are set inside Bruin Cloud agent runs.
- `--output json` returns `agent_id`, `thread_id`, `message_id`, and the status returned by the API.

The API token needs the `agent:message:send` permission, plus `agent:message:status` when `--message-id` is omitted. Active messages become `silenced`; stopping a message that has already settled returns its existing status unchanged. The stop request is asynchronous, so acceptance does not confirm that the underlying turn has finished shutting down.

#### `threads`

List an agent's threads (active by default; pass `--archived` for archived ones):

```bash
bruin cloud agents threads --agent-id <agent-id>
bruin cloud agents threads --agent-id <agent-id> --archived
```

Manage a thread with the subcommands:

```bash
# Rename
bruin cloud agents threads rename --agent-id <agent-id> --thread-id <thread-id> --title "New title"

# Archive / restore (archiving also unpins)
bruin cloud agents threads archive   --agent-id <agent-id> --thread-id <thread-id>
bruin cloud agents threads unarchive --agent-id <agent-id> --thread-id <thread-id>

# Delete
bruin cloud agents threads delete --agent-id <agent-id> --thread-id <thread-id>
```

#### `messages`

List all messages in a thread:

```bash
bruin cloud agents messages \
  --agent-id <agent-id> \
  --thread-id <thread-id>
```

#### `export-thread`

Export a whole thread as JSON (thread, agent, and every message pair with input/output, agent logs, and query logs). Prints to stdout, or writes to a file with `--file`:

```bash
bruin cloud agents export-thread \
  --agent-id <agent-id> \
  --thread-id <thread-id>

bruin cloud agents export-thread \
  --agent-id <agent-id> \
  --thread-id <thread-id> \
  --file thread.json
```

### `queries`

Read the queries your team's agents ran: the agents' own query log, kept for 30 days (not the warehouse's query history). Each query is labeled with its agent, where it ran (the scout or routine, else the thread) and who started the thread. It needs the `agent:query:list` permission, which only Organization Admins and AI Admins have, and shows everyone's threads on the agents you can reach. Agents can't read it.

```bash
bruin cloud queries list
bruin cloud queries list --agent-id 3 --since 2026-11-01
bruin cloud queries list --thread-id 812 --output json
```

`--limit` counts messages (default 20, max 100), and a message can hold several queries. When there are more, the table ends with `More: --before <id>`; pass that to get the next page (in JSON, it's `next_before`). With `--output json` each query also has its `columns`, up to 50 `rows` and the full `row_count`.

### `connections`

Manage the connections stored in Bruin Cloud. Connections live in your team's vault and are shared by your cloud pipelines.

#### `add`

Push a connection to Bruin Cloud. By default it reads the connection straight from your local `.bruin.yml`, so you don't have to retype credentials:

```bash
# Reads the "my_pg" connection from the selected environment in .bruin.yml
bruin cloud connections add --name my_pg

# Pick a specific environment
bruin cloud connections add --name my_pg --environment prod

# Point at a specific config file
bruin cloud connections add --name my_pg --config-file ./path/to/.bruin.yml
```

When `--environment` is omitted, the `default_environment` from `.bruin.yml` is used (falling back to `default`).

For service-account based connections (BigQuery, GCS, Spanner, …) the CLI reads the local `service_account_file` and uploads its contents, since the cloud runner can't reach your local disk. A relative `service_account_file` is resolved against the `.bruin.yml` directory.

To add a connection without a local `.bruin.yml` (e.g. in CI), pass the credentials inline. `--type` is required in this mode:

```bash
bruin cloud connections add \
  --name my_pg \
  --type postgres \
  --credentials '{"username":"u","password":"p","host":"db.example.com","port":5432,"database":"prod"}'
```

The credentials object uses the same snake_case field names as `.bruin.yml`.

#### `list`

List the connections in your team's cloud vault (name and type):

```bash
bruin cloud connections list
bruin cloud connections list --output json
```

#### `delete`

Delete a connection by name:

```bash
bruin cloud connections delete --name my_pg
```

### `connection-sets`

Manage connection **sets** — named bundles of connections an agent runs against (assigned to an agent via its connection set). Distinct from individual connections. Credentials are write-only: reads never return config values, and the connections you pass to create/update are sent with their full config (read from the local `.bruin.yml`).

#### `list`

List the team's connection sets:

```bash
bruin cloud connection-sets list
```

#### `get`

List the connections in a set (names and types only — never secret values):

```bash
bruin cloud connection-sets get --set-id 7
```

#### `create`

Create a set from connections in the local `.bruin.yml` (repeat `--connection`):

```bash
bruin cloud connection-sets create --name prod \
  --connection my_pg --connection my_bq
```

Use `--skip-validation` to skip the live connection test, and `--environment` / `--config-file` to pick a specific `.bruin.yml` / environment.

#### `update`

Add connections to a set, or update ones already in it, from the local `.bruin.yml`. The set's other connections keep their stored credentials:

```bash
bruin cloud connection-sets update --set-id 7 --connection my_pg
```

Pass `--replace` to drop the other connections, so the set becomes exactly the ones you pass.

#### `delete`

Delete a set (refused while an agent is still assigned to it):

```bash
bruin cloud connection-sets delete --set-id 7
```

To assign a set to an agent, use `bruin cloud agents update --agent-id <id> --connection-set-id <set-id>` (or `--connection-set-id 0` to detach).

#### `cost-limit`

Cap what a single BigQuery query can cost on a BigQuery connection in this set, when it runs through Bruin Cloud: cloud query mode (`use_cloud`), the Bruin Cloud API, and Bruin Cloud agents. Queries over the limit are refused before they run, so nothing is billed:

```bash
bruin cloud connection-sets cost-limit --set-id 7 --connection my_bq --max-query-cost 0.10
bruin cloud connection-sets cost-limit --set-id 7 --connection my_bq --max-query-cost-soft 0.05
bruin cloud connection-sets cost-limit --set-id 7 --connection my_bq --remove
```

`--max-query-cost` is the hard limit. Queries over the soft limit (`--max-query-cost-soft`) are refused too, unless the caller confirms: `bruin query --dangerously-bypass-soft-limits`, or `"bypass_soft_limit": true` on the API. `--remove` clears both limits; `--remove-hard` and `--remove-soft` clear one.

Without `--connection`, the limits are applied to every BigQuery connection in the set. Limits are in USD (minimum `0.01`) and show in `connection-sets get`. The same call over the API is `PUT /api/v1/connection-sets/{id}/connections/{name}/cost-limit` with `{"max_query_cost": 0.10, "max_query_cost_soft": 0.05}`; only the keys you send change, and `null` removes a limit.

It needs the `connection-set:cost-limit` permission, and an agent's own run token can't change it. Queries run with credentials from your local `.bruin.yml` are not affected; cap those with `max_query_cost` on the connection (see [BigQuery](../platforms/bigquery.md#query-cost-limits)).

### `dashboards`

Read the dashboards in your Bruin Cloud team — useful for inspecting or version-controlling a dashboard's definition.

#### `list`

List the team's dashboards (id, title, visibility, last updated):

```bash
bruin cloud dashboards list
bruin cloud dashboards list --output json
```

In an agent's run, the list shows only that agent's dashboards. Pass `--all` to list every dashboard the person the run is for can view (`dashboards folders --all` counts the same set):

```bash
bruin cloud dashboards list --all --output json
```

#### `folders`

Lists the team's dashboard folders with their id, name, and dashboard count. Folders
can be nested, so below the flat table the command also prints an indented tree that
shows the parent/child structure:

```bash
bruin cloud dashboards folders
bruin cloud dashboards folders --output json
```

```
Tree:
Marketing
└── Reports
    └── Weekly
Sales
```

With `--output json`, each folder also includes its `parent_id` and full `path`.

#### `get`

Get a single dashboard including its definition (`state`). By default the caller
gets the editable definition if it has edit access (the draft if one is pending,
otherwise the published state), and the published state otherwise. The response's
`has_draft`/`is_published` flags report which states exist, so a dashboard that
only has a pending draft isn't mistaken for empty.

Use `--state draft` or `--state published` to fetch a specific one. `published` is
open to any viewer; `draft` needs edit access (drafts aren't exposed to non-editors).

```bash
bruin cloud dashboards get --dashboard-id 42

# Fetch a specific state explicitly
bruin cloud dashboards get --dashboard-id 42 --state draft
bruin cloud dashboards get --dashboard-id 42 --state published

# Full payload, incl. the definition, as JSON
bruin cloud dashboards get --dashboard-id 42 --output json
```

#### `notes list`

List notes for a dashboard. Both note commands require `--dashboard-id` and support the standard `--team`, `--api-key`, and `--output` flags.

```bash
bruin cloud dashboards notes list --dashboard-id 123
bruin cloud dashboards notes list --dashboard-id 123 --output json
```

Plain output shows each note's model, saved dimension values in the Scope column, content, author, and creation time. It then lists the names accepted by `notes create`: each model used by the dashboard or its widgets with its dimensions (the dashboard's model is marked `(default)`), and, when the dashboard has no model of its own, the filters notes accept without `--model`.

JSON output includes `notes`, `definitions`, `dashboard_model`, `model_contexts`, and `filters`, preserving all note details such as authors, timestamps, and edit/delete permissions. `model_contexts` maps each model name to its dimensions; `filters` lists the dashboard filters.

#### `notes create`

Create a note with required `--content`. Creation requires a **user-scoped token** with the `dashboard:update` ability; team-owned tokens cannot create notes. With `--model`, the CLI first checks the model name against the dashboard; tokens without `dashboard:list` skip this check and rely on server-side validation. Notes cannot be created on dashboards defined in code (DAC).

```bash
bruin cloud dashboards notes create \
  --dashboard-id 123 \
  --content "Revenue excludes refunds."

bruin cloud dashboards notes create \
  --dashboard-id 123 \
  --content "US campaign launched." \
  --dimensions '{"country":"US"}'

bruin cloud dashboards notes create \
  --dashboard-id 123 \
  --content "North American revenue increased after the campaign." \
  --model orders \
  --dimensions '{"country":["US","CA"],"created_at":["2026-10-20"]}' \
  --output json

bruin cloud dashboards notes create \
  --dashboard-id 123 \
  --model payments \
  --content "Card payment context." \
  --dimensions '{"method":"card"}'
```

`--model` and `--dimensions` are optional. Notes use the dashboard's model by default. Use `--model` to choose another model used by the dashboard or one of its widgets.

Use `--dimensions` to attach context as a JSON object. Values are non-empty strings or numbers, or lists of them for model dimensions and multi-select filters. Booleans are accepted only for boolean dashboard filters, and date filters take `YYYY-MM-DD`. Dimension names must belong to the note's model: the `--model` value, or the dashboard's model when `--model` is omitted. On a dashboard without a model, use its filter names instead. Run `notes list` to see the available models, dimensions, and filters. With `--model`, an unknown model name produces an error listing the available models; Cloud rejects unknown dimension names.

Notes associated with a model are shared across dashboards using that model within the same team.

#### `versions`

List a dashboard's version history — each snapshot's id, kind (draft/published),
author, source (ui/api), and time. Metadata only; use `version` to read a
snapshot's definition.

```bash
bruin cloud dashboards versions --dashboard-id 42
bruin cloud dashboards versions --dashboard-id 42 --output json
```

#### `version`

Get a single version snapshot including its full definition (`state`) — e.g. to see
what a past version contained or to reconstruct it.

```bash
bruin cloud dashboards version --dashboard-id 42 --version-id 108
bruin cloud dashboards version --dashboard-id 42 --version-id 108 --output json
```

#### `create`

Create a dashboard from a definition. The definition is written to the dashboard's **draft** — it is never published automatically; publish it from the Bruin Cloud UI.

Pass `--agent-id` to bind the dashboard to an agent so its canvas chat and refresh work. If omitted, the server falls back to the agent encoded in a Cloud-CLI token; a generic team token has none, so the dashboard opens without a chat panel.

Pass `--folder` to file the dashboard in a folder, given as a path where `/` nests (e.g. `Marketing/Reports`); missing segments are created, and `--folder none` unfiles it. Names are unique per parent. `dashboards list`/`get` return each dashboard's `folder_name` as its full path, and [`dashboards folders`](#folders) lists all folders as a tree.

```bash
# Title only (empty draft)
bruin cloud dashboards create --title "Q1 Revenue"

# Bind an agent so the dashboard's chat works
bruin cloud dashboards create --title "Q1 Revenue" --agent-id 7

# File it in a folder (created if it doesn't exist)
bruin cloud dashboards create --title "Q1 Revenue" --agent-id 7 --folder "Finance"

# With a definition, inline or from a file
bruin cloud dashboards create --title "Q1 Revenue" --visibility team --state '{"widgets":[]}'
bruin cloud dashboards create --title "Q1 Revenue" --state-file ./dashboard.json
```

#### Dashboard definition (the `--state` / `--state-file` value)

The definition is a YAML or JSON object with these top-level keys:

| Key | Required | Description |
|-----|----------|-------------|
| `name` | yes | dashboard name |
| `connection` | for SQL widgets | a connection **the bound agent has** (see `bruin cloud connections list`). The canvas runs every widget's SQL against this connection; a name the agent doesn't have makes the queries fail |
| `description` | no | free text |
| `filters` | no | interactive controls that feed widget SQL via filter placeholders (see **Filters** below) |
| `rows` | yes | the layout — a list of rows, each holding widgets |

A **row** is `{ tab?: string, widgets: [...] }`. Widgets sit on a 12-column grid; each widget's `col` values within a row must sum to ≤ 12.

**Tabs** are expressed **per row** with a `tab:` field — there is **no top-level `tabs:` key**. Rows sharing a `tab` name render together under that tab; rows with no `tab` render above the tab bar (put shared KPIs there). Omit `tab` everywhere for a flat dashboard.

A **widget** is:

| Field | Applies to | Description |
|-------|-----------|-------------|
| `id` | all | unique, stable string |
| `type` | all | `metric`, `chart`, or `table` |
| `name` | all | widget title |
| `col` | all | column span 1–12 |
| `sql` | all | the query (BigQuery/Snowflake/… dialect of the connection) |
| `chart` | chart | `bar`, `line`, `area`, `scatter`, `histogram`, `heatmap`, `pie`, `donut` |
| `x`, `y` | chart | axis encodings — `{ field, type, format? }`; `y.field` is a **list** |
| `value` | metric | `{ field, type, format? }` for the single metric value |

Encoding `type` is `date`, `number`, or `category`. `format` is a d3 format string (e.g. `"$,.0f"`, `".1%"`, `"%b %Y"`).

Example (`dashboard.yaml`):

```yaml
name: Revenue Overview
connection: my_warehouse   # must be one of the bound agent's connections
rows:
  # No tab → always visible, above the tab bar
  - widgets:
      - { id: m_rev, type: metric, name: Total Revenue, col: 4,
          sql: "SELECT SUM(amount) AS revenue FROM orders",
          value: { field: revenue, type: number, format: "$,.0f" } }
  - tab: Trends
    widgets:
      - { id: c_rev, type: chart, chart: line, name: Revenue over time, col: 12,
          sql: "SELECT month, SUM(amount) AS revenue FROM orders GROUP BY 1 ORDER BY 1",
          x: { field: month, type: date, format: "%b %Y" },
          y: { field: [revenue], type: number, format: "$,.0f" } }
  - tab: Detail
    widgets:
      - { id: t_orders, type: table, name: Recent orders, col: 12,
          sql: "SELECT id, customer, amount FROM orders ORDER BY id DESC LIMIT 20" }
```

**Filters** are interactive controls a viewer changes; each feeds widget SQL through a placeholder named after the filter. A filter is:

| Field | Description |
|-------|-------------|
| `name` | the placeholder name used in a widget's SQL |
| `type` | `date`, `date-range`, `number`, `select`, or `text` |
| `default` | initial value. `date`: `TODAY`, `TODAY+/-N`, or `YYYY-MM-DD`; `date-range`: a preset string like `last_30_days` (resolves to a start/end pair); `select` with `multiple: true`: a list (`[]` = no filtering) |
| `multiple` | `select` only — allow selecting several values |
| `options` | for `select`/`date-range` — `values: [...]` (static) or `query: "SELECT ..."` (one column), with an optional `connection` for that query, and `presets: [...]` to choose which date-range presets to show |

```yaml
filters:
  - name: start_date
    type: date
    default: "TODAY-30"
  - name: region
    type: select
    multiple: true
    default: []
    options: { query: "SELECT DISTINCT region FROM orders ORDER BY 1" }
```

A widget's SQL references a filter with a double-brace placeholder named after the filter. Single-value filters (`date`, `text`, `number`, `select`) resolve to one value; a `date-range` filter resolves to a `.start` / `.end` pair; a multi-select (`select` with `multiple: true`) resolves to a list, so guard it and expand it:

```sql
SELECT * FROM orders
WHERE created_at >= '{{ filters.start_date }}'                 -- date / text / number / single select
  AND order_date BETWEEN '{{ filters.period.start }}'          -- date-range endpoints
                     AND '{{ filters.period.end }}'
  {% if filters.region %}                                      -- multi-select: empty list = no filter
  AND region IN ({% for r in filters.region %}'{{ r }}'{% if not loop.last %}, {% endif %}{% endfor %})
  {% endif %}
```

Filters only act on `sql` widgets, so a dashboard built purely from inline data can't use them.

#### `update`

Update an existing dashboard's title, visibility, folder, or definition. Only the flags you pass are changed. Like `create`, a new definition is written to the dashboard's **draft** — never published automatically; publish it with `dashboards publish` or from the Bruin Cloud UI. Changing visibility requires manage-access (the dashboard creator or a team admin).

Pass `--folder` to move the dashboard into a folder (created if it doesn't exist), or `--folder none` to remove it from its folder.

```bash
# Rename
bruin cloud dashboards update --dashboard-id 42 --title "Q1 Revenue (final)"

# Replace the definition, inline or from a file
bruin cloud dashboards update --dashboard-id 42 --state '{"widgets":[]}'
bruin cloud dashboards update --dashboard-id 42 --state-file ./dashboard.json

# Change visibility
bruin cloud dashboards update --dashboard-id 42 --visibility team

# Move it to a folder (created if missing), or remove it from its folder
bruin cloud dashboards update --dashboard-id 42 --folder "Finance"
bruin cloud dashboards update --dashboard-id 42 --folder none
```

#### `apply-filters`

Update your dashboard filters and refresh charts automatically.

```bash
bruin cloud dashboards apply-filters --dashboard-id 42 \
  --parameters '{"period":{"start":"2026-10-19","end":"2026-10-23"},"regions":["Europe"]}'
```

`--parameters` takes a JSON object mapping the filter names to change to their values: strings for date/text/single-select, numbers or booleans, string arrays for multi-select (`[]` means all), and `{"start":"YYYY-MM-DD","end":"YYYY-MM-DD"}` for date ranges. Names the dashboard doesn't declare are skipped and listed as a warning (`ignored` in JSON output). If none are recognized, the command fails.

Updates are scoped to your user and dashboard and work in View and Edit mode. Supports the standard `--team`, `--api-key`, and `--output json` flags. Use a user-scoped token.

#### `publish`

Publish a dashboard's pending draft so it goes live — the same as clicking Publish in the Bruin Cloud UI. `create` and `update` only ever write the draft, so this is how a dashboard built or edited from the CLI becomes visible to the team. Requires edit rights on the dashboard; errors if there is no draft to publish, and repo (DAC) dashboards are published from the repo.

```bash
bruin cloud dashboards publish --dashboard-id 42
```

#### `delete`

Delete a dashboard so it stops appearing. Requires manage-access (the dashboard creator or a team admin); repo (DAC) dashboards are managed in the repo and can't be deleted here.

```bash
bruin cloud dashboards delete --dashboard-id 42
```

---

### `data-apps`

Build Bruin Cloud data apps from your own coding agent (Claude Code, Cursor, …). An app is three files — the HTML (`data-app.html`), its warehouse queries (`data-app.queries.json`) and its HTTP requests (`data-app.http.json`) — stored in Bruin Cloud. Its queries and requests run on the connections of the agent it's bound to.

#### `guide`

Print the guide a coding agent follows to build a data app, as markdown it can use as a skill. With `--output json` you also get its `name`, `description` and a `version` that changes whenever the guide does:

```bash
bruin cloud data-apps guide
bruin cloud data-apps guide --output json
```

#### `list`

List the data apps you can view (id, title, agent, visibility, last updated):

```bash
bruin cloud data-apps list
```

#### `settings`

Show what the team allows its data apps: whether warehouse queries are read-only, and which domains a request may send a connection's credentials to. A team admin changes these in Bruin Cloud → AI settings → Data Apps.

```bash
bruin cloud data-apps settings
```

#### `create`

Create an empty app. `--agent-id` can be left out and set later with `update`; until then the app's queries can't run. Apps are private unless `--visibility team`.

```bash
bruin cloud data-apps create --title "Sales overview" --agent-id 7
```

#### `get`

Show an app's agent, version, and the queries and requests it declares:

```bash
bruin cloud data-apps get --data-app-id 42
```

#### `pull`

Write an app's three files into a folder (default: the current one), plus a `.bruin-data-app.json` recording which app and version they came from. It won't overwrite local files that differ from the app unless you pass `--force`.

```bash
bruin cloud data-apps pull --data-app-id 42 --dir sales/
```

#### `push`

Save the files to Bruin Cloud. Point at the folder `pull` wrote, or at the files directly; only the files you give are saved.

```bash
bruin cloud data-apps push --data-app-id 42 --dir sales/
bruin cloud data-apps push --data-app-id 42 --html report.html --queries queries.json
```

After a `pull`, the push sends the version it was based on: if someone saved the app since, it fails instead of overwriting their change. Pull again, re-apply your change and push — or pass `--force` to overwrite.

A push is published. Pass `--draft` to save it as a draft instead and publish it from Bruin Cloud.

#### `update`

Rename an app or set its agent. Changing the agent is limited to the app's creator and team admins, and an agent can be changed but not removed.

```bash
bruin cloud data-apps update --data-app-id 42 --title "Sales" --agent-id 8
```

#### `delete`

Delete an app (its creator or a team admin only):

```bash
bruin cloud data-apps delete --data-app-id 42
```

---

### `semantic-layers`

Manage the semantic layers in your Bruin Cloud team.

#### `list`

List the team's semantic layers (id, name, last updated):

```bash
bruin cloud semantic-layers list
bruin cloud semantic-layers list --output json
```

#### `get`

Get a single semantic layer including its definition:

```bash
bruin cloud semantic-layers get --semantic-layer-id 3
bruin cloud semantic-layers get --semantic-layer-id 3 --output json
```

#### `create`

Create a semantic layer from a name and a model definition (YAML or JSON). Names are unique within the team.

```bash
bruin cloud semantic-layers create --name sales --state-file model.yaml
```

#### `update`

Update a semantic layer's name and/or definition. Only the flags you pass change; `--state`/`--state-file` replaces the whole definition.

```bash
bruin cloud semantic-layers update --semantic-layer-id 3 --name sales_v2
bruin cloud semantic-layers update --semantic-layer-id 3 --state-file model.yaml
```

#### `delete`

Delete a semantic layer:

```bash
bruin cloud semantic-layers delete --semantic-layer-id 3
```

---

### `semantic-models`

Find and query your team's semantic models, both saved in Bruin Cloud and defined in your repositories.

#### `list`

Lists each model with its connection, description, and metric, dimension, segment and join names. Time dimensions show their granularities. With more than 10 models, long descriptions are shortened; a model with more than 50 metrics or dimensions shows the first 50.

```bash
bruin cloud semantic-models list
```

```text
orders  (connection: warehouse)
  One row per order. Always filter created_at.
  metrics (2): revenue, order_count
  dimensions (2): created_at (day|week|month), status
  joins (1): customers
```

Use `--output json` for labels, types and the description of every metric and dimension.

#### `get`

Prints a model's YAML definition, including its SQL. Use `--output json` to also see whether the model is saved in Bruin Cloud or comes from a repository.

```bash
bruin cloud semantic-models get --name orders
```

#### `query`

Runs a query by metric and dimension name, without writing SQL.

```bash
bruin cloud semantic-models query --connection-set-id 7 --model orders \
  --metric revenue --dimension created_at:month \
  --filter '{"dimension":"status","operator":"equals","value":"paid"}'
```

Filter operators are `equals`, `not_equals`, `gt`, `gte`, `lt`, `lte`, `in`, `not_in`, `between`, `is_null` and `is_not_null`. If the connection set has no connection with the model's connection name, pass one from the set with `--connection`.

#### `prune`

A sync keeps a semantic model in Bruin Cloud after its file is removed from the repo. `prune` lists those removed models with what still uses each one, and deletes the ones nothing uses.

A model is still used when a dashboard uses it, live or in a draft, or when a model that stays joins it. Used models are never deleted.

```bash
# Preview: list removed models and what uses them, without deleting
bruin cloud semantic-models prune --dry-run

# Delete the removed models nothing uses
bruin cloud semantic-models prune --yes
```

| Flag | Description |
|------|-------------|
| `--dry-run` | List removed models and what still uses them, without deleting. Wins when passed with `--yes`. |
| `--yes` | Delete the removed models nothing uses. |

One of the two flags is required; a bare `prune` changes nothing and exits with an error. The API key needs the `semantic:list` and `semantic:delete` permissions. If a dashboard or model can't be read, nothing is deleted.

---

### `tasks`

Manage one-time and recurring tasks in Bruin Cloud. The CLI registers these commands when `BRUIN_SCHEDULED_TASKS_ENABLED=true`. Cloud separately checks team availability and permissions. Enabling the commands locally does not grant access.

Use `bruin cloud login` for personal tasks. In an enabled agent conversation, the current run's credentials scope commands to that conversation. Reading tasks requires `scheduled-agent:list`. Creating, updating, running and deleting require `scheduled-agent:manage`.

```bash
bruin cloud tasks list --page 1 --output json
bruin cloud tasks get --task-id 42
bruin cloud tasks create --title "Daily check" --instructions "Summarize yesterday's sales" \
  --timezone Europe/Istanbul --schedule "2030-01-01T09:00 FREQ=DAILY"
bruin cloud tasks update --task-id 42 --instructions "Summarize yesterday's sales by region"
bruin cloud tasks update --task-id 42 --status paused
bruin cloud tasks update --task-id 42 --status active
bruin cloud tasks trigger --task-id 42
bruin cloud tasks delete --task-id 42 --yes
```

`trigger` runs a task once now. It does not move the schedule or count toward `max_runs`, and it works on a paused task. Only the person who created the task can run it, because a run uses their connections. Cloud answers 409 while a run is due or in progress, and for a task that has ended or has no instructions.

#### Schedule

`create` needs `--title`, `--instructions`, `--timezone` and `--schedule`. Each `--schedule` is the first run's wall-clock time in `--timezone`, such as `2030-01-01T09:00`, and must be in the future. A schedule with only a time runs once. Add an [RFC 5545](https://icalendar.org/iCalendar-RFC-5545/3-8-5-3-recurrence-rule.html) repeat rule after a space to repeat it. The CLI supports `FREQ`, `INTERVAL`, `UNTIL`, `BYDAY`, `BYMONTHDAY`, `BYMONTH`, `BYHOUR`, `BYMINUTE` and `BYSETPOS`:

```bash
--schedule "2030-01-01T09:00"                                    # once
--schedule "2030-01-01T09:00 FREQ=DAILY"                         # every day at 09:00
--schedule "2030-01-01T09:00 FREQ=WEEKLY;BYDAY=MO,FR"            # Mondays and Fridays
--schedule "2030-01-01T09:00 FREQ=MONTHLY;BYDAY=MO;BYSETPOS=1"   # first Monday of each month
--schedule "2030-01-01T09:00 FREQ=HOURLY;INTERVAL=4"             # every 4 hours
--schedule "2030-01-01T09:00 FREQ=DAILY;UNTIL=20301231T000000Z"  # daily until the end of 2030 (UTC)
```

Repeat `--schedule` for a task that follows several patterns. For example, three check-ins five minutes apart, then one more ten minutes later:

```bash
bruin cloud tasks create --title "Check-in" --instructions "Send a short check-in" --timezone Etc/UTC \
  --schedule "2030-01-01T12:46 FREQ=MINUTELY;INTERVAL=5;UNTIL=20300101T125600Z" \
  --schedule "2030-01-01T13:06"
```

`--max-runs` stops the task after that many scheduled runs, and `--ends-at` stops it at an RFC 3339 time. On `update`, `--no-end` removes both.

`update` changes only the flags you pass. `--schedule` replaces the whole schedule, so pass every rule the task should keep. To restart a task that has ended, pass `--status active` with a new `--schedule`.

Results reply to the conversation that creates the task. To post each run as a new message in a Slack channel instead, pass `--channel` on `create` with the channel's name (`sales` or `#sales`) or ID (`C0123ABCD`). Channel posts work only from an agent's Slack conversation.

#### SQL queries

Put the SQL a task should run in `--sql`, and the output format in `--instructions`. Repeat `--sql` for several queries. Each `--sql-description` describes the `--sql` at the same position; pass one for every query or none:

```bash
bruin cloud tasks update --task-id 42 \
  --sql "SELECT count(*) FROM orders WHERE status = 'paid'" --sql-description "Paid orders" \
  --sql "SELECT count(*) FROM refunds" --sql-description "Refunds"
```

Passing `--sql` replaces every query on the task. `--clear-sql` removes them all.

Existing `scheduled-agents` commands remain callable by name when `tasks` appears in help. Use them for existing scheduled agents and pipeline triggers.

### `scheduled-agents`

Manage scheduled agents — recurring agent tasks triggered by cron or pipeline success.

#### `list` / `get`

```bash
bruin cloud scheduled-agents list
bruin cloud scheduled-agents get --scheduled-agent-id 42
bruin cloud scheduled-agents get --scheduled-agent-id 42 --output json
```

`get` includes `notification_integrations`: the channels (Slack, email, ...) that receive each run's result. They're set under Notifications on the scheduled agent page, not through the plan.

#### `create`

Create a scheduled agent from a plan. A plan with a cron activates immediately; without a cron it stays an inactive **draft**. Pass the plan with convenience flags, or via `--state-file` (JSON or YAML with `schedule`, `instructions`, `verified_sqls`, `memory`, ...). Manage pipeline triggers separately with `pipeline-trigger set`; do not put `pipeline_trigger` in the plan.

```bash
bruin cloud scheduled-agents create --agent-id 7 --title "Daily revenue" \
  --cron "0 9 * * *" --timezone UTC --instructions "Summarise yesterday's revenue."

bruin cloud scheduled-agents create --agent-id 7 --state-file ./plan.yaml
```

#### `update`

Update a run's title, plan, or activation with `--active=true` / `--active=false`. Only the flags you pass change. Activating requires a cron or a configured pipeline trigger.

```bash
bruin cloud scheduled-agents update --scheduled-agent-id 42 --cron "0 8 * * 1"
bruin cloud scheduled-agents update --scheduled-agent-id 42 --state-file ./plan.yaml
```

`--same-thread` (`same_thread` in the plan) makes every run continue one thread, so the agent sees its earlier runs. A new thread starts after 30 runs, after a failed run, or when the agent or owner changes; runs started by someone other than the owner get their own thread.

```bash
bruin cloud scheduled-agents update --scheduled-agent-id 42 --same-thread
bruin cloud scheduled-agents update --scheduled-agent-id 42 --same-thread=false
```

`--output-schema` / `--output-schema-file` (on `create` and `update`) set a JSON Schema that each run's final answer matches, returned as `structured_output` (same agent support as `agents send`). `--clear-output-schema` removes it.

```bash
bruin cloud scheduled-agents update --scheduled-agent-id 42 --output-schema-file ./schema.json
bruin cloud scheduled-agents update --scheduled-agent-id 42 --clear-output-schema
```

#### `trigger`

Run a scheduled agent now, off its schedule — the "Run now" action. The schedule is untouched (the next scheduled run still fires as planned). Refused while a run is already in progress. Prints the execution and thread ids.

```bash
bruin cloud scheduled-agents trigger --scheduled-agent-id 42
```

#### `reset-thread`

Make a same-thread scheduled agent's next run start a new thread. The previous thread is kept.

```bash
bruin cloud scheduled-agents reset-thread --scheduled-agent-id 42
```

#### `delete`

Delete a scheduled agent so it stops firing.

```bash
bruin cloud scheduled-agents delete --scheduled-agent-id 42
```

#### `pipeline-trigger get` / `set` / `delete`

Configure which pipelines' scheduled runs trigger the agent. Triggers are stored
as notification rules, separate from the plan. Setting one preserves
the agent's instructions, cron, and active/paused status.

```bash
bruin cloud scheduled-agents pipeline-trigger set --scheduled-agent-id 42 \
  --project-id analytics --pipeline daily-etl
bruin cloud scheduled-agents pipeline-trigger set --scheduled-agent-id 42 \
  --project-id analytics --pipeline daily-etl --pipeline hourly-etl
bruin cloud scheduled-agents pipeline-trigger set --scheduled-agent-id 42 \
  --subscriptions-file ./subscriptions.json
bruin cloud scheduled-agents pipeline-trigger get --scheduled-agent-id 42 --output json
bruin cloud scheduled-agents update --scheduled-agent-id 42 --active=true
bruin cloud scheduled-agents pipeline-trigger delete --scheduled-agent-id 42
```

For a new pipeline-only task, first `create` with instructions and no cron, then
`pipeline-trigger set`, then `update --active=true`. To switch an existing cron
schedule to pipeline-only, set the pipeline trigger first, then remove the cron
with `update --state '{"schedule":null}'`.

With `--pipeline`, both successful and failed **scheduled** runs trigger the
task; manual runs and backfills do not. The triggered run's prompt includes the
event (`run_succeeded` or `run_failed`), so put outcome-specific handling in the
instructions. A cron can coexist with the pipeline trigger.

For other conditions, pass `--subscriptions-file` with a JSON array of
notification subscriptions instead of `--pipeline`. This example triggers the
agent only when a custom check fails:

```json
[{"event_types": ["asset_failed"], "selector": {"operator": "and", "children": [
  {"field": "project.id", "operator": "equals", "value": "analytics"},
  {"field": "step.type", "operator": "equals", "value": "custom_check"}
]}}]
```

`set` replaces the existing trigger, including custom conditions configured in
the Cloud UI, so run `get` first.
Before deleting the last trigger of an active task, pause it with
`update --active=false` or configure a cron. Otherwise the server rejects deletion.

All three commands accept `--output json` and `--team`. JSON output is
`{"pipeline_trigger":{"id":"daily-etl","project_id":"analytics"}}`,
`{"pipeline_trigger":{"pipelines":[...]}}` or
`{"pipeline_trigger":{"subscriptions":[...]}}`, or `{"pipeline_trigger":null}`
when no trigger remains. Reads require
`scheduled-agent:list`; setting/removing requires `scheduled-agent:manage` and
access to the scheduled agent. Availability is controlled by the Cloud team;
unavailable teams receive an API error.

#### `run-states`

Manage a scheduled agent's **run-state** files — the markdown "memory" the agent persists across runs (keyed by name, upserted on write). Reads and writes both require only the `scheduled-agent:list` ability, so any Cloud-CLI-enabled agent can manage its own run state.

```bash
# List the files on a scheduled agent
bruin cloud scheduled-agents run-states list --scheduled-agent-id 42

# Print one file's content (redirect to save it)
bruin cloud scheduled-agents run-states get --scheduled-agent-id 42 --name memory.md > memory.md

# Create or replace a file (upsert), inline or from a file
bruin cloud scheduled-agents run-states set --scheduled-agent-id 42 --name memory.md --content "notes..."
bruin cloud scheduled-agents run-states set --scheduled-agent-id 42 --name memory.md --content-file ./memory.md

# Delete a file
bruin cloud scheduled-agents run-states delete --scheduled-agent-id 42 --name memory.md
```

---

### `notification-rules`

Manage the team's Cloud notification rules. Start with `schema` to see the supported events, selector fields, delivery types, limits, and a complete example.

```bash
bruin cloud notification-rules schema
bruin cloud notification-rules list
```

Create or fully replace a rule from inline JSON/YAML or a file:

```bash
bruin cloud notification-rules create --rule-file ./notification-rule.yml
bruin cloud notification-rules update --notification-rule-id 42 --rule-file ./notification-rule.yml
```

Example rule:

```yaml
name: Production failures
enabled: true
subscriptions:
  - event_types: [run_failed, asset_failed]
    selector:
      operator: and
      children:
        - field: pipeline.tags
          operator: contains
          value: prod
deliveries:
  - type: slack
    channels: ["#alerts"]
```

Set `enabled: true` or `enabled: false` in the full rule document and use `update` to enable or disable it. Delete a rule by ID:

```bash
bruin cloud notification-rules update --notification-rule-id 42 --rule-file ./notification-rule.yml
bruin cloud notification-rules delete --notification-rule-id 42
```

`create`, `update`, and `delete` require the `notification-rule:manage` token ability. `schema` and `list` require `notification-rule:list`.

---

### `skills`

Manage the team **skill library** — named instruction snippets you attach to agents. Team-scoped (you only see your own team's skills).

```bash
# List
bruin cloud skills list

# Create (body inline or from a file; --all-agents applies it to every agent)
bruin cloud skills create --name reporting --description "How to write reports" --body "Be concise."
bruin cloud skills create --name reporting --description "How to write reports" --body-file ./skill.md --all-agents

# Update (only the fields you pass change)
bruin cloud skills update --skill-id 7 --body-file ./skill.md
bruin cloud skills update --skill-id 7 --all-agents=false

# Delete
bruin cloud skills delete --skill-id 7

# Set which agents have the skill (replaces the set; omit --agent-id to detach all)
bruin cloud skills set-agents --skill-id 7 --agent-id 3 --agent-id 5
```

---

### `cost`

Explore warehouse costs, mirroring the Cost Explorer in the Bruin Cloud UI.

#### `schema`

List the dimensions, filter fields, and time buckets the cost explorer supports for a platform:

```bash
bruin cloud cost schema
bruin cloud cost schema --platform databricks --output json
```

#### `explorer`

Show cost breakdowns over a date range. Group by a dimension, bucket over time, and filter:

```bash
# Total cost for July
bruin cloud cost explorer --start-date 2026-07-01 --end-date 2026-07-31

# Most expensive pipelines
bruin cloud cost explorer --start-date 2026-07-01 --end-date 2026-07-31 --dimension pipeline_id

# Daily trend for two pipelines, as JSON
bruin cloud cost explorer --start-date 2026-07-01 --end-date 2026-07-31 \
  --dimension asset_name --time-dimension day \
  --filter pipeline_id:in:daily-etl --filter pipeline_id:in:ml-features --output json
```

Filters are `field:op:value`; repeat `--filter` for multiple. For op `in`, repeat `--filter` once per value (values for the same field are combined). Large result sets paginate with `--limit` and `--offset` (the response reports the next offset).

---

## Common Workflows

### "My pipeline failed, what happened?"

The fastest path from "something broke" to "here's why":

```bash
bruin cloud runs diagnose --project-id my-project --pipeline my-pipeline --latest
```

That's it. One command.

### Rerun only the failed assets

When a transient issue caused a partial failure, you don't need to rerun everything:

```bash
# First, find the run ID
bruin cloud runs list --project-id my-project --pipeline my-pipeline --status failed

# Then rerun only the failures
bruin cloud runs rerun --project-id my-project --run-id <run-id> --only-failed
```

### Trigger a backfill

Need to reprocess a date range? Trigger a run with explicit dates:

```bash
bruin cloud runs trigger \
  --project-id my-project \
  --pipeline my-pipeline \
  --start-date 2024-01-01 \
  --end-date 2024-01-31
```

To reprocess in batches — one run per month, week, or day — add `--split` (and optionally `--chunk-size`). Combine it with an `--asset` selection to backfill just part of the pipeline:

```bash
# One run per month across the year, for a single asset
bruin cloud runs trigger \
  --project-id my-project \
  --pipeline my-pipeline \
  --start-date 2024-01-01 \
  --end-date 2025-01-01 \
  --split month \
  --asset reporting_summary
```

### Script it with JSON output

All commands support `--output json` for easy integration with `jq` and other tools:

```bash
# Get failed runs as JSON and extract run IDs
bruin cloud runs list \
  --project-id my-project \
  --pipeline my-pipeline \
  --status failed \
  --output json | jq '.[].run_id'
```

## Related Topics

- [Bruin Cloud Overview](/cloud/overview) — What Bruin Cloud is and how it works
- [Cloud MCP](/cloud/mcp-setup) — AI agent integration with Bruin Cloud
- [Run Command](/commands/run) — Running pipelines locally
