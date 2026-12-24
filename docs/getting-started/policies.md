# Policies

Bruin supports **policies** to verify that data transformation jobs follow best practices and organization-wide conventions. In addition to built-in lint rules, Bruin also allows users to define **custom lint rules** using a `policy.yml` file.

This document explains how to define, configure, and use custom linting policies.

> [!NOTE]
> For the purpose of this document, a `resource` means either an `asset` or a `pipeline`.
>
## Quick Start

1. Create a `policy.yml` file in your project root.
2. Define custom rules under `custom_rules` (optional if only using built-in rules).
3. Group rules into `rulesets`, specifying which resource they should apply to using selectors.

Example:

```yaml
rulesets:
  - name: ruleset-1
    selector:
      - path: .*/foo/.*
    rules:
      - asset-has-owner
      - asset-name-is-lowercase
      - asset-has-description
```

🚀 That's it! Bruin will now lint your assets according to these policies.

To verify that your assets satisfy your policies, you can run:

```sh
bruin validate /path/to/pipelines
```

> [!tip]
> `bruin run` normally runs fast lint checks before pipeline execution. Run `bruin validate` first to enforce [agent rules](#agent-rules) too.

## Rulesets

A **ruleset** groups one or more rules together and specifies which resources they apply to, based on selectors.

Each ruleset must include:

- **name**: A unique name for the ruleset.
- **selector** (optional): One or more predicates to select the applicable resources.
- **rules**: List of rule names (built-in or custom) to apply.

If a **selector** is not specified, the ruleset applies to **all resources**.

>[!NOTE]
> Names be must alphanumeric or use dashes (`-`). This applies to both `rulesets` and `rules`.

### Selector Predicates

Selectors determine which resources a ruleset should apply to. Supported predicates are:

| Predicate | Target | Description |
| :--- | :--- | :--- |
| `path` | `asset`, `pipeline` | path of the asset/pipeline |
| `pipeline` | `asset`, `pipeline` | name of the pipeline |
| `asset` | `asset` | name of the asset |
| `tag` | `asset` | asset tags |

Each predicate is a regex string.

::: info
If multiple selectors are specified within a ruleset, **all selectors must match** for the ruleset to apply
:::

If no selectors are defined for a ruleset, **the ruleset applies to all resources**. Some selectors only work with certain
rule targets. For instance `tag` selector only works for rules that [target](#targets) assets. Pipeline level rules will just ignore
this selector.

> [!TIP]
> If your ruleset only contains asset selectors, but uses `pipeline` rules, then those pipeline rules will apply to all pipelines. Make sure to define a `pipeline` or `path` selector if you don't intend for that to happen.

### Example

```yaml
rulesets:
  - name: production
    selector:
      - path: .*/prod/.*
      - tag: critical
    rules:
      - asset-has-owner
      - asset-name-is-lowercase
```

In this example:

- `production` applies **only** to resources that match both:
  - path regex `.*/prod/.*`
  - and have a tag matching `critical`.

## Custom Rules

Custom lint rules are defined inside the `custom_rules` section of `policy.yml`.

Each rule must include:

- **name**: A unique name for the rule.
- **description**: A human-readable description of the rule.
- Either **criteria**, an [expr](https://expr-lang.org/) boolean expression that must evaluate to `true`, or **prompt** and **connection** for an [agent rule](#agent-rules).

### Example

```yaml
custom_rules:
  - name: asset-has-owner
    description: every asset should have an owner
    criteria: asset.Owner != ""
```

### Targets

Custom rules can have an optional `target` attribute that defines what resource the rule acts on. Valid values are:

- `asset` (default)
- `pipeline`

### Example

```yaml
custom_rules:

  - name: pipeline-must-have-prefix-acme
    description: Pipeline names must start with the prefix 'acme'
    criteria: pipeline.Name startsWith 'acme'
    target: pipeline

  - name: asset-name-must-be-layer-dot-schema-dot-table
    description: Asset names must be of the form {layer}.{schema}.{table}
    criteria: len(split(asset.Name, '.')) == 3
    target: asset # optional

rulesets:
  - name: std
    rules:
      - pipeline-must-have-prefix-acme
      - asset-name-must-be-layer-dot-schema-dot-table
```

### Example: enforce that the asset name matches its file path

Because `criteria` has access to the full asset struct, you can enforce a naming convention that ties an asset's name to where its file lives on disk. For example, to require that an asset named `bronze.transactions` is defined in `assets/bronze/transactions.sql` (or `.py`), match the asset's file path against the `{schema}/{table}` derived from its name:

```yaml
custom_rules:
  - name: asset-name-matches-file-path
    description: "Asset {schema}.{table} must live at assets/{schema}/{table}.*"
    criteria: 'asset.ExecutableFile.Path matches ("/assets/" + split(asset.Name, ".")[0] + "/" + split(asset.Name, ".")[1] + "[.][^/]+$")'

rulesets:
  - name: std
    rules:
      - asset-name-matches-file-path
```

Notes:

- `asset.ExecutableFile.Path` is the absolute path to the asset file. The `matches` regex anchors the location: `/assets/{schema}/{table}.<ext>` must appear at the **end** of the path, so files stored elsewhere (e.g. `tasks/bronze/transactions.sql`) or nested deeper (e.g. `assets/archive/bronze/transactions.sql`) are still flagged. `[.][^/]+$` matches any single extension (`.sql`, `.py`, …) without hardcoding it.
- This example assumes a two-part `schema.table` name. For a three-part `layer.schema.table` convention, adjust the `split` indices accordingly (e.g. join the first two parts for the folder path).

### Variables

`criteria` has the following variables available for use in your expressions:

| Name | Target |
| ---  | --- |
| asset | `asset` |
| pipeline | `asset`, `pipeline` |

::: warning
The variables exposed here are direct Go structs, therefore it is recommended to check the latest version of these given structs.

In the future we will create dedicated schemas for custom rules with standards around them.
:::

### Agent rules

Use a prompt when the rule requires judgment. For example, an expression can check that an asset has a description, while an agent can check whether that description agrees with the SQL. Prefer expressions for exact checks: agent results can vary and each review can incur a cost.

Install the agent CLI on your `PATH` and sign in. For local reviews, omit `api_key` in `.bruin.yml` to use the CLI's saved login. For example, if you're signed in to Claude Code with a subscription, this connection uses that plan:

```yaml
default_environment: default
environments:
  default:
    connections:
      anthropic:
        - name: policy-reviewer
```

The same setup works for Codex and OpenCode Zen. Run `claude auth login`, `codex login` or `opencode auth login` if needed. Bruin runs the CLI locally, but the CLI still sends review data to the provider. Usage counts against the account the CLI uses.

For CI, set `api_key` on the connection through your secret store, for example `api_key: ${ANTHROPIC_API_KEY}`. A configured key takes precedence over the local login. Bruin does not forward API keys from your shell unless you reference them in the connection. If the key is empty, Bruin uses local authentication even on CI runners.

| Connection type | CLI | `model` on the rule |
| --- | --- | --- |
| `openai` | Codex (`codex`) | Optional, defaults to the CLI's model |
| `anthropic` | Claude Code (`claude`) | Optional, defaults to the CLI's model |
| `opencode` | OpenCode (`opencode`) | Required, use `opencode/<model>` for OpenCode Zen |

In `policy.yml`, use the same selectors as for other rules:

```yaml
custom_rules:
  - name: describe-grain
    description: The description must explain what one row represents.
    connection: policy-reviewer
    prompt: |
      Compare the description with the SQL grouping keys. Report any missing
      or contradictory keys, including the time period for time-based groups.
  - name: consistent-units
    target: pipeline
    description: Revenue columns must use consistent units.
    connection: policy-reviewer
    prompt: Compare revenue calculations across assets. Flag any mix of cents and dollars under the same column name.

rulesets:
  - name: sales
    selector:
      - pipeline: sales
    rules: [describe-grain, consistent-units]
```

Bruin calls the agent once per matching rule and target. An asset review includes pipeline metadata and just that asset. A pipeline review includes **all assets in the matched pipeline**, even when you use asset selectors or `--exclude-tag`. Validating a single asset skips pipeline rules.

Bruin wraps your prompt with examples and asks the agent to report all proven violations in one response, skip suggestions and pass when the evidence is ambiguous. Bruin does not retry findings. Before making a rule block CI, pin a model and run the rule several times on a known violation, a minimal fix and a compliant example. If the fix still fails, narrow the rule or change the model.

The provider receives source code, descriptions, columns, dependencies, checks, materialization and selected metadata. Bruin omits connection configuration, secret mappings, asset parameters and the pipeline variables map. Keep sensitive values out of source and metadata, and only run policies you trust.

Run `bruin validate` in CI. Each string in the agent's `{"issues":["..."]}` response becomes a critical issue with the rule description and the finding as context. An empty array passes. A missing connection or CLI, failed command, two-minute timeout or invalid response fails validation. `bruin validate --fast` and `bruin run` skip agent calls.

By default, critical issues make `bruin validate` exit nonzero. As with other rules, `--output json` reports findings without changing the exit code. To save the report and enforce it in CI:

```sh
bruin validate --output json > validation.json &&
  jq -e 'all(.[].issues[][]; .severity != "critical")' validation.json
```

## Built-in Rules

Bruin provides a set of built-in lint rules that are ready to use without requiring a definition.

<table>
  <thead>
    <tr>
      <th width="45%">Rule</th>
      <th>Target</th>
      <th>Description</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td><code>asset-name-is-lowercase</code></td>
      <td><code>asset</code></td>
      <td>Asset names must be in lowercase.</td>
    </tr>
    <tr>
      <td><code>asset-name-is-schema-dot-table</code></td>
      <td><code>asset</code></td>
      <td>Asset names must follow the format <code>schema.table</code>.</td>
    </tr>
    <tr>
      <td><code>asset-has-description</code></td>
      <td><code>asset</code></td>
      <td>Assets must have a description.</td>
    </tr>
    <tr>
      <td><code>asset-has-owner</code></td>
      <td><code>asset</code></td>
      <td>Assets must have an owner assigned.</td>
    </tr>
    <tr>
      <td><code>asset-has-columns</code></td>
      <td><code>asset</code></td>
      <td>Assets must define their columns.</td>
    </tr>
    <tr>
      <td><code>asset-has-primary-key</code></td>
      <td><code>asset</code></td>
      <td>Assets must define at least one column as a primary key.</td>
    </tr>
    <tr>
      <td><code>asset-has-checks</code></td>
      <td><code>asset</code></td>
      <td>Asset must have at least one check (<code>column</code> or <code>custom_checks</code>).</td>
    </tr>
    <tr>
      <td><code>asset-has-tags</code></td>
      <td><code>asset</code></td>
      <td>Asset must have at least one tag.</td>
    </tr>
    <tr>
      <td><code>column-has-description</code></td>
      <td><code>asset</code></td>
      <td>All columns declared by Asset must have description.</td>
    </tr>
    <tr>
      <td><code>column-name-is-snake-case</code></td>
      <td><code>asset</code></td>
      <td>Column names must be in <code>snake_case</code>.</td>
    </tr>
    <tr>
      <td><code>column-name-is-camel-case</code></td>
      <td><code>asset</code></td>
      <td>Column names must be in <code>camelCase</code>.</td>
    </tr>
    <tr>
      <td><code>column-type-is-valid-for-platform</code></td>
      <td><code>asset</code></td>
      <td>Ensure that column types declared by asset are valid types in the relevant platform (BigQuery and Snowflake only).</td>
    </tr>
    <tr>
      <td><code>description-must-not-be-placeholder</code></td>
      <td><code>asset</code></td>
      <td><code>asset</code> and <code>column</code> descriptions must not contain placeholder strings</td>
    </tr>
    <tr>
      <td><code>asset-has-no-cross-pipeline-dependencies</code></td>
      <td><code>asset</code></td>
      <td>Assets must not depend on assets in other pipelines.</td>
    </tr>
    <tr>
      <td><code>pipeline-has-notifications</code></td>
      <td><code>pipeline</code></td>
      <td>Pipeline must declare at least one notification channel</td>
    </tr>
    <tr>
      <td><code>pipeline-has-retries</code></td>
      <td><code>pipeline</code></td>
      <td>Pipeline must have retries > 0</td>
    </tr>
    <tr>
      <td><code>pipeline-has-start-date</code></td>
      <td><code>pipeline</code></td>
      <td>Pipeline must have a `start_date`</td>
    </tr>
    <tr>
      <td><code>pipeline-has-metadata-push</code></td>
      <td><code>pipeline</code></td>
      <td>Pipeline must push it's metadata</td>
    </tr>
    <tr>
      <td><code>query-matches-columns</code></td>
      <td><code>asset</code></td>
      <td>Columns in the query must exactly match the columns defined in the asset metadata, and vice versa.</td>
    </tr>
  </tbody>
</table>

You can directly reference these rules in `rulesets[*].rules`.

## Full Example

```yaml
custom_rules:
  - name: asset-has-owner
    description: every asset should have an owner
    criteria: asset.Owner != ""

rulesets:
  - name: production
    selector:
      - path: .*/production/.*
      - tag: critical
    rules:
      - asset-has-owner
      - asset-name-is-lowercase
      - asset-has-description
  - name: staging
    selector:
      - asset: stage.*
      - pipeline: staging
    rules:
      - asset-name-is-lowercase
```

## Further Reading

- [Expr Language Documentation](https://expr-lang.org/)
