---
name: move-secrets-to-1password
description: Use when asked to move connection secrets out of .bruin.yml into 1Password, link connections to 1Password items, or set up a 1Password vault for Bruin connections.
---

# Move Secrets to 1Password

## When to Use

Use this skill when the user wants passwords, tokens or key files out of `.bruin.yml` and into 1Password, or wants connections linked to 1Password items with `bruin_external_vault: op://<vault>/<item>`.

## Rules

- Only use the Bruin CLI commands below. Never call `op` yourself, never write a script that does, and never edit `.bruin.yml` by hand. `move-to-vault` checks every move: it plans first, reads the new item back, and leaves `.bruin.yml` untouched if anything fails.
- Never print secret values. Don't show the contents of `.bruin.yml`, and don't run `bruin connections list`, even with `--as-written`: connections that weren't moved still hold their secrets in the file. Plans and move results list setting names and links only.
- Show the plan and wait for the user's OK before moving anything.
- Move everything in one command, not one command per connection. 1Password asks the user to approve access once per command.
- Leave what the CLI keeps in `.bruin.yml` as it is, and tell the user why. Don't work around it, for example by replacing a token with a `${VAR}` reference.

## Before You Start

- Check `bruin version`. These commands need Bruin CLI 0.11.850 or newer; otherwise ask the user to run `bruin upgrade`.
- Bruin uses the 1Password CLI (`op`). If a command fails because `op` is missing or not signed in, stop and tell the user what to do:
  - `op` not installed: install the 1Password CLI (https://developer.1password.com/docs/cli/get-started/).
  - `op` installed but not connected: in the 1Password app, turn on **Settings → Developer → Integrate with 1Password CLI**.
  - Unattended runs, such as CI: set `OP_SERVICE_ACCOUNT_TOKEN` to a 1Password service account token.
- 1Password may show an approval prompt, sometimes behind other windows. Tell the user to look for it if a command seems to wait.

## Steps

1. **Pick the vault.**
   - `bruin connections vaults -o json` returns `[{"id", "name", "uri"}]`. Use a vault's `uri`, such as `op://Bruin Demo`, as `--vault`.
   - To create one: `bruin connections vaults create --name "<name>" -o json`. Only the user can open a new vault until they share it in 1Password; say so.
   - Ask the user which vault to use. Don't pick one for them unless there's only one.
2. **Plan the move without changing anything.**
   - Every unlinked connection of an environment: `bruin connections move-to-vault --env <env> --all --vault "<uri>" --dry-run -o json`
   - Some connections: repeat `--name`, as in `--name analytics_pg --name events_pg`.
   - With `--all` or several `--name`s, the output is `{"plans": [...], "skipped": [...]}`. With a single `--name`, it is that one plan. Each plan has `bruin_external_vault` (the new item), `moves` (settings going to the item, `secret: true` on secrets, `file` on key files that get attached) and `stays` (settings that stay in `.bruin.yml`, each with a `reason`). `skipped` lists connections that can't move, with the reason in `error`.
   - The dry run doesn't contact 1Password.
3. **Show the plan and ask.** For each connection: the new item, what moves, which key files get attached, what stays and why, and what is skipped and why. Then wait for the user's OK.
4. **Move in one command.** Run the same command with `--yes` in place of `--dry-run`:
   - `bruin connections move-to-vault --env <env> --all --vault "<uri>" --yes -o json`
   - With `--all` or several `--name`s, the output is `{"moved": [...], "failed": [...], "skipped": [...]}`. Each moved connection has its `bruin_external_vault` and any `attached` key files; each failed one has its `error`. A failure doesn't stop the others, and a failed connection keeps its settings.
   - With a single `--name`, the output is `{"status": "success", "bruin_external_vault": "...", "attached": [...], "warnings": [...]}`, or `{"error": "..."}` if the move failed.
   - If a connection fails because it changed after its plan was shown, plan again and ask again.
5. **Check the result.**
   - Use the move results: they list each moved connection's link and attached key files.
   - Test each moved connection: `bruin connections test --env <env> --name <connection> -o json`. 1Password may ask for approval again.

## What Stays in `.bruin.yml`

The plan gives a reason for each. Tell the user, and leave them as they are:

- The Bruin Cloud connection (type `bruin`): its token can't be read from 1Password yet. It stays in `.bruin.yml`.
- `${ENV_VAR}` values: they already come from an environment variable, and values in an item are used as they are.
- Paths on this machine that aren't key files, such as `temp_directory`, `ssl_ca_path` or a DuckDB `path`.
- Bruin's own settings, such as `max_concurrent_assets` and `use_cloud`.
- Values with a YAML tag, and settings shared with other parts of the file through YAML anchors.

Key files such as `service_account_file` or `private_key_path` are usually attached to the item. A key file that can't be attached, for example one larger than 1 MiB, stays in `stays` with its reason. Only for files listed in a successful move's `attached`: the connection no longer reads the local file, and Bruin doesn't delete it. Tell the user they can delete those once nothing else uses them.

## Several Environments

Run the steps once per environment. If two environments use the same vault, the plan warns that anyone who can open the vault can read both environments' connections; pass that warning on.

## Output

Return:

- The vault used, and whether it was created.
- Connections moved, with their links and attached key files.
- Connections skipped or failed, with the reason.
- Settings that stayed in `.bruin.yml`, with the reason.
- Connection test results.
- Commands run.
