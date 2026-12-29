# `prove` Command

`bruin prove` compares the pipelines in your working tree with the version on your default branch and reports what the change can do to your tables. It works on the SQL: it never runs an asset's query, and needs no connection unless you ask it to [read the schema](#reading-the-schema).

For every asset you edited, and every asset that reads a table that changed, it gives one of these answers:

- **Same result**: both versions return the same rows and columns on any data.
- **Only these columns change**: every other column, and the rows themselves, stay the same. It also says when the columns may come in another order.
- **Rows may change**: a filter, join, grouping or key changed, so any column may differ. It lists what changed, such as `new LEFT JOIN on stg.refunds`.
- **Cannot tell**: the asset is not SQL, or its SQL could not be analyzed.

When it can, it also proves which way the rows go:

- **Only removes rows**: every row of the new version is also in the old one, for example after adding a filter or narrowing one, as from `amount > 10` to `amount > 20`.
- **Only adds rows, or repeats some**: every row of the old version is still there, for example after adding a value to an `IN` list, a `UNION ALL` branch or a `LEFT JOIN`.

It then names the columns that change in the rows both versions return. A `LEFT JOIN` on something with one row per key, such as a subquery grouped by that key, neither adds nor removes rows, so it only counts as new columns.

When rows may change "only for these reasons", the list is complete: without the listed differences, the new version reads, joins, filters and groups its tables exactly like the old one. The list does not cover columns that are also computed differently. When the output just says "rows may change", there may be other reasons too.

The columns you declare on an asset only help to name what changes. When a `SELECT *` or `struct.*` returns columns that neither the SQL of an asset nor the schema tells, they appear together as `other columns of <table>`. These can overlap with a column that is listed by name.

A change follows the tables downstream. If `stg.orders` changes only its `tax` column, an asset that reads `amount` is proven to return the same result, and an asset that filters on `tax` may return other rows.

::: warning
`prove` is experimental. "Rows may change" and "cannot tell" don't mean that the result does change; they mean that the SQL alone does not prove otherwise. Use [`data-diff`](/commands/data-diff) to compare the data itself.
:::

## Scripts and stored procedures

An asset does not need a materialization. When its SQL is a script or a `CREATE PROCEDURE`, `prove` follows every table from statement to statement, temporary ones included, and gives an answer for each table that the script writes:

```text
Only these columns change:
  load.orders, which writes:
    mart.customers: same result
    mart.orders: only these columns change: tax
  report.tax: total; reads mart.orders
```

Assets that read one of those tables are compared too, even if the table does not carry the name of the asset that writes it.

It follows `CREATE TABLE`, `CREATE TABLE AS`, `SELECT INTO`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `MERGE`, `DROP`, variables, `IF` branches, row counts such as `@@ROWCOUNT`, and error handlers. A cursor loop such as `FOR r IN c LOOP` that only inserts one row at a time is read as the `INSERT ... SELECT` it amounts to. For a `CREATE PROCEDURE`, the answer is about the tables it writes when it is called.

It reads the procedural language of each platform:

| Platform | What it reads |
|----------|---------------|
| SQL Server, Synapse, Fabric | T-SQL procedures, with or without semicolons and `BEGIN`: `#temp` tables, table variables, `TRY ... CATCH`, cursors, `OUTPUT INTO` |
| Oracle | PL/SQL procedures, functions, packages and anonymous blocks |
| Postgres, Redshift, Vertica | PL/pgSQL procedures, functions and `DO` blocks |
| MySQL | Procedures, with cursors, `EXIT` handlers and `CONTINUE HANDLER FOR NOT FOUND` |
| Snowflake, BigQuery, Databricks | Procedures, scripts and blocks |

These limit what it can tell:

- Other loops, such as a T-SQL `WHILE @@FETCH_STATUS = 0`, `CASE` statements in BigQuery and Snowflake, `ALTER TABLE` and `INSERT ... ON CONFLICT` are only compared as a whole. If anything in them or in what they read changes, the tables they write are reported as "cannot tell".
- `CALL`, `EXEC` and SQL that is put together at run time can do anything. The exceptions are SQL in a constant string and procedures of the same Oracle package or block, which are followed. The tables that such a script writes itself are reported as "cannot tell", and the asset is listed under "Not followed", as nothing says which other tables the code reads or writes.
- A Snowflake procedure with a `DECLARE` section is only read when its body is quoted with `$$` or `'`.
- Procedures in languages such as Python, Java or JavaScript are not read. Neither are triggers.
- An `INSERT` without a column list does not say which columns it fills, unless the script creates the table or `--read-schema` can read it.
- A view is not followed if the script later writes a table that the view reads.

## Reading the schema

`SELECT *`, `struct.*` and column names without a table can only be compared exactly when the columns of the table are known. For a table that a SQL asset replaces on every run, `prove` takes them from that asset's SQL. For other tables, such as raw ones, add `--read-schema`:

```bash
bruin prove --read-schema
```

It reads the columns of the tables behind the affected assets through your connections, the same way `bruin run` does. No asset query runs and no rows are read. How depends on the platform:

- BigQuery, Databricks and Athena are asked through their metadata APIs. Databricks and Athena fall back to SQL such as `DESCRIBE` when the API can't be used.
- Platforms with a `DESCRIBE`, such as Snowflake and DuckDB, use that.
- The others, such as Postgres, SQL Server and Oracle, get a `SELECT *` that returns zero rows.

Tables that cannot be read are listed at the end, and the answers then rely on the SQL alone there.

## Usage

```bash
bruin prove [FLAGS] [path]
```

The path is a pipeline or a folder of pipelines, and defaults to the current directory. Run it on the whole repository to follow a change across pipelines.

Uncommitted and untracked files are part of the comparison. The base version is read from Git into a temporary folder, so your working tree is left alone.

## Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--base` | str | Where the current branch left the default branch | The branch, tag or commit to compare with. |
| `--read-schema` | bool | `false` | Read the columns of the tables that no SQL asset builds from the database. |
| `--environment`, `--env` | str | The default environment | The environment whose connections `--read-schema` uses. |
| `--config-file` | str | `.bruin.yml` in the repository | The path to the `.bruin.yml` file. |
| `--secrets-backend` | str | - | The source of the connections' secrets, if not `.bruin.yml`. |
| `--start-date` | str | Beginning of the previous UTC day | Start date used to render the templates. |
| `--end-date` | str | End of the previous UTC day | End date used to render the templates. |
| `--var` | str | - | Override a pipeline variable. Same syntax as `bruin run`'s `--var`; repeatable. |
| `--output`, `-o` | str | `plain` | `plain` or `json`. |

The command exits with `0` whatever it finds, and with `1` when it cannot compare the two versions.

## Example

```text
$ bruin prove
Compared 8 assets with origin/main (e472d711).

Cannot tell:
  ml.score: it is not a SQL asset, and a table it depends on changed; reads stg.orders

Rows may change, and only for these reasons:
  mart.taxed
    - reads stg.orders, where these columns change: tax

Only these columns change:
  mart.revenue: tax; reads stg.orders
  stg.orders: tax

Edited, and proven to return the same result:
  stg.customers

1 more read a changed table and are proven to return the same result.
The other 2 neither changed nor read a changed table.
```

## What the answers assume

- Both versions are valid SQL, and the functions they call return the same output for the same input. Functions and BigQuery variables that the asset itself defines before its query are compared too. A changed function that is created elsewhere is not seen.
- A column list from `--read-schema`, or from the SQL of the asset that builds a table, is what the table looks like when both versions run.
- Two columns that are joined with `=` have the same type. If a platform converts text to a number to compare it, one row can match several keys that are written differently.
- On most platforms, valid SQL also means that no column name is repeated: in `SELECT *, 1 AS a FROM t`, the table `t` has no column `a`.
- Templates are rendered for one date range and one set of variables, for a regular run and for a full refresh. A template that takes another branch on other dates or variables is only compared for the branch it took.
- Values from sequences, `IDENTITY` columns and other automatic numbering are not compared.
- `ORDER BY ... LIMIT` and `ROW_NUMBER()` pick the same rows when there are ties.
- A script runs to the end in both versions, or stops at the same statement.
- The answer is about what the new version writes. With an incremental strategy, or a script that adds to a table, rows written before the change keep their old values until a full refresh.
- Tables that a hook reads are not followed unless the asset's query reads them too.

Changed files that belong to no asset, such as a module that Python assets import, are listed at the end of the output as not checked.
