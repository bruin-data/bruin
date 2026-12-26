# SQL Assets

Bruin supports running SQL assets against a variety of data platforms natively.

A SQL asset is a single file ending in `.sql` that contains **both** the asset definition and the query body. The definition is a YAML block placed at the top of the file between `/* @bruin` and `@bruin */` markers, followed by the SQL query that produces the asset:

```bruin-sql
/* @bruin

name: dashboard.hello_bq
type: bq.sql

materialization:
    type: table

@bruin */

select 1 as one
union all
select 2 as one
```

The `type` key in the configuration defines what platform to run the query against.

You can see the "Data Platforms" on the left sidebar to see supported types.

::: danger
The definition and the query body of a SQL asset must live in the **same `.sql` file**. You cannot split them — for example, you cannot keep the SQL in `hello_world.sql` and the YAML definition in a sibling `hello_world.asset.yml`. Bruin treats `<name>.asset.yml` files as standalone YAML assets (used for types like [ingestr](./ingestr.md), [sensor](./sensor.md), [seed](./seed.md), and [dashboard](./dashboard.md)), not as companion files to a `.sql` query. If you want a SQL asset, put the `/* @bruin ... @bruin */` header at the top of the `.sql` file containing the query.
:::

## Dependencies

When a SQL asset omits `depends`, Bruin parses its query and adds upstream edges for tables that match assets in the same pipeline. For example, if a query joins `raw.orders` and `raw.customers`, Bruin schedules both assets before the query and shows them in lineage. Matching uses the full asset name and ignores case. A reference to `orders` alone will only match an asset named `orders`.

If the query and the upstream asset resolve to different destination connections, Bruin skips the match. Declare cross-connection dependencies explicitly, including when two connection names point to the same warehouse.

Bruin scans pre-hooks, the main query and post-hooks in the order they run. If a pre-hook creates a temporary table from `raw.orders` and the query reads that table, Bruin treats `raw.orders` as the upstream source. A pipeline asset with the same name as the temporary table does not become a dependency.

Tables read by custom checks, `incremental_predicate` and `merge_sql` count too.

Tables read by a stored procedure count when the asset calls the procedure, not when it only creates it. BigQuery is the exception: it checks that those tables exist on creation unless `strict_mode` is `FALSE`.

Tables read by the asset's [custom checks](/quality/custom) also become upstreams, since checks run after the asset. Checks that fail to render or parse are skipped.

Bruin renders Jinja before detecting dependencies, so conditional SQL contributes the tables in the rendered branch. For incremental tables that Bruin can create on their first run, it also includes sources from the full-refresh branch because the destination may be missing. If rendering or parsing fails, the pipeline still loads with its configured dependencies. Use an explicit `depends` list for dynamic SQL, cross-pipeline URIs, or dependencies that apply across branches.

Inference only applies to assets that leave `depends` out. An asset with any declared dependency keeps exactly that list, and `depends: []` turns inference off for the asset. Pipeline-level default dependencies still apply.

Bruin never infers a dependency that would create a cycle. If assets read each other, the edges between them are left out, and `bruin validate` lists the tables as missing from `depends` so you can declare the ones you want.

Formatting an asset or saving other edits through the editor keeps `depends` absent. Editing the dependency list itself in the editor writes it to the file. To write dependencies into asset files, run `bruin patch fill-asset-dependencies`.

To turn inference off for every pipeline, set the environment variable `BRUIN_DISABLE_SQL_DEPENDENCY_INFERENCE=true`.

## Examples

The examples below show how to use SQL assets in your pipeline. Feel free to change them as you wish according to your needs.

### Simplest: run `SELECT 1`

```bruin-sql
/* @bruin

name: dashboard.hello_bq
type: bq.sql

@bruin */

select 1
```

This operation does not save the result anywhere, it simply runs the query on BigQuery.

### Materialize the data

```bruin-sql
/* @bruin

name: dashboard.hello_bq
type: bq.sql

materialization:
    type: table
@bruin */

select 1 as one
union all
select 2 as one
```

This example will save the result of this query into a table called `dashboard.hello_bq`.

### Incremental processing

```bruin-sql
/* @bruin

name: dashboard.hello_bq
type: bq.sql

materialization:
    type: table
    strategy: delete+insert
    incremental_key: dt
@bruin */

select * from my_upstream
where dt between '{{ start_datetime }}' and '{{ end_datetime }}'
```

This example will incrementally update the data in the destination table using this query. Read more about [materialization here](./materialization.md).

This example also uses Jinja templates, you can read more about [Jinja here](./templating/templating.md).

### Adding quality checks

SQL assets can define quality checks on the columns produced by the query.

```bruin-sql
/* @bruin

name: dashboard.hello_bq
type: bq.sql

materialization:
    type: table

columns:
  - name: one
    type: integer
    checks:
      - name: positive
      - name: unique
@bruin */

select 1 as one
union all
select -1 as one
```

In this example the `one` column is validated to be positive and unique after the query runs.
