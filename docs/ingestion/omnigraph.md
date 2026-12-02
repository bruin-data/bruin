# Omnigraph

[Omnigraph](https://github.com/ModernRelay/omnigraph) is a graph database with typed nodes and edges, branches, and a commit history.

Bruin supports Omnigraph as both a source and a destination for [Ingestr assets](/assets/ingestr): you can load tables from your warehouse into the nodes and edges of a graph, and you can extract them back. **This is a beta.** The limits are listed in [ingestr's Omnigraph page](https://getbruin.com/docs/ingestr/supported-sources/omnigraph.html) and summarised below.

An Omnigraph asset is checked by Bruin as a reverse-ETL destination: `incremental_strategy` is required, and `append`, `merge` and `replace` are the strategies it takes. Bruin does not run SQL on a graph, so quality checks and column lineage are not available for an Omnigraph destination.

## Configuration

### Step 1: Add a connection to .bruin.yml file

```yaml
    connections:
      omnigraph:
        - name: "my_graph"
          host: "omnigraph.example.com"
          graph: "crm"
          token: "YOUR_BEARER_TOKEN"
```

- `host`: The Omnigraph server.
- `port` (optional): The port. When you set `secure: "false"`, the default is 8080.
- `graph`: The graph to use.
- `token`: A bearer token the server accepts. Use either `token` or the OAuth fields below.
- `client_id`, `client_secret`, `token_endpoint`, `scope` (optional), `audience` (optional): OAuth client credentials. Bruin passes them to ingestr, which asks the token endpoint for an access token and renews it before it expires. The managed Omnigraph platform issues data tokens in a step that only the `omnigraph` CLI performs, and ingestr does not do that step.
- `secure` (optional): Use HTTPS. Default `"true"`. Set `"false"` for a local server.
- `branch` (optional): The branch to read and write. Default `main`.
- `atomic` (optional): With `"true"`, a load writes to a staging branch and merges it only when every chunk has committed. Replace always does this.
- `allow_partial_merge` (optional): With `"true"`, a merge may leave out properties of the type. Omnigraph then erases them on the rows that match.
- `pin` (optional): With `"true"`, a source run reads a branch forked at the head commit, so several types come from the same commit. It needs permission to create and delete a branch.

The connection a destination asset uses is named in the asset's `connection`. A source asset names it in `source_connection`. If an asset does not name one, Bruin uses `omnigraph-default`.

### Step 2: Create an asset file for loading a graph

Every node type and every edge type is one table, and the name of the type is the table name. The type must already be in the graph's schema: Bruin does not create types. Source columns must have the names of the properties.

```yaml
name: crm.load_contact
type: ingestr
connection: my_graph

parameters:
  source_connection: postgres
  source_table: 'public.contacts'
  destination: omnigraph
  destination_table: Contact
  incremental_strategy: merge

columns:
  - name: contact_id
    primary_key: true
```

- `connection`: The Omnigraph connection to write to.
- `destination`: Always `omnigraph`.
- `destination_table`: The node or edge type. The asset `name` can stay a name of your choice.
- `incremental_strategy`: `append`, `merge` or `replace`. It is required.
- `columns`: Mark the `@key` properties of the type with `primary_key: true`. For an edge, the key is `_from` and `_to`.

An edge table needs the columns `_from` and `_to`, which hold the keys of the two nodes:

```yaml
name: crm.load_works_at
type: ingestr
connection: my_graph
depends:
  - crm.load_contact
  - crm.load_account

parameters:
  source_connection: postgres
  source_table: "query:select contact_id as _from, account_id as _to, role from public.employments"
  destination: omnigraph
  destination_table: WorksAt
  incremental_strategy: merge

columns:
  - name: _from
    primary_key: true
  - name: _to
    primary_key: true
```

Load the node types first. An edge to a node that is not committed yet is refused, so use `depends` as above.

### Strategies

| Strategy | Behaviour |
| --- | --- |
| `append` | Insert. A key that already exists is refused. |
| `merge` | Insert new keys, and replace the whole entity for keys that exist. The type needs a `@key`. A merge that omits a property of the type is refused, because Omnigraph would erase it. |
| `replace` | Build the new table on a staging branch and merge it in, so readers see the old table or the new one. Refused for a node type that edges refer to, and for a source with no rows. |

A load is sent in commits of at most 8,192 rows, because Omnigraph accepts no more than that in one commit. A run that fails part way keeps the commits that were done, unless `atomic` is `"true"`.

## Using Omnigraph as a source

```yaml
name: main.contacts_from_graph
type: ingestr
connection: duckdb-default

parameters:
  source_connection: my_graph
  source_table: Contact
  destination: duckdb
```

- `source_table`: The node or edge type to extract.
- Without an incremental key, the whole type is extracted in one consistent read.
- With `incremental_key` set to a `Date` or `DateTime` property of a node type, only rows in the run's interval are read, and both ends of the interval are inclusive.

```yaml
parameters:
  source_connection: my_graph
  source_table: Contact
  destination: duckdb
  incremental_strategy: merge
  incremental_key: updated_at
```

An edge table has the columns `_from` and `_to` and then the edge properties.

## Beta limits

- At most 8,192 rows of one type in one commit, so a load is many commits.
- Commits get slower as a table grows, and a load builds no index.
- Loads are serial. There is no parallel write.
- A merge replaces the whole entity. A NULL, or a column that is left out, erases the stored value.
- No `update`, `delete`, `delete+insert` or `scd2`. No `Blob` properties.
- Incremental extract works on node types only.
- Measured with a local server: 20-23k rows/s to append one million rows, 125k rows/s to extract them in full. The full table is in ingestr's page.
