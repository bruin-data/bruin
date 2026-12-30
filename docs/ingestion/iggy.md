# Apache Iggy

[Apache Iggy](https://iggy.apache.org/) is a persistent message streaming platform written in Rust, with streams, topics, partitions and consumer groups.

Bruin supports Iggy as a source for [Ingestr assets](/assets/ingestr). You can use it to load the messages of an Iggy topic into your data warehouse, either as a one-off snapshot or continuously. For more details, see the [ingestr Iggy docs](https://getbruin.com/docs/ingestr/supported-sources/iggy.html).

## Configuration

### Step 1: Add a connection to .bruin.yml file

```yaml
connections:
  iggy:
    - name: "my_iggy"
      host: "localhost"
      port: 8090
      username: "iggy"
      password: "iggy"
      stream: "shop"
      group_id: "warehouse"
```

- `host` (required): The Iggy server host.
- `port` (optional): The Iggy TCP port. Defaults to `8090`.
- `username` (required): The Iggy user.
- `password` (required): The user's password.
- `stream` (required): The Iggy stream that holds the topics you want to read.
- `group_id` (optional): The consumer group used in streaming mode. Defaults to `ingestr`. Use a separate group for each destination.

The connection uses plaintext TCP, so run it on a trusted network.

### Step 2: Create an asset file for data ingestion

Set `source_table` to the topic name:

```yaml
name: raw.iggy_orders
type: ingestr
connection: postgres

parameters:
  source_connection: my_iggy
  source_table: 'orders'
  destination: postgres
  incremental_strategy: merge

columns:
  - name: iggy_msg_id
    primary_key: true
```

With `merge`, each run adds messages to the table, and loading the same message again does not duplicate it. Without `incremental_strategy`, the strategy is `replace`: each run replaces the whole table with the messages from its date range, even if there are none.

### Step 3: [Run](/commands/run) asset to ingest data

```bash
bruin run assets/iggy_orders.asset.yml
```

A run loads the messages that the Iggy server received between `--start-date` and `--end-date`. The default is the previous UTC day, so messages sent today are not loaded. To load other messages, set the dates. For example, this loads all messages from 2026 that are still on the server:

```bash
bruin run --start-date 2026-01-01 --end-date 2027-01-01 assets/iggy_orders.asset.yml
```

Messages that arrive after the run starts are not included. A run does not change consumer offsets.

## Continuous (streaming) ingestion

Set `stream: true` to consume the topic continuously through the consumer group in `group_id`:

```yaml
name: raw.iggy_orders_stream
type: ingestr
connection: postgres

parameters:
  source_connection: my_iggy
  source_table: 'orders'
  destination: postgres
  stream: true
  flush_interval: 30s
```

```bash
bruin run --stream assets/iggy_orders_stream.asset.yml
```

Streaming resumes from the group's stored offsets, which are committed only after a successful write to the destination. Delivery is at least once, so the default strategy is `merge` on `msg_id`. Use a different destination table than batch runs. See [Streaming assets](/assets/ingestr#streaming-assets) for the general behaviour.

## Schema

| Column | Type | Contents |
| --- | --- | --- |
| `iggy_msg_id` (`msg_id` when streaming) | string | Stable ID built from stream, topic, partition, partition incarnation and offset |
| `data` | JSON | The payload: the original JSON value, a JSON string for other text, or a base64 string for binary data |
| `iggy` | JSON | Stream, topic, partition, offset, message ID, server and origin timestamps, raw headers and payload encoding |
