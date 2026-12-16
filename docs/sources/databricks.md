# Databricks source

`SOURCE=databricks`. Polls each Delta table in `DATABRICKS_TABLES` every
`DATABRICKS_POLL_INTERVAL_SECONDS` (60 by default). The first poll of a table reads a
snapshot; later polls read only the commits since, from the table's change data feed.
Inserts and updates arrive within about one poll interval.

> **Two backends.** `DATABRICKS_BACKEND=sql` reads the tables through a Databricks SQL
> warehouse with `databricks-sql-connector` (see
> [Real Databricks](#real-databricks-sql-warehouse)). `DATABRICKS_BACKEND=delta` (the
> default) reads open-source Delta Lake tables from a local directory with
> [delta-rs](https://delta-io.github.io/delta-rs/), for local development. Both run the
> same client contract tests; settings names, keys, cursors and document shape are the
> same for both. The `sql` contract suite passes on a real SQL warehouse.

Pair it with [`SINK=arango_graph`](../graph-sink.md) to write rows as vertices and edges
of a named graph, or with the default `SINK=arango` to store each row as an envelope.

| | |
|---|---|
| Kind | `row` |
| Delivery | poll, a snapshot then the Delta change data feed (CDF) |
| Keys | `databricks_{catalog.schema.table}_{primary key}`, deterministic, so a re-read overwrites |
| Cursor | per table in `connector_state`, key `{workspace}:{table}`: `{version, last_synced_at}` |
| Access | read-only: the connector only reads table data, history and properties |

## Setup

1. **Turn on the change data feed** for every table to sync. The connector refuses a
   table without it. For a new Delta table, set the property when creating it
   (`delta.enableChangeDataFeed = true`); on Databricks,
   `ALTER TABLE t SET TBLPROPERTIES (delta.enableChangeDataFeed = true)`. Changes made
   before the property was set are not in the feed, so the first sync takes a snapshot.
2. **Point the connector at the tables.** For `sql`, set `DATABRICKS_HOST`,
   `DATABRICKS_HTTP_PATH` and `DATABRICKS_TOKEN` (see
   [Real Databricks](#real-databricks-sql-warehouse)). For `delta`, lay out the tables
   under one directory, `{root}/{catalog}/{schema}/{table}`, and point
   `DATABRICKS_DELTA_ROOT` at it. Names are always three-part (`catalog.schema.table`),
   the same in both backends.
3. **List the tables and their primary keys** in `DATABRICKS_TABLES`, e.g.
   `main.retail.orders:order_id,main.retail.order_items:order_id+product_id`. Key and
   foreign-key columns should be integer or string columns: values are made JSON-safe
   before keying, so a decimal key with a scale keys as `"10.00"`.

For a quick start, `make delta-seed` creates sample retail tables under `dev/delta`
(customers, products, orders, order items) and `make delta-mutate` inserts, updates and
deletes a row in them.

## Configuration

<!-- BEGIN GENERATED: config:databricks -->
| Variable | Default | Values | Description |
|---|---|---|---|
| `DATABRICKS_BACKEND` | `delta` | `delta` \| `sql` | Where tables are read from. `delta`: local Delta Lake tables under `DATABRICKS_DELTA_ROOT`. `sql`: a Databricks SQL warehouse, via `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH` and `DATABRICKS_TOKEN`. |
| `DATABRICKS_WORKSPACE` | `local` | text | Label for where the tables live, used as `scope.tenant_id` and in cursor keys. Changing it re-snapshots every table. |
| `DATABRICKS_TABLES` | **required** | comma-separated | Tables to sync, comma-separated `catalog.schema.table:pk` entries; composite keys as `pk1+pk2`, e.g. `main.retail.orders:order_id,main.retail.order_items:order_id+product_id`. |
| `DATABRICKS_DELTA_ROOT` | — | path | `delta` backend: local directory holding the tables; `catalog.schema.table` resolves to `{root}/{catalog}/{schema}/{table}`. |
| `DATABRICKS_HOST` | — | text | `sql` backend: the workspace host name, e.g. `dbc-a1b2c3d4-e5f6.cloud.databricks.com` (no `https://`). |
| `DATABRICKS_HTTP_PATH` | — | text | `sql` backend: the SQL warehouse's HTTP path, e.g. `/sql/1.0/warehouses/abc123`. |
| `DATABRICKS_TOKEN` | — | secret | `sql` backend: a personal access token that can read the tables. Never logged. |
| `DATABRICKS_POLL_INTERVAL_SECONDS` | `60` | number > 0 | Seconds between polls. |
| `DATABRICKS_BATCH_SIZE` | `1000` | integer ≥ 1 | Rows per batch read from a table. |
<!-- END GENERATED: config:databricks -->

The connector refuses to start if a table name is not three parts of letters, digits and
underscores, a table lacks a primary key, a table is listed twice,
`DATABRICKS_DELTA_ROOT` is missing with the `delta` backend, or any of
`DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH` and `DATABRICKS_TOKEN` is missing with the
`sql` backend.

## Running

**Locally**, against Arango from `docker compose up -d arangodb` (or the disposable one
from `make test-db-up`), with the sample tables:

```bash
make delta-seed
SOURCE=databricks SINK=arango_graph RETENTION_DAYS=0 \
  DATABRICKS_DELTA_ROOT=./dev/delta GRAPH_MAPPING_FILE=./examples/graph/retail.yaml make run
```

**In Docker**, the `connector-databricks` Compose service runs `SINK=arango_graph` with
retention off. It mounts `./dev/delta` (override with `DATABRICKS_HOST_DELTA_ROOT`) and
`./examples/graph/retail.yaml` (override with `HOST_GRAPH_MAPPING_FILE`) read-only;
`DATABRICKS_TABLES` defaults to the sample tables:

```bash
make delta-seed
docker compose --profile databricks up -d --build
```

Then open the `retail` graph in the Arango web UI (<http://localhost:8529>, database
`connector`), run `make delta-mutate`, and watch the next poll apply it.

### Real Databricks (SQL warehouse)

The `sql` backend runs every read as SQL on a SQL warehouse:

| Contract method | SQL |
|---|---|
| `describe` | `DESCRIBE HISTORY t LIMIT 1`, `SHOW TBLPROPERTIES t (delta.enableChangeDataFeed)`, `DESCRIBE TABLE t` |
| `read_snapshot` | `SELECT * FROM t VERSION AS OF v` |
| `read_changes` | `SHOW TBLPROPERTIES t (delta.enableChangeDataFeed)`, then `SELECT * FROM table_changes('t', start, end) ORDER BY _commit_version` |

Rows are fetched `DATABRICKS_BATCH_SIZE` at a time. The session time zone is set to UTC,
and rows come back as plain Python values (the connector's pandas conversion is off).

1. **Install the extra.** The connector library is optional:
   `arango-connector-core[databricks]`. `uv sync` installs it for development; the
   Docker image does not include it yet (see [Not supported yet](#not-supported-yet)).
2. **Get the connection details.** In the workspace (a free trial works), open a SQL
   warehouse's connection details: they show the server hostname
   (`DATABRICKS_HOST`, without `https://`) and the HTTP path
   (`DATABRICKS_HTTP_PATH`). Create a personal access token for `DATABRICKS_TOKEN`. The
   token's user needs to read the tables (`USE CATALOG`, `USE SCHEMA`, `SELECT`) and
   use the warehouse.
3. **Turn on the change data feed** for each table (see [Setup](#setup)).
4. **Run it**, e.g. against the local Arango:

   ```bash
   SOURCE=databricks DATABRICKS_BACKEND=sql DATABRICKS_WORKSPACE=my-workspace \
     DATABRICKS_HOST=... DATABRICKS_HTTP_PATH=... DATABRICKS_TOKEN=... \
     DATABRICKS_TABLES=main.retail.orders:order_id make run
   ```

   Set `DATABRICKS_WORKSPACE` to a label for the workspace, so its cursors stay apart
   from the local ones.

Server errors are mapped by the error class at the start of the message:
`TABLE_OR_VIEW_NOT_FOUND` and `DELTA_TABLE_NOT_FOUND` become `DeltaTableNotFound`; on a
change read, `DELTA_MISSING_CHANGE_DATA`, `DELTA_CDC_START_VERSION_AFTER_LATEST`,
`DELTA_VERSION_NOT_FOUND`, `DELTA_TRUNCATED_TRANSACTION_LOG`,
`DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION` and
`DELTA_CHANGE_DATA_FILE_NOT_FOUND` (change-feed files removed by `VACUUM`) become
`ChangeFeedUnavailable` (a snapshot follows). A change read on a table whose
`delta.enableChangeDataFeed` is not `true` also raises `ChangeFeedUnavailable`, because
`table_changes` returns rows for it instead of an error. Anything else fails the table's
sync.

**Contract suite against a workspace.** `tests/test_databricks_client_contract.py` runs
the same tests on both backends. The `sql` run is skipped unless `DATABRICKS_HOST`,
`DATABRICKS_HTTP_PATH` and `DATABRICKS_TOKEN` are set. It creates a throwaway schema
`auc_contract_<random>` in `DATABRICKS_TEST_CATALOG` (default `main`), builds the same
table history as the local run, and drops the schema at the end. The token's user needs
`CREATE SCHEMA` on that catalog. The tables are created with auto compaction,
optimized writes and deletion vectors off; if the workspace still adds table versions (for example predictive
optimization), the run is skipped and the skip reason shows the table history.

```bash
DATABRICKS_HOST=... DATABRICKS_HTTP_PATH=... DATABRICKS_TOKEN=... \
  DATABRICKS_TEST_CATALOG=main \
  uv run pytest tests/test_databricks_client_contract.py -k sql -rs
```

## How sync works

- **First sync of a table:** a snapshot at the table's latest version, every row
  emitted with `raw._change_type = "snapshot"`. The cursor is then set to that version.
- **Later syncs:** if the table has new versions, the change feed from the cursor + 1 to
  the latest version is read in commit order. `insert` and `update_postimage` rows are
  emitted; `update_preimage` rows are skipped; `delete` rows are counted and logged
  (see below). A table with no new version is not read at all.
- **Cursor / resume:** the cursor is saved only after the whole snapshot or range has
  been emitted, so delivery is at-least-once; deterministic keys make repeats
  harmless. A shutdown mid-table leaves that table's cursor where it was.
- **Fallback to a snapshot:** when the change feed cannot serve the range (history
  vacuumed, the feed turned off and on again) or the cursor is ahead of the table (it
  was recreated or restored), the connector logs `databricks_change_feed_unavailable`
  and takes a fresh snapshot. To force one, delete the table's document from
  `connector_state`; changing `DATABRICKS_WORKSPACE` re-snapshots every table.
- **What is not removed:** deleted rows. Their documents stay; each poll that sees
  deletes logs `databricks_deletes_skipped table=... count=...` at WARNING.
- **Failures:** tables are synced in configured order and one failing table does not
  stop the others (`databricks_table_unusable` for a table without the change feed or
  missing a key column, `databricks_table_sync_failed` otherwise). If every table fails,
  polling backs off exponentially, up to 5 minutes. Each table that had work logs
  `databricks_table_synced table=... mode=snapshot|changes rows=... skipped=...
  deletes_skipped=... version=...`. Rows with a null or unusable primary key are
  skipped and counted in `skipped`.

## Document shape

`scope`: `tenant_id` = `DATABRICKS_WORKSPACE`, `container_id` = the catalog,
`path` = `[schema, table]`.

```json
{
  "_key": "databricks_main.retail.orders_100",
  "schema_version": 4,
  "source": "databricks",
  "kind": "row",
  "source_id": "100",
  "scope": { "tenant_id": "local", "container_id": "main", "path": ["retail", "orders"] },
  "created_at": null,
  "updated_at": "2026-11-23T10:02:11.214000Z",
  "ingested_at": "2026-11-23T10:02:12.001000Z",
  "expires_at": null,
  "payload": {
    "kind": "row",
    "table": "main.retail.orders",
    "primary_key": { "order_id": 100 },
    "columns": {
      "order_id": 100,
      "customer_id": 1,
      "status": "shipped",
      "ordered_at": "2024-05-01T09:30:00+00:00"
    }
  },
  "raw": {
    "_change_type": "update_postimage",
    "_commit_version": 4,
    "_commit_timestamp": "2026-11-23T10:02:11.214000+00:00"
  }
}
```

- `source_id` (and the key's last part) is the primary key: one value as is, a
  composite key joined with `:` (`100:10`). A key that contains `:`, characters Arango
  rejects in keys, or more than 128 characters becomes `h-` and a 40-character SHA-256
  prefix instead.
- `updated_at` is the commit time of the version the row was read at. `created_at` is
  always `null`: Delta does not record when a row was first written.
- Column values are JSON-safe: decimals as exact strings (`"49.90"`), timestamps as
  ISO 8601 in UTC (timestamps without a time zone are taken as UTC), dates as ISO dates,
  binary as base64, NaN and infinities as `null`.

## Retention

Rows have no `created_at`, so `RETENTION_MODE=expiry` measures from `ingested_at`: a row
would be removed `RETENTION_DAYS` after it was last read, even if it is still in the
table. Run this source with `RETENTION_DAYS=0`, as the Compose service does. The graph
sink ignores retention altogether.

## Privacy and security

The connector copies whatever columns the tables hold (all of them for envelopes, those
the mapping names for the graph). Sync only tables whose content may live in Arango, or
leave sensitive columns out of the graph mapping. The `delta` backend needs only read
access to the directory; Compose mounts it read-only. The `sql` backend needs a token
whose user can read the tables; it only runs `DESCRIBE`, `SHOW` and `SELECT`. The token
is a secret setting: it is never logged or included in configuration errors.

## Troubleshooting

| Symptom / log event | Cause | Fix |
|---|---|---|
| `databricks_table_unusable ... change data feed is not enabled` | The table lacks `delta.enableChangeDataFeed` | Set the table property (see [Setup](#setup)) |
| `databricks_table_unusable ... primary key column(s) not in table` | A key in `DATABRICKS_TABLES` is misspelled or was dropped | Fix the key columns |
| `databricks_table_sync_failed` with `DeltaTableNotFound` | `delta`: no table at `{root}/{catalog}/{schema}/{table}`; `sql`: the table does not exist or the token's user cannot see it | Check `DATABRICKS_DELTA_ROOT` or the grants, and the name |
| `databricks_change_feed_unavailable` | History needed for the range is gone, or the table was replaced | Nothing: a snapshot follows. Keep CDF history longer than the connector's downtime |
| `databricks_deletes_skipped` | Rows were deleted in the table | Expected: deletes are not applied yet |
| `skipped=N` in `databricks_table_synced` | Rows with a null, float or empty primary key | Fix the data or the key columns |

## Not supported yet

Each has a `TODO(future):` at its extension point.

- **The `sql` backend in the Docker image.** The image installs `arango-connector`
  without the `databricks` extra, so `DATABRICKS_BACKEND=sql` fails there with an
  install hint. Authentication is a personal access token only (no OAuth).
- **Deletes.** Applying them needs a delete operation on `Envelope` and `Sink`.
- **Tables without the change feed** (watermark polling), views, and Delta roots in
  object storage.
- **Large change ranges** in the `delta` backend are read into memory and sorted in one go; streaming them
  per version would bound memory.
- **A Platform Link** for this source.
