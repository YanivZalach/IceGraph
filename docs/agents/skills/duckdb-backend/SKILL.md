---
name: duckdb-backend
description: How to write DuckDB code in the IceGraph backend. Covers the Quack client-server protocol constraints, inlining SQL literals, pooled connections, batch reads with per-file probing, timestamp handling, normalizing DuckDB values to the port shapes, one query per stage, and verifying parity against the Spark backend. Use before writing, changing, or reviewing any DuckDB code in backend/.
---

# DuckDB in the IceGraph backend

IceGraph reaches a DuckDB 2.x server through DuckDB's Quack client-server protocol
(`DUCKDB_REMOTE=quack:host:port`, with `DUCKDB_TOKEN` and `DUCKDB_DISABLE_SSL`). The server owns the Iceberg
extension, the attached REST catalog(s) and the storage secrets. IceGraph only loads the `quack`
extension (pre-installed in the Docker image) and sends SQL, so every query runs on the server.

DuckDB is one implementation of the backend port described in
[`docs/agents/backend-port.md`](../../backend-port.md). All DuckDB code lives in
`backend/backends/duckdb/`; domain code calls port methods and never imports duckdb.

## 1. Quack constraints

- Bound parameters do not work while CONNECTed. Inline every literal with the helpers in
  `backends/duckdb/duckdb_utils.py` (`sql_string`, `sql_optional_string`, `sql_int`, `sql_optional_int`,
  `sql_string_list`, `quote_identifier`). Never build SQL from unescaped user input.
- Table function arguments cannot be subqueries. `read_avro((SELECT list(path) ...))` fails, so pass a
  literal list built in Python, such as `read_avro(<sql_string_list(paths)>, filename=true, union_by_name=true)`.
- `read_avro`, `read_text`, `read_json`, `read_parquet`, `read_blob` and `glob` work on `s3://` paths. A
  missing file fails the whole query.
- `epoch_ms()` on a `TIMESTAMP_MS` column fails over Quack. Format timestamps with
  `utc_timestamp_string` and integer millis with `epoch_millis_utc_string`, which both produce Spark's
  `yyyy-MM-dd HH:mm:ss.SSSSSS`.
- The server has no ORC reader. Report ORC files as unreadable through the existing per-file errors, and
  never hand-parse them.

## 2. Connections

Call `self._query(sql)` or `self._query_one(sql)` from `DuckDbBackendBase`. Each call borrows a
per-thread pooled, already CONNECTed connection from `QuackConnectionPool`, so they are thread-safe. Do
not open connections elsewhere. `_query` drops the `LINE 1: ...` query excerpt DuckDB appends to error
messages, so errors shown to users don't carry SQL. Load a table through `_query_table_response`, which
turns a catalog failure into a `TableAnalysisError`.

## 3. One query per stage

Like Spark's one action per stage, a port method sends one server query for its stage where possible:
read all files of the stage in one `read_avro([...])` or `read_text([...])` and do filtering, joins,
grouping and ordering in SQL. Bring back only what Python uses. The number of queries must not depend on
the number of files. Keep the same ordering, limits and tie-breakers as the Spark plan.

## 4. Per-file failures

A missing or corrupt file fails the whole batch query. On failure, call `self._probe_files(table_name,
paths, probe_sql)` with a cheap probe (`avro_probe_sql`, `parquet_probe_sql` or `text_probe_sql` from
`duckdb_utils.py`), or `self._query_each_file` when each file's rows are needed, record the
per-file errors where the Spark implementation records them, and rerun the batch over
`readable_paths`. Probing runs only on the failure path, so the happy path stays one query. If the rerun
still fails, behave as Spark does when its batch collect fails.

## 5. Normalize values to the port shapes

DuckDB Python values differ from what the ports expect. Normalize explicitly per known field:

- STRUCT and MAP both arrive as `dict` (MAP as `{key: value}`).
- BLOB arrives as `bytes`; ports expect `bytearray` (`to_spark_binary`).
- Avro map fields (`column_sizes`, `value_counts`, `null_value_counts`, `nan_value_counts`,
  `lower_bounds`, `upper_bounds`) become lists of `{"key", "value"}` dicts in Avro order
  (`map_to_key_value_list`).
- An unpartitioned table's partition struct is `{}`, not `None`.
- BIGINT arrives as an exact `int`, DECIMAL as `Decimal`, DATE as `date`.

## 6. Table names and catalogs

The server session's default database is its in-memory one, so tables are `<catalog>.<namespace>.<table>`
(for example `iceberg.default.events`) and the table list returns names fully qualified. Only Iceberg
tables from attached Iceberg catalogs exist.

The table description (`read_table_schema`, `read_table_properties`, `describe_table`) is the backend's
own description, not Iceberg data, so it is not normalized to Spark's: it returns the Iceberg schema,
the table's own properties and partition rows as `transform(column)` straight from the metadata. The
normalization in section 5 applies only to Iceberg data that both backends must return alike.

## 7. Verify parity against Spark

The user's rule: support DuckDB wherever it can, and never add an ability it lacks. Compare each changed
port method on both backends with the same inputs, on format version 1, 2 and 3 tables, including error
paths such as a missing file:

- `SparkBackend("sc://localhost:15002")` and `DuckDbBackend("quack:localhost:9494", "<token>", True)`
- Compare results with `==`. Every difference must be explained (for example ORC statistics files, or
  engine exception messages).
- Do not start the Flask server for this, and never modify tables.

The local stack with both servers is the docker compose in `../../spark_connect`.
