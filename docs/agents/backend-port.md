# Backend port

IceGraph reads Iceberg tables through one backend at a time. Each backend has its own connection
setting in `backend/env.py`, and exactly one of them must be set; IceGraph refuses to start
otherwise. Spark Connect (`SPARK_REMOTE`), DuckDB over the Quack protocol (`DUCKDB_REMOTE`, with
`DUCKDB_TOKEN` and `DUCKDB_DISABLE_SSL`) and PyIceberg (`PYICEBERG_CATALOG_NAME`) are the three backends.
For Spark and DuckDB the user configures catalogs and storage credentials on the backend server, and
IceGraph only gets the connection settings. PyIceberg runs inside the IceGraph process: the catalog and
storage settings are PyIceberg's own configuration (`PYICEBERG_CATALOG__<NAME>__<PROPERTY>` variables or
`.pyiceberg.yaml`) in IceGraph's environment.

## Layout

- `backend/backends/backend_provider.py`: `validate_backend_settings()`, run at startup, checks that exactly one
  backend is configured, and `get_backend()` returns the process-wide backend for that setting.
- `backend/backends/backend.py`: `IcebergBackend`, the full port. It combines one port per area and
  adds `name`, `analysis_errors` and `close()`.
- `backend/backends/ports/`: one abstract port per area, with its result models and row
  TypedDicts.

  | Port | Area |
  |---|---|
  | `metadata_port.py` | Iceberg table check, metadata log, metadata files, current table metadata |
  | `snapshots_port.py` | Snapshots in a range, snapshot lookups, snapshot map |
  | `manifests_port.py` | Manifest lists and manifests |
  | `data_files_port.py` | Data and delete files listed by manifests |
  | `statistics_port.py` | Table statistics and partition statistics files |
  | `partition_files_port.py` | Partition files: spec metadata, manifest pruning input, manifest entries |
  | `catalog_port.py` | Table list, schema, properties, describe rows |

- `backend/backends/errors.py`: `TableAnalysisError`, the backend-neutral user error.
- `backend/backends/port_values.py`: helpers that shape values into the port types and format UTC
  timestamps, shared by the DuckDB and PyIceberg implementations.
- `backend/backends/catalog_description.py`: builds the table description from Iceberg metadata, shared
  by the DuckDB and PyIceberg implementations.
- `backend/backends/spark/`: the Spark implementation. Its rules are in the
  [Spark backend skill](skills/spark-backend/SKILL.md).
- `backend/backends/duckdb/`: the DuckDB implementation, a client of a DuckDB 2.x server over Quack. Its
  rules are in the [DuckDB backend skill](skills/duckdb-backend/SKILL.md).
- `backend/backends/pyiceberg/`: the PyIceberg implementation, which loads tables from a PyIceberg
  catalog and reads their files in the IceGraph process. Its rules are in the
  [PyIceberg backend skill](skills/pyiceberg-backend/SKILL.md).

## Rules

- Domain code (collectors, extractors, search cutoff, snapshot map, partition files, table list, graph)
  calls port methods through `TableAction._backend` or `get_backend()`. It never imports a backend
  library.
- A port method is one batched stage: everything a request needs from one kind of source in one
  server round trip where the backend allows it. Inputs are what the stage needs (table name, paths,
  snapshot ids, cutoffs, limits), never how one backend obtains it.
- Inputs and outputs are plain Python: `str`, `int`, `bool`, `arrow.Arrow`, lists, dicts and
  Pydantic models. Row-shaped results are lists of dicts whose keys and value types are fixed by the
  port's TypedDicts, including `bytearray` bounds and metric maps as lists of `{key, value}`. Result models skip
  validation of bulk row lists (`SkipValidation`), and the records built from those rows validate the
  fields they declare.
- A value that fails validation raises `ModelDataError`, which is deliberately not a `ValueError`.
  Synchronous routes return 500 for it, not 400. A failed background job is polled as 400 like every
  other failed job, with the error in the body.
- Per-file failures are returned in the result, keyed by file path or snapshot id, so one bad file
  never fails the whole stage.
- Routes return 400 for `get_backend().analysis_errors`, which must include `TableAnalysisError` and
  the backend's own "missing table or unreadable metadata" errors.
- A port method may return `None` when a backend has no equivalent. `build_partition_files_query`
  returns `None` for a backend without a query language hint (DuckDB and PyIceberg), and the "too many
  files" error then omits the query.
- A backend that cannot provide something reports it the same way an unreadable file is reported,
  through the existing per-file errors and warnings. IceGraph does not work around a backend's missing
  capability.

## Adding a backend

1. Add `backend/backends/<name>/` with one implementation class per port and a class combining them
   with `IcebergBackend`.
2. Add its connection settings to `backend/env.py`, and include it in `validate_backend_settings()` and
   `get_backend()`.
3. Compare its API output with the Spark backend on format version 1, 2 and 3 tables. Every
   difference must be explained.
