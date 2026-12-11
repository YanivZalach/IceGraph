---
name: pyiceberg-backend
description: How to write PyIceberg code in the IceGraph backend. Covers loading the catalog and tables, choosing a FileIO for a path, reading metadata JSON, Avro manifests and statistics files in the IceGraph process, per-file failures, converting Avro values to the port shapes, and verifying parity against the DuckDB and Spark backends. Use before writing, changing, or reviewing any PyIceberg code in backend/.
---

# PyIceberg in the IceGraph backend

The PyIceberg backend has no engine server. IceGraph loads one PyIceberg catalog
(`PYICEBERG_CATALOG_NAME`) and reads every Iceberg file itself, through the catalog's FileIO, in the
IceGraph process. The catalog and storage settings are PyIceberg's own configuration:
`PYICEBERG_CATALOG__<NAME>__<PROPERTY>` environment variables or `.pyiceberg.yaml`. A variable named
`PYICEBERG_<KEY>` is always read by PyIceberg as its own configuration, so never add an IceGraph setting
whose name could collide with PyIceberg's keys (`PYICEBERG_CATALOG` would replace the `catalog` section).

PyIceberg is one implementation of the backend port described in
[`docs/agents/backend-port.md`](../../backend-port.md). All PyIceberg code lives in
`backend/backends/pyiceberg/`; domain code calls port methods and never imports pyiceberg.

## 1. Catalog, tables and FileIO

- `PyIcebergBackendBase._catalog()` loads the catalog once. `_current_metadata_file(table_name)` loads
  the table through the catalog on every call, so the current metadata file is never stale, and
  remembers the table's FileIO by table location.
- Read a file with `self._io(path)`. It returns the FileIO of the loaded table whose location holds the
  path (so credentials a REST catalog vends for a table are used), or a FileIO built from the catalog
  properties.
- Port methods that receive only a path, such as `read_manifest_list`, rely on that fallback.

## 2. Reading files

- Metadata JSON: `_read_json_document(path)`. Metadata files are immutable, so parsed documents are
  cached by path. Never mutate a cached document; copy it first (see `pyiceberg_catalog.py`).
- Avro (manifest lists, manifests, Avro statistics): `read_avro_records` in `pyiceberg_values.py` reads
  with the file's own schema, so every field the writer stored is returned, whatever the format version.
- Parquet and ORC statistics files: read the bytes through the FileIO and parse them with pyarrow.
- Build results from the raw document, not from PyIceberg's parsed `TableMetadata`, which normalizes
  fields. The ports describe the files as written.

## 3. Per-file failures

Read the files of one stage with `self._read_each_file(table_name, paths, read_file)`. It reads them in
parallel and returns the values by path and the errors by path, so one unreadable file never fails the
stage. Record the errors where the Spark and DuckDB implementations record them.

## 4. Normalize values to the port shapes

PyIceberg's Avro reader returns logical types as raw numbers. `convert_value` turns them into the values
Spark and DuckDB return: `date` for dates, naive UTC `datetime` for timestamps, `bytearray` for binary
and fixed, `str` for UUIDs, `dict` for structs and maps. Metric maps become lists of `{key, value}`
(`map_to_key_value_list`). JSON values that the other backends return as JSON text use `json_field_text`,
which writes compact JSON and keeps strings unquoted.

## 5. Table names

Table names are PyIceberg identifiers, `<namespace>.<table>` (nested namespaces are dotted), without the
catalog name. The table list walks every namespace of the catalog. The table description is built from
the current metadata file, the same way as the DuckDB backend.

## 6. Verify parity

Compare each changed port method, or the HTTP API responses, against the DuckDB and Spark backends with
the same tables, on format version 1, 2 and 3 tables, including error paths such as a missing file.
Every difference must be explained (the table description against Spark, engine exception messages,
non-Iceberg tables that only Spark lists). The local stack is the docker compose in `../../spark_connect`:
its REST catalog is at `http://localhost:8181` and its S3 endpoint at `http://localhost:8333`.
