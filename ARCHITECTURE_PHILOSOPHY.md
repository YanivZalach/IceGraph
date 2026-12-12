# IceGraph Architecture Philosophy

Principles guiding IceGraph's design.

## 1. Zero footprint on Spark/Iceberg

IceGraph is strictly read-only against the tables it inspects: no writes, no mutations, no commits. Enforce this at the credential level too - the Spark Connect identity used in production should itself be read-only, so the guarantee holds even if application logic has a bug.

## 2. Minimal moving parts

Introduce no service or infrastructure component unless the feature is impossible without it. Each addition is operational surface the user must run, monitor, and keep available.

## 3. Simple deployment

One backend setting is the only mandatory backend runtime configuration: `SPARK_REMOTE` for Spark Connect, `DUCKDB_REMOTE` for a DuckDB Quack server (with its `DUCKDB_TOKEN` and `DUCKDB_DISABLE_SSL` options), or `PYICEBERG_CATALOG_NAME` for a PyIceberg catalog, never more than one. With Spark Connect and DuckDB, catalogs and storage credentials live on the backend server, never in IceGraph. PyIceberg has no server: it reads tables from the machine IceGraph runs on, so its catalog and storage settings are PyIceberg's own configuration (`PYICEBERG_CATALOG__<NAME>__<PROPERTY>` environment variables or `.pyiceberg.yaml`) in IceGraph's environment, and IceGraph only reads through them. Other backend runtime tunables are defined in `backend/env.py` with defaults and can be overridden via environment variables. Frontend build settings remain in the frontend toolchain. One Docker image serves both frontend and backend; no second service to provision or wire up. The desktop app packages the same backend and frontend as one local program; its backend settings, entered on its setup page, are the only state it writes, to a config file in the user's configuration folder.

## 4. The process is disposable

In-memory job state is a cache of a computation, not a record of one - process termination loses no source data, since the source of truth is Iceberg's metadata, untouched. The browser may persist completed graph responses in IndexedDB, but those entries are disposable and validated before reuse. Recovery requires zero operator action: a client request can reconstruct the result.

## 5. UTC internally, local at the edge

Spark is assumed to run in its own local timezone; the backend converts every timestamp to UTC before it leaves. The frontend converts to the user's local timezone at render time - timezone handling stays a single, isolated concern on the client.
