<p align="center">
  <img src="images/icegraph.png" alt="IceGraph" width="200">
</p>

# <p align="center">IceGraph</p>

**IceGraph** is an interactive Apache Iceberg debugging and visualization platform that provides a hierarchical, graph-based view of Iceberg metadata. It maps the DNA of your production tables - helping engineers debug complex table states, trace metadata evolution, and understand Iceberg internals visually.

Product page: [https://yanivzalach.github.io/IceGraph-Site/](https://yanivzalach.github.io/IceGraph-Site/)

Look at Live Demo! [https://yanivzalach.github.io/IceGraph/](https://yanivzalach.github.io/IceGraph/)

> **Opinionated Design**: IceGraph targets exactly three backends: a **Spark Connect** server, a **DuckDB** server (Quack protocol), or a **PyIceberg** catalog read from the machine IceGraph runs on. Spark Connect and DuckDB own the catalogs and storage credentials, so IceGraph needs only one connection URL. PyIceberg needs the catalog settings in IceGraph's environment.

> **Iceberg Format Versions**: IceGraph supports Iceberg format versions 1, 2, and 3.



## 🛠 Features

* **Production-Safe & Read-Only** — Built for production Iceberg tables without modifying data or metadata.
* **Graph-Based Visualization** — Explore metadata, snapshots, manifests, data files, and delete files through an interactive graph UI. For all your table branches.
* **Snapshot & Metadata Lineage** — Trace table evolution, commits, schema changes, and snapshot history over time.
* **Partition & File Browser** — Navigate partitions and files through a familiar hierarchical view.
* **Debugging & Learning Tool** — Designed for both production debugging and understanding Iceberg internals.
* **Python Client & CLI** — Script access to tables, snapshots, and the metadata graph via `icegraph-client`. See the [Python Client & CLI section of the docs](https://yanivzalach.github.io/IceGraph/docs) for details.


> **Recommended**: In production, use a user with read-only permissions for the Spark Connect server, a read-only setup on the DuckDB server, or read-only catalog and storage credentials for PyIceberg, for extra peace of mind.


## Quick Start Using Docker

The easiest way to run IceGraph is via [DockerHub](https://hub.docker.com/r/yanivzalach/icegraph)

### Spark connect 3.5.4

```bash
docker run -e SPARK_REMOTE=sc://<spark-connect-ip>:15002 -p 5050:5050 yanivzalach/icegraph:latest
```

### DuckDB (Quack)

Point IceGraph at a DuckDB 2.x server started with `quack_serve`. The server loads the `iceberg`, `httpfs` and `avro` extensions, attaches your Iceberg REST catalog(s) and holds the storage secrets. IceGraph needs no catalog or storage config.

```bash
docker run -e DUCKDB_REMOTE=quack:<duckdb-server-ip>:9494 -e DUCKDB_TOKEN=<token> -e DUCKDB_DISABLE_SSL=true -p 5050:5050 yanivzalach/icegraph:latest
```

Leave out `DUCKDB_DISABLE_SSL` when the server uses TLS. Quack is new in DuckDB, so bind the server to localhost or put TLS in front of it, and attach the catalogs read-only. A working server setup is in [Docker_Spark_Connect_Iceberg](https://github.com/YanivZalach/Docker_Spark_Connect_Iceberg).

### PyIceberg

PyIceberg reads the catalog and the table files from the machine IceGraph runs on, so there is no engine server. Set `PYICEBERG_CATALOG_NAME` to the catalog's name and configure that catalog with PyIceberg's own `PYICEBERG_CATALOG__<NAME>__<PROPERTY>` variables. The image includes the REST, SQL, Glue and Hive catalogs. For example, a REST catalog over S3:

```bash
docker run -e PYICEBERG_CATALOG_NAME=prod \
  -e PYICEBERG_CATALOG__PROD__TYPE=rest \
  -e PYICEBERG_CATALOG__PROD__URI=https://<rest-catalog-host> \
  -e PYICEBERG_CATALOG__PROD__S3__ACCESS_KEY_ID=<key> \
  -e PYICEBERG_CATALOG__PROD__S3__SECRET_ACCESS_KEY=<secret> \
  -e PYICEBERG_CATALOG__PROD__S3__REGION=<region> \
  -p 5050:5050 yanivzalach/icegraph:latest
```

Table names are `<namespace>.<table>`, without the catalog name. The property names are in the [PyIceberg configuration docs](https://py.iceberg.apache.org/configuration/). HDFS needs Java, Hadoop and `libhdfs` on the machine, which the image doesn't include, so build your own image on top of it or run IceGraph outside Docker.

### Other Spark Connect versions

Clone the repo, update the Spark Connect version in `backend/pyproject.toml`, then build from the project root:
```bash
docker build -t icegraph .
```

Then run with the same command:
```bash
docker run -e SPARK_REMOTE=sc://<spark-connect-ip>:15002 -p 5050:5050 icegraph
```

The image runs as a non-root user (UID 10001) with `/home/icegraph` as its home directory. Files you mount, such as `/home/icegraph/.pyiceberg.yaml`, must be readable by that user. If you build your own image on top of it, switch to `USER root` to install system packages, then back to `USER 10001:10001`.

### Kubernetes (Helm)

Each release publishes a Helm chart, with the same version, to `oci://ghcr.io/yanivzalach/charts/icegraph`. Copy the [values template](charts/icegraph/values-templates) of your setup, fill it in, and install:

| Setup | Values template |
| --- | --- |
| Custom, any configuration | [`custom.yaml`](charts/icegraph/values-templates/custom.yaml) |
| Spark Connect | [`spark-connect.yaml`](charts/icegraph/values-templates/spark-connect.yaml) |
| DuckDB (Quack) | [`duckdb-quack.yaml`](charts/icegraph/values-templates/duckdb-quack.yaml) |
| PyIceberg, REST catalog and S3 | [`pyiceberg-rest-s3.yaml`](charts/icegraph/values-templates/pyiceberg-rest-s3.yaml) |
| PyIceberg, Polaris and S3 | [`pyiceberg-polaris-s3.yaml`](charts/icegraph/values-templates/pyiceberg-polaris-s3.yaml) |
| PyIceberg, AWS Glue and S3 | [`pyiceberg-glue.yaml`](charts/icegraph/values-templates/pyiceberg-glue.yaml) |
| PyIceberg, Hive Metastore and S3 | [`pyiceberg-hive-s3.yaml`](charts/icegraph/values-templates/pyiceberg-hive-s3.yaml) |

```bash
helm install icegraph oci://ghcr.io/yanivzalach/charts/icegraph -f spark-connect.yaml
kubectl port-forward service/icegraph 5050:5050
```

- `env` takes the same environment variables as `docker run`. Put secrets in `secretEnv`, or keep them in your own Secret and name it in `existingSecret`.
- The [add-ons](charts/icegraph/values-templates/addons) go on top of a setup with a second `-f`: the AI assistant, and several replicas behind ingress-nginx or Traefik.
- IceGraph has no authentication and must be served at the root of a host, not under a path prefix.
- All options, such as resources, replicas and ingress, are in [`values.yaml`](charts/icegraph/values.yaml). Get a copy to edit with `helm show values oci://ghcr.io/yanivzalach/charts/icegraph > values.yaml`.

### Deploying Multiple Pods

Graph jobs are tracked in each pod's memory, so if you run more than one replica, your load balancer/ingress must route all requests from a given client to the same pod (session affinity / sticky sessions) for the duration of a job, otherwise the polling requests can land on a pod that never received it.

### Logs

IceGraph's own logs are JSON lines on stderr.

```json
{"time": "2026-11-02T10:15:30.123456+00:00", "level": "INFO", "logger": "IceGraph", "message": "[db.table] CollectSnapshots.collect took 0.55s", "user_id": "3f2a..."}
```

Count distinct `user_id` values to estimate users.

### Metrics

Prometheus metrics are served at `/metrics`. Disable with `METRICS_ENABLED=false`.

- `icegraph_operation_duration_seconds`: operation durations.
- `icegraph_graph_computations_total`: graphs computed.
- `icegraph_cache_reads_total`: server cache hits.
- `icegraph_assistant_questions_total`: questions submitted to the AI assistant.

### AI Assistant

IceGraph can show an **Ask AI** button on the snapshot selection page and the table pages that answers questions about the table. It is off by default and turns on when both `AI_API_BASE_URL` and `AI_MODEL` are set. Any OpenAI-compatible chat completions API works (OpenAI, Azure OpenAI, vLLM, Ollama, LiteLLM, and others). The API URL, key, and model stay on the server and are never sent to the browser.

The `AI_*` settings, their defaults, and their descriptions are in the [`Env` class](backend/env.py). How the assistant works is described in [`docs/ai-assistant.md`](docs/ai-assistant.md).

```bash
docker run -e SPARK_REMOTE=sc://<spark-connect-ip>:15002 \
  -e AI_API_BASE_URL=https://api.openai.com/v1 -e AI_MODEL=<model> -e AI_API_KEY=<key> \
  -p 5050:5050 yanivzalach/icegraph:latest
```

The user chooses which parts of the table metadata loaded in the browser are sent with each question. That context can include file paths, table properties, and column lower and upper bounds, which are real data values, so point IceGraph only at a model you are allowed to send them to. IceGraph has no authentication: anyone who can reach it can use the configured model, within the `AI_MAX_CONCURRENT_REQUESTS` and `AI_MAX_CONTEXT_CHARACTERS` limits.

## Desktop App

IceGraph also comes as a desktop app for Windows, macOS (Apple silicon) and Linux. Each [release](https://github.com/YanivZalach/IceGraph/releases) has the installers:

| System | File | First launch |
| --- | --- | --- |
| Windows | `IceGraph-<version>-windows-x64-setup.exe` | The installer is unsigned: on the SmartScreen warning, click **More info**, then **Run anyway**. |
| macOS | `IceGraph-<version>-macos-arm64.dmg` | Drag IceGraph to Applications. The app is unsigned: right-click it, choose **Open**, then confirm. |
| Linux | `IceGraph-<version>-linux-x86_64.AppImage` | `chmod +x IceGraph-*.AppImage`, then run it. |

Opening the app starts IceGraph and opens a browser tab, and it stops about 30 seconds after the last tab closes. On the first launch, the **Backend settings** page asks for the backend, its connection fields and any extra environment variables. They are saved to `%APPDATA%\IceGraph\icegraph.json` on Windows and `~/.config/icegraph/icegraph.json` on macOS and Linux, next to `icegraph.log`. Docker deployments don't have this page and are set up with environment variables.

To run the desktop app from source, build the frontend into `backend/static`, where the backend serves it from, then start the launcher:

```bash
cd frontend && VITE_OUT_DIR=../backend/static pnpm run build && cd ../backend
uv run python icegraph_desktop.py
```

To build the bundle that the installers package, run PyInstaller with the spec in `packaging/`. The release workflow in `.github/workflows/desktop-publish.yml` does the same and packages it per system:

```bash
cd backend
uv run --no-dev --with pyinstaller==6.16.0 --with pillow==11.3.0 pyinstaller ../packaging/icegraph.spec --noconfirm --distpath ../build/dist --workpath ../build/work
```

## Start Using Source Code (Contributor to IceGraph)

Before contributing, read [ARCHITECTURE_PHILOSOPHY.md](ARCHITECTURE_PHILOSOPHY.md) — the design pillars IceGraph is built on.

Work is tracked in GitHub Issues and organized on the [IceGraph Roadmap](https://github.com/users/YanivZalach/projects/3) board.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the
contribution and licensing process.

### Prerequisites

- pnpm 11.24.0, installed directly, or Corepack for managing the pinned pnpm version
- UV (python)
- A Spark Connect server, a DuckDB 2.x Quack server, or an Iceberg catalog PyIceberg can reach (Quick setup for all three using https://github.com/YanivZalach/Docker_Spark_Connect_Iceberg)

### 1. Setup

Sync the environments:

```bash
cd backend
uv sync
```

```bash
cd icegraph-client
uv sync
```

```bash
cd frontend
pnpm install
```

### 2. Setup your Envs

We will create an `.env` file in the root of the backend directory:

```bash
SPARK_REMOTE=sc://localhost:15002 # Our local testing spark, If you use docker, change it to your ip.
```

Or, for a local DuckDB Quack server instead of Spark:

```bash
DUCKDB_REMOTE=quack:localhost:9494
DUCKDB_TOKEN=<token>
DUCKDB_DISABLE_SSL=true
```

Or, for a PyIceberg catalog read directly from this machine:

```
PYICEBERG_CATALOG_NAME=local
PYICEBERG_CATALOG__LOCAL__TYPE=rest
PYICEBERG_CATALOG__LOCAL__URI=http://localhost:8181
PYICEBERG_CATALOG__LOCAL__S3__ENDPOINT=http://localhost:8333
PYICEBERG_CATALOG__LOCAL__S3__ACCESS_KEY_ID=admin
PYICEBERG_CATALOG__LOCAL__S3__SECRET_ACCESS_KEY=password
PYICEBERG_CATALOG__LOCAL__S3__REGION=us-east-1
PYICEBERG_CATALOG__LOCAL__S3__PATH_STYLE_ACCESS=true
```

Set exactly one of `SPARK_REMOTE`, `DUCKDB_REMOTE` and `PYICEBERG_CATALOG_NAME`. IceGraph refuses to start when none or more than one is set.

The supported environment variables, their defaults, and their descriptions are defined in the [`Env` class](backend/env.py).

### 3. Run

Open one terminal in the backend directory and run:

```bash
uv run python main.py
```

Open a second terminal in the front end directory and run:
```bash
pnpm run dev
```

Go to `http://localhost:3000` and explore your tables.

The backend listens on port `5050`, and the frontend dev server proxies `/api` and `/metrics` to it. To use another backend port, set `APPLICATION_PORT` for the backend and `VITE_DEV_BACKEND_PORT` for the frontend to the same value:

```bash
APPLICATION_PORT=5051 uv run python main.py
```

```bash
VITE_DEV_BACKEND_PORT=5051 pnpm run dev
```

### 4. Before Every Commit

CI checks Python formatting and the frontend toolchain. Format each Python project from its own directory.

Backend:

```bash
cd backend

uv run ruff format .
```

Python client:

```bash
cd icegraph-client

uv run ruff format .
```

Run the frontend checks and production build from the `frontend` directory:

```bash
cd frontend

pnpm run format
pnpm run lint
pnpm run typecheck
VITE_OUT_DIR=dist pnpm run build
```

Each command catches a different class of problem, so all four are needed. Tests may be used
temporarily during development, but test files must be removed before submission and must not be
included in the contribution.

### 5. icegraph-client

To work on the CLI/client itself:

```bash
cd icegraph-client
uv sync
uv run icegraph --base-url http://localhost:3000 tables
```

List every data and delete file of one partition at one snapshot (the latest when `-s` is omitted). In Python, the same call is `IceGraphClient.get_partition_files(table, filters, snapshot_id)`:

```bash
uv run icegraph --base-url http://localhost:3000 partition <database.table> -f <partition field>=<value> [-s <snapshot id>]
```

## License

IceGraph is open source under the [Apache License, Version 2.0](LICENSE). See
[NOTICE](NOTICE) for attribution.
