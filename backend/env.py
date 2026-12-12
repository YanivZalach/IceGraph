import os

from dotenv import load_dotenv

from desktop.config_file import read_saved_variables

if os.getenv("ICEGRAPH_DESKTOP", "false").lower() == "true":
    saved_variables = {} if os.getenv("DESKTOP_SAFE_MODE", "false").lower() == "true" else read_saved_variables().variables
    for saved_name, saved_value in saved_variables.items():
        os.environ.setdefault(saved_name, saved_value)
else:
    load_dotenv()


class Env:
    """Application settings loaded from environment variables."""

    # Spark Connect URL of the Spark backend, such as sc://host:15002. Set only one of SPARK_REMOTE, DUCKDB_REMOTE and PYICEBERG_CATALOG_NAME.
    SPARK_REMOTE: str = os.getenv("SPARK_REMOTE", "").strip()

    # Quack URL of the DuckDB server for the DuckDB backend, such as quack:host:9494. Set only one of SPARK_REMOTE, DUCKDB_REMOTE and PYICEBERG_CATALOG_NAME.
    DUCKDB_REMOTE: str = os.getenv("DUCKDB_REMOTE", "").strip()

    # Token the DuckDB server expects from Quack clients. Empty sends no token.
    DUCKDB_TOKEN: str = os.getenv("DUCKDB_TOKEN", "")

    # Whether the Quack connection to the DuckDB server uses plain HTTP instead of TLS.
    DUCKDB_DISABLE_SSL: bool = os.getenv("DUCKDB_DISABLE_SSL", "false").lower() == "true"

    # Name of the PyIceberg catalog the PyIceberg backend reads, configured through PyIceberg's own PYICEBERG_CATALOG__<NAME>__<PROPERTY> variables or .pyiceberg.yaml. Set only one of SPARK_REMOTE, DUCKDB_REMOTE and PYICEBERG_CATALOG_NAME.
    PYICEBERG_CATALOG_NAME: str = os.getenv("PYICEBERG_CATALOG_NAME", "").strip()

    # Maximum number of graphs to compute in parallel.
    MAX_NUMBER_OF_GRAPHS_TO_COMPUTE: int = int(os.getenv("MAX_NUMBER_OF_GRAPHS_TO_COMPUTE", "15"))

    # Maximum number of snapshots loaded per page on the snapshot selection page.
    MAX_SNAPSHOTS_TO_SHOW: int = int(os.getenv("MAX_SNAPSHOTS_TO_SHOW", "20"))

    # Maximum number of snapshots processed per graph.
    MAX_SNAPSHOTS_TO_COMPUTE: int = int(os.getenv("MAX_SNAPSHOTS_TO_COMPUTE", "50"))

    # Delay before a completed graph or AI assistant answer is removed from memory.
    COMPUTE_CLEANUP_TIME_SECONDS: int = int(os.getenv("COMPUTE_CLEANUP_TIME_SECONDS", "15"))

    # Maximum number of data files collected per graph.
    MAX_DATA_FILES_TO_COLLECT: int = int(os.getenv("MAX_DATA_FILES_TO_COLLECT", "5000"))

    # Maximum number of manifests collected per graph.
    MAX_MANIFESTS_TO_COLLECT: int = int(os.getenv("MAX_MANIFESTS_TO_COLLECT", "300"))

    # Maximum number of data and delete files collected for one partition at one snapshot.
    MAX_PARTITION_FILES_TO_COLLECT: int = int(os.getenv("MAX_PARTITION_FILES_TO_COLLECT", "5000"))

    # Maximum number of metadata files collected per graph.
    MAX_METADATA_FILES_TO_COLLECT: int = int(os.getenv("MAX_METADATA_FILES_TO_COLLECT", "100"))

    # Maximum number of partitions sampled from each partition statistics file.
    MAX_PARTITION_STATISTICS_ROWS: int = int(os.getenv("MAX_PARTITION_STATISTICS_ROWS", "10"))

    # Maximum number of partition statistics files read per graph, newest first.
    MAX_PARTITION_STATISTICS_FILES_TO_READ: int = int(os.getenv("MAX_PARTITION_STATISTICS_FILES_TO_READ", "50"))

    # Cache lifetime for the table selection endpoint.
    TABLE_LIST_CACHE_TTL_SECONDS: int = int(os.getenv("TABLE_LIST_CACHE_TTL_SECONDS", "60"))

    # Age after which the browser automatically refreshes its saved table list.
    TABLE_LIST_BROWSER_REFRESH_SECONDS: int = int(os.getenv("TABLE_LIST_BROWSER_REFRESH_SECONDS", "82800"))

    # Base URL used to link Spark snapshots to their History Server applications.
    SPARK_HISTORY_SERVER_URL: str = os.getenv("SPARK_HISTORY_SERVER_URL", "")

    # Whether non-Iceberg catalogs are included in table selection.
    INCLUDE_NONE_ICEBERG_CATALOGS: bool = os.getenv("INCLUDE_NONE_ICEBERG_CATALOGS", "true").lower() == "true"

    # Maximum time allowed for graceful application shutdown.
    MAX_GRACEFUL_SHUTDOWN_TIME_SECONDS: int = int(os.getenv("MAX_GRACEFUL_SHUTDOWN_TIME_SECONDS", "10"))

    # Port the application listens on.
    APPLICATION_PORT: int = int(os.getenv("APPLICATION_PORT", "5050"))

    # Host address the application listens on. The desktop app listens on 127.0.0.1 only.
    APPLICATION_HOST: str = os.getenv("APPLICATION_HOST", "0.0.0.0")

    # Whether IceGraph runs as the desktop app started by its launcher. Enables the setup page and reads the desktop config file instead of .env.
    ICEGRAPH_DESKTOP: bool = os.getenv("ICEGRAPH_DESKTOP", "false").lower() == "true"

    # Whether the desktop launcher started the server without the saved settings, because the server stopped while starting with them.
    DESKTOP_SAFE_MODE: bool = os.getenv("DESKTOP_SAFE_MODE", "false").lower() == "true"

    # Seconds the desktop app keeps running after its last open page closes, so a page reload doesn't stop it.
    DESKTOP_IDLE_SHUTDOWN_SECONDS: int = int(os.getenv("DESKTOP_IDLE_SHUTDOWN_SECONDS", "30"))

    # Seconds the desktop app waits for its first page to open before it stops.
    DESKTOP_STARTUP_GRACE_SECONDS: int = int(os.getenv("DESKTOP_STARTUP_GRACE_SECONDS", "120"))

    # Seconds without a heartbeat after which an open page counts as closed, for pages that close without saying so.
    DESKTOP_PAGE_TIMEOUT_SECONDS: int = int(os.getenv("DESKTOP_PAGE_TIMEOUT_SECONDS", "600"))

    # Whether to serve the application with Waitress.
    PRODUCTION_MODE: bool = os.getenv("PRODUCTION_MODE", "false").lower() == "true"

    # Whether the Prometheus metrics endpoint is served.
    METRICS_ENABLED: bool = os.getenv("METRICS_ENABLED", "true").lower() == "true"

    # Number of request threads used by Waitress.
    WSGI_THREADS: int = int(os.getenv("WSGI_THREADS", "20"))

    # Base URL of the OpenAI-compatible API used by the AI assistant. The assistant is disabled when empty.
    AI_API_BASE_URL: str = os.getenv("AI_API_BASE_URL", "")

    # API key sent to the AI API. May stay empty for servers that need no key.
    AI_API_KEY: str = os.getenv("AI_API_KEY", "")

    # Model the AI assistant requests. The assistant is disabled when empty.
    AI_MODEL: str = os.getenv("AI_MODEL", "")

    # Whether the TLS certificate of the AI API is verified.
    AI_VERIFY_SSL: bool = os.getenv("AI_VERIFY_SSL", "false").lower() == "true"

    # Maximum time allowed for one AI assistant answer.
    AI_REQUEST_TIMEOUT_SECONDS: int = int(os.getenv("AI_REQUEST_TIMEOUT_SECONDS", "120"))

    # Maximum number of AI assistant answers generated in parallel.
    AI_MAX_CONCURRENT_REQUESTS: int = int(os.getenv("AI_MAX_CONCURRENT_REQUESTS", "20"))

    # Maximum number of characters of table context and conversation sent to the AI model per question.
    AI_MAX_CONTEXT_CHARACTERS: int = int(os.getenv("AI_MAX_CONTEXT_CHARACTERS", "200000"))
