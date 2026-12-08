import functools

from backends.backend import IcebergBackend
from env import Env

SPARK_CONNECT_SCHEME = "sc://"
QUACK_SCHEME = "quack:"


@functools.cache
def get_backend() -> IcebergBackend:
    backend_url = Env.BACKEND_URL
    if backend_url.startswith(SPARK_CONNECT_SCHEME):
        from backends.spark.spark_backend import SparkBackend

        return SparkBackend(backend_url)

    if backend_url.startswith(QUACK_SCHEME):
        from backends.duckdb.duckdb_backend import DuckDbBackend

        return DuckDbBackend(backend_url)

    raise RuntimeError(
        f"Unsupported backend URL '{backend_url}'. Set ICEGRAPH_BACKEND_URL to a Spark Connect URL (sc://) or a DuckDB Quack URL (quack:)."
    )


def backend_analysis_errors() -> tuple[type[Exception], ...]:
    try:
        return get_backend().analysis_errors

    except Exception:
        return ()


def close_backend() -> None:
    if get_backend.cache_info().currsize:
        get_backend().close()
