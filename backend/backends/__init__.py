import functools

from backends.backend import IcebergBackend
from env import Env

QUACK_URL_PREFIX = "quack:"
NO_BACKEND_ERROR = "No backend is configured. Set SPARK_REMOTE for Spark Connect or DUCKDB_REMOTE for a DuckDB Quack server."
TWO_BACKENDS_ERROR = "Both SPARK_REMOTE and DUCKDB_REMOTE are set. Set only one of them."
INVALID_DUCKDB_REMOTE_ERROR = "DUCKDB_REMOTE must be a Quack URL such as quack:host:9494, got '{remote}'."


def validate_backend_settings() -> None:
    if not Env.SPARK_REMOTE and not Env.DUCKDB_REMOTE:
        raise RuntimeError(NO_BACKEND_ERROR)

    if Env.SPARK_REMOTE and Env.DUCKDB_REMOTE:
        raise RuntimeError(TWO_BACKENDS_ERROR)

    if Env.DUCKDB_REMOTE and not Env.DUCKDB_REMOTE.startswith(QUACK_URL_PREFIX):
        raise RuntimeError(INVALID_DUCKDB_REMOTE_ERROR.format(remote=Env.DUCKDB_REMOTE))


@functools.cache
def get_backend() -> IcebergBackend:
    validate_backend_settings()
    if Env.SPARK_REMOTE:
        from backends.spark.spark_backend import SparkBackend

        return SparkBackend(Env.SPARK_REMOTE)

    from backends.duckdb.duckdb_backend import DuckDbBackend

    return DuckDbBackend(Env.DUCKDB_REMOTE, Env.DUCKDB_TOKEN, Env.DUCKDB_DISABLE_SSL)


def backend_analysis_errors() -> tuple[type[Exception], ...]:
    try:
        return get_backend().analysis_errors

    except Exception:
        return ()


def close_backend() -> None:
    if get_backend.cache_info().currsize:
        get_backend().close()
