import functools

from backends.backend import IcebergBackend
from env import Env

QUACK_URL_PREFIX = "quack:"
NO_BACKEND_ERROR = (
    "No backend is configured. Set SPARK_REMOTE for Spark Connect, DUCKDB_REMOTE for a DuckDB Quack server "
    "or PYICEBERG_CATALOG_NAME for a PyIceberg catalog."
)
TWO_BACKENDS_ERROR = "{settings} are set. Set only one of SPARK_REMOTE, DUCKDB_REMOTE and PYICEBERG_CATALOG_NAME."
INVALID_DUCKDB_REMOTE_ERROR = "DUCKDB_REMOTE must be a Quack URL such as quack:host:9494, got '{remote}'."


def validate_backend_settings() -> None:
    settings = {"SPARK_REMOTE": Env.SPARK_REMOTE, "DUCKDB_REMOTE": Env.DUCKDB_REMOTE, "PYICEBERG_CATALOG_NAME": Env.PYICEBERG_CATALOG_NAME}
    configured = [name for name, value in settings.items() if value]
    if not configured:
        raise RuntimeError(NO_BACKEND_ERROR)

    if len(configured) > 1:
        raise RuntimeError(TWO_BACKENDS_ERROR.format(settings=" and ".join(configured)))

    if Env.DUCKDB_REMOTE and not Env.DUCKDB_REMOTE.startswith(QUACK_URL_PREFIX):
        raise RuntimeError(INVALID_DUCKDB_REMOTE_ERROR.format(remote=Env.DUCKDB_REMOTE))


@functools.cache
def get_backend() -> IcebergBackend:
    validate_backend_settings()
    if Env.SPARK_REMOTE:
        from backends.spark.spark_backend import SparkBackend

        return SparkBackend(Env.SPARK_REMOTE)

    if Env.PYICEBERG_CATALOG_NAME:
        from backends.pyiceberg.pyiceberg_backend import PyIcebergBackend

        return PyIcebergBackend(Env.PYICEBERG_CATALOG_NAME)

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
