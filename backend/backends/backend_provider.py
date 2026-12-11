import functools

from backends.backend import IcebergBackend
from env import Env

NO_BACKEND_ERROR = "No backend is configured. Set SPARK_REMOTE to a Spark Connect URL."


def validate_backend_settings() -> None:
    if not Env.SPARK_REMOTE:
        raise RuntimeError(NO_BACKEND_ERROR)


@functools.cache
def get_backend() -> IcebergBackend:
    validate_backend_settings()
    from backends.spark.spark_backend import SparkBackend

    return SparkBackend(Env.SPARK_REMOTE)


def backend_analysis_errors() -> tuple[type[Exception], ...]:
    try:
        return get_backend().analysis_errors

    except Exception:
        return ()


def close_backend() -> None:
    if get_backend.cache_info().currsize:
        get_backend().close()
