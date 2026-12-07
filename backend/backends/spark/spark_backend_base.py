from pyspark.sql import SparkSession

from backends.spark.session import SparkSessionProvider


class SparkBackendBase:
    def __init__(self, remote_url: str):
        self._sessions = SparkSessionProvider(remote_url)

    def _spark(self) -> SparkSession:
        return self._sessions.session()
