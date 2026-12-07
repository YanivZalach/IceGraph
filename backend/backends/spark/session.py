import warnings

from pyspark.sql import SparkSession

from icegraph_logger import logger

warnings.filterwarnings(
    "ignore",
    message="WARN WindowExpression: No Partition Defined for Window operation.*",
    category=UserWarning,
    module="pyspark.sql.connect.expressions",
)


class SparkSessionProvider:
    def __init__(self, remote_url: str):
        self._remote_url = remote_url

    def session(self) -> SparkSession:
        return SparkSession.builder.remote(self._remote_url).getOrCreate()

    def close(self) -> None:
        spark = self.session()

        spark.interruptAll()
        spark.stop()

        logger.info("Spark disconnected")
