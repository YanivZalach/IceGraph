from typing import Callable, Optional

from pydantic import SkipValidation
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

from base_classes.model import FrozenIceGraphModel
from constants import STANDART_DATE_FORMAT
from icegraph_logger import logger

DATA_FILE_CONTENT_DATA = 0
MANIFEST_ENTRY_STATUS_DELETED = 2


class IsolatedRead(FrozenIceGraphModel):
    data: SkipValidation[Optional[DataFrame]]
    error: Optional[str]


def read_isolated(table_name: str, file_path: str, read_source: Callable[[], DataFrame]) -> IsolatedRead:
    try:
        data = read_source()
        data.schema

        return IsolatedRead(data=data, error=None)

    except Exception as e:
        logger.error(f"[{table_name}] Failed to read file {file_path}", exc_info=True)

        return IsolatedRead(data=None, error=str(e))


def column_to_string_utc(spark: SparkSession, column_name: str) -> Column:
    """
    Converts a timestamp column to a string in UTC format.

    Note: In case of daylight saving time, as the timezone is changed, the timestamp will be converted to UTC and then back to the local time. This can on the hour of the shift cause incorrect results.
    """
    local_tz = spark.conf.get("spark.sql.session.timeZone")

    string_column_with_local_tz = F.date_format(F.col(column_name), STANDART_DATE_FORMAT)
    timestamp_column_at_utc = F.to_utc_timestamp(string_column_with_local_tz, local_tz)

    return F.date_format(timestamp_column_at_utc, STANDART_DATE_FORMAT)


def with_row_id_inheritance(manifest_df: DataFrame, data_file_fields: set[str], has_row_id_assignments: bool) -> DataFrame:
    if not has_row_id_assignments:
        return manifest_df.withColumn("stored_first_row_id", F.lit(None).cast(LongType())).withColumn("row_id_offset", F.lit(None).cast(LongType()))

    stored_first_row_id = F.col("data_file.first_row_id") if "first_row_id" in data_file_fields else F.lit(None).cast(LongType())
    is_data_file = F.col("data_file.content") == DATA_FILE_CONTENT_DATA
    is_live_data_file = is_data_file & (F.col("status") != MANIFEST_ENTRY_STATUS_DELETED)
    inherits_row_id = is_live_data_file & stored_first_row_id.isNull()

    preceding_entries = Window.orderBy("manifest_entry_position").rowsBetween(Window.unboundedPreceding, -1)
    unassigned_record_count = F.when(inherits_row_id, F.col("data_file.record_count")).otherwise(F.lit(0))
    preceding_unassigned_rows = F.coalesce(F.sum(unassigned_record_count).over(preceding_entries), F.lit(0))

    row_id_offset = F.when(inherits_row_id, preceding_unassigned_rows)

    return (
        manifest_df.withColumn("manifest_entry_position", F.monotonically_increasing_id())
        .withColumn("stored_first_row_id", F.when(is_data_file, stored_first_row_id))
        .withColumn("row_id_offset", row_id_offset)
    )
