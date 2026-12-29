from backends.duckdb.duckdb_utils import quote_identifier, sql_int, sql_string, sql_string_list
from base_classes.model import FrozenIceGraphModel

DELETE_COUNT_COLUMNS = ["position_delete_file_count", "equality_delete_file_count", "dv_count"]
DISTRIBUTION_COLUMNS = ["data_record_count", "total_data_file_size_in_bytes", "data_file_count"]
AVERAGE_FILE_SIZE_METRIC = "average_data_file_size_in_bytes"
DISTRIBUTION_METRICS = DISTRIBUTION_COLUMNS + [AVERAGE_FILE_SIZE_METRIC]
DISTRIBUTION_BOUNDS = ["min", "avg", "max"]
FILE_COLUMN = "filename"
ROW_COLUMN = "file_row_number"
RANK_COLUMN = "sample_rank"
LAST_UPDATED_COLUMN = "last_updated_at"
PARQUET_READER = "read_parquet"


class StatisticsQuery(FrozenIceGraphModel):
    reader: str
    paths: list[str]
    format_columns: set[str]
    union_columns: list[str]
    include_samples: bool
    max_sample_rows: int


def build_statistics_sql(query: StatisticsQuery) -> str:
    row_numbers = ", file_row_number = true" if query.reader == PARQUET_READER else ""

    return f"""
        WITH source AS (
            SELECT *, row_number() OVER (PARTITION BY {FILE_COLUMN} {_order_by_sql(query)}) AS {RANK_COLUMN}
            FROM {query.reader}({sql_string_list(query.paths)}, filename = true, union_by_name = true{row_numbers})
        ),
        samples AS (
            SELECT *, {_sample_struct_sql(query)} AS sample_row FROM source
        )
        SELECT
            {FILE_COLUMN},
            count(*) AS partitions_count,
            count(*) FILTER (WHERE {_has_deletes_sql(query)}) AS partitions_with_deletes,
            {_metric_selects_sql(query)}
            {_sample_select_sql(query)}
        FROM samples
        GROUP BY {FILE_COLUMN}
    """


def _column(query: StatisticsQuery, name: str) -> str:
    return quote_identifier(name) if name in query.format_columns else "NULL"


def _has_deletes_sql(query: StatisticsQuery) -> str:
    return " OR ".join(f"coalesce({_column(query, name)}, 0) > 0" for name in DELETE_COUNT_COLUMNS)


def _average_file_size_sql(query: StatisticsQuery) -> str:
    file_count = _column(query, "data_file_count")

    return f"CASE WHEN {file_count} > 0 THEN {_column(query, 'total_data_file_size_in_bytes')}::DOUBLE / {file_count} END"


def _metric_selects_sql(query: StatisticsQuery) -> str:
    metrics = [(name, _column(query, name)) for name in DISTRIBUTION_COLUMNS] + [(AVERAGE_FILE_SIZE_METRIC, _average_file_size_sql(query))]

    return ", ".join(
        f"min({expression}) AS {quote_identifier('min_' + name)}, avg({expression})::DOUBLE AS {quote_identifier('avg_' + name)}, "
        f"max({expression}) AS {quote_identifier('max_' + name)}"
        for name, expression in metrics
    )


def _order_by_sql(query: StatisticsQuery) -> str:
    order_terms = [f"{quote_identifier(LAST_UPDATED_COLUMN)} DESC NULLS LAST"] if LAST_UPDATED_COLUMN in query.format_columns else []
    if query.reader == PARQUET_READER:
        order_terms.append(ROW_COLUMN)

    return f"ORDER BY {', '.join(order_terms)}" if order_terms else ""


def _sample_struct_sql(query: StatisticsQuery) -> str:
    return "{" + ", ".join(f"{sql_string(name)}: {_column(query, name)}" for name in query.union_columns) + "}"


def _sample_select_sql(query: StatisticsQuery) -> str:
    if not query.include_samples:
        return ""

    return f", list(sample_row ORDER BY {RANK_COLUMN}) FILTER (WHERE {RANK_COLUMN} <= {sql_int(query.max_sample_rows)}) AS sampled_partitions"
