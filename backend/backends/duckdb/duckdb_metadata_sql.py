from backends.duckdb.duckdb_utils import sql_string, sql_string_list

METADATA_LOG_TYPE = 'STRUCT("timestamp-ms" BIGINT, "metadata-file" VARCHAR)[]'
SNAPSHOTS_LINEAGE_TYPE = 'STRUCT("snapshot-id" BIGINT, "parent-snapshot-id" BIGINT, "timestamp-ms" BIGINT)[]'
SNAPSHOT_LOG_TYPE = 'STRUCT("timestamp-ms" BIGINT, "snapshot-id" BIGINT)[]'
REFS_TYPE = 'MAP(VARCHAR, STRUCT("snapshot-id" BIGINT, "type" VARCHAR))'
STATISTICS_TYPE = (
    'STRUCT("snapshot-id" BIGINT, "statistics-path" VARCHAR, "file-size-in-bytes" BIGINT, '
    '"file-footer-size-in-bytes" BIGINT, "key-metadata" VARCHAR)[]'
)
PARTITION_STATISTICS_TYPE = 'STRUCT("snapshot-id" BIGINT, "statistics-path" VARCHAR, "file-size-in-bytes" BIGINT)[]'

INTEGER_COLUMNS = [
    "current-snapshot-id",
    "default-sort-order-id",
    "format-version",
    "last-column-id",
    "last-partition-id",
    "last-sequence-number",
    "last-updated-ms",
]
TEXT_COLUMNS = ["location", "table-uuid", "properties", "refs"]
METADATA_LOG_FIELDS = ["snapshots", "metadata-log", "snapshot-log"]


def quoted(column: str) -> str:
    return '"' + column + '"'


def document_cte(paths: list[str]) -> str:
    return f"""
        raw AS (SELECT filename, TRY_CAST(content AS JSON) AS parsed FROM read_text({sql_string_list(paths)})),
        files AS (SELECT filename, CASE WHEN json_type(parsed) = 'OBJECT' THEN parsed END AS document FROM raw)
    """


def current_fields_sql(metadata_file: str) -> str:
    return f"""
        WITH {document_cte([metadata_file])}
        SELECT
            document IS NOT NULL AS is_parsed,
            TRY_CAST(document ->> 'last-updated-ms' AS BIGINT) AS last_updated_ms,
            TRY_CAST(document -> 'metadata-log' AS {METADATA_LOG_TYPE}) AS metadata_log,
            TRY_CAST(document -> 'snapshots' AS {SNAPSHOTS_LINEAGE_TYPE}) AS snapshots,
            TRY_CAST(document -> 'snapshot-log' AS {SNAPSHOT_LOG_TYPE}) AS snapshot_log,
            TRY_CAST(document -> 'refs' AS {REFS_TYPE}) AS refs
        FROM files
    """


def _has_key(key: str) -> str:
    return f"list_contains(json_keys(document), {sql_string(key)})"


def _integer_column(column: str) -> str:
    if column == "current-schema-id":
        return f"""CASE
            WHEN NOT {_has_key("current-schema-id")} AND {_has_key("schema")} AND NOT {_has_key("schemas")}
                THEN TRY_CAST(coalesce(document -> 'schema' ->> 'schema-id', '0') AS BIGINT)
            ELSE TRY_CAST(document ->> 'current-schema-id' AS BIGINT)
        END"""

    if column == "default-spec-id":
        return f"""CASE
            WHEN NOT {_has_key("default-spec-id")} AND {_has_key("partition-spec")} AND NOT {_has_key("partition-specs")} THEN 0
            ELSE TRY_CAST(document ->> 'default-spec-id' AS BIGINT)
        END"""

    return f"TRY_CAST(document ->> {sql_string(column)} AS BIGINT)"


def metadata_files_sql(paths: list[str]) -> str:
    integer_selects = ",\n".join(
        f"{_integer_column(column)} AS {quoted(column)}" for column in ["current-schema-id", "default-spec-id"] + INTEGER_COLUMNS
    )
    text_selects = ",\n".join(f"document ->> {sql_string(column)} AS {quoted(column)}" for column in TEXT_COLUMNS)

    return f"""
        WITH {document_cte(paths)}
        SELECT
            filename AS file,
            {integer_selects},
            {text_selects},
            TRY_CAST(document -> 'statistics' AS {STATISTICS_TYPE}) AS statistics,
            TRY_CAST(document -> 'partition-statistics' AS {PARTITION_STATISTICS_TYPE}) AS "partition-statistics",
            CASE
                WHEN {_has_key("metadata-log")} THEN CASE WHEN json_type(document -> 'metadata-log') = 'ARRAY' THEN json_array_length(document -> 'metadata-log') ELSE -1 END
                ELSE 0
            END AS pointed_metadata_log_count,
            CASE
                WHEN json_type(document -> 'snapshots') = 'ARRAY' AND json_array_length(document -> 'snapshots') > 0
                    THEN to_json(list_transform(
                        from_json(document -> 'snapshots', '["JSON"]'),
                        lambda snapshot: json_object(
                            'snapshot-id', CAST(TRY_CAST(json_extract_string(snapshot, '$."snapshot-id"') AS BIGINT) AS VARCHAR),
                            'manifest-list', json_extract_string(snapshot, '$."manifest-list"')
                        )
                    ))::VARCHAR
            END AS pointed_snapshots_files
        FROM files
    """


def table_metadata_sql(metadata_path: str) -> str:
    excluded = sql_string_list(METADATA_LOG_FIELDS)

    return f"""
        WITH {document_cte([metadata_path])},
        entries AS (
            SELECT
                each.key AS key,
                CASE each.type
                    WHEN 'NULL' THEN NULL
                    WHEN 'VARCHAR' THEN json_extract_string(each.value, '$')
                    ELSE each.value::VARCHAR
                END AS value,
                each.id AS position
            FROM files, json_each(files.document) AS each
            WHERE NOT list_contains({excluded}, each.key)
        ),
        current_snapshot AS (
            SELECT snapshot::VARCHAR AS snapshot
            FROM files, unnest(coalesce(from_json(document -> 'snapshots', '["JSON"]'), [])) AS snapshots(snapshot)
            WHERE json_extract_string(snapshot, '$."snapshot-id"') = (document ->> 'current-snapshot-id')
            LIMIT 1
        )
        SELECT
            (SELECT document IS NOT NULL FROM files) AS is_parsed,
            (SELECT list(struct_pack(key := key, value := value) ORDER BY position) FROM entries) AS entries,
            (SELECT snapshot FROM current_snapshot) AS current_snapshot,
            (
                SELECT TRY_CAST(document -> 'snapshots' AS STRUCT("snapshot-id" BIGINT, "first-row-id" BIGINT, "added-rows" BIGINT)[])
                FROM files
            ) AS snapshot_row_lineage
    """
