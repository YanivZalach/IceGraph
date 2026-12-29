from contextlib import suppress
from typing import Any

from pyspark.errors import PySparkException
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from backends.ports.catalog_port import CatalogPort, DescriptionRow, DescriptionSection, TableDescription
from backends.spark.spark_backend_base import SparkBackendBase
from backends.spark.spark_catalog_utils import convert_type
from base_classes.model import FrozenIceGraphModel
from env import Env
from icegraph_logger import logger

ICEBERG_SPARK_CATALOG_CLASS = "org.apache.iceberg.spark.SparkCatalog"
FALLBACK_DEFAULT_CATALOG = "spark_catalog"
SECTION_TITLE_PREFIX = "#"
SKIPPED_DESCRIBE_ROW_NAMES = {"", "# col_name"}
TABLE_PROPERTIES_ROW_NAME = "Table Properties"
PARTITION_SECTION_TITLES = {"Partition Information", "Partitioning"}


class DescribeFormattedResult(FrozenIceGraphModel):
    column_rows: list[DescriptionRow]
    sections: list[DescriptionSection]


class SparkCatalog(SparkBackendBase, CatalogPort):
    def list_table_names(self) -> list[str]:
        catalogs = self._list_catalog_names()
        included_catalogs = self._filter_catalogs_to_include(catalogs)
        databases = self._collect_databases_in_catalogs(included_catalogs)

        tables = self._collect_catalogs_tables_names(databases)
        default_catalog = self._get_default_catalog()

        return sorted([table.removeprefix(f"{default_catalog}.") for table in tables])

    def read_table_schema(self, table_name: str) -> dict[str, Any]:
        return convert_type(self._spark().table(table_name).schema)

    def read_table_properties(self, table_name: str) -> dict[str, str]:
        return {row.key: row.value for row in self._spark().sql(f"SHOW TBLPROPERTIES {table_name}").collect()}

    def describe_table(self, table_name: str, include_properties: bool) -> TableDescription:
        describe_result = self._collect_describe(table_name, skip_table_properties=not include_properties)
        sections = describe_result.sections
        partition_rows = self._extract_partition_rows(sections)

        return TableDescription(column_rows=describe_result.column_rows, partition_rows=partition_rows, sections=sections)

    def _collect_describe(self, table_name: str, skip_table_properties: bool) -> DescribeFormattedResult:
        column_rows: list[DescriptionRow] = []
        sections: list[DescriptionSection] = []
        current_rows = column_rows

        for row in self._spark().sql(f"DESCRIBE FORMATTED {table_name}").collect():
            name = row.col_name or ""
            if name in SKIPPED_DESCRIBE_ROW_NAMES or (skip_table_properties and name == TABLE_PROPERTIES_ROW_NAME):
                continue

            if name.startswith(SECTION_TITLE_PREFIX):
                current_rows = []
                sections.append({"title": name.removeprefix(SECTION_TITLE_PREFIX).strip(), "rows": current_rows})
            else:
                current_rows.append({"name": name, "value": row.data_type or "", "comment": row.comment or ""})

        return DescribeFormattedResult(column_rows=column_rows, sections=sections)

    @staticmethod
    def _extract_partition_rows(sections: list[DescriptionSection]) -> list[DescriptionRow]:
        partition_rows: list[DescriptionRow] = []
        for section in sections:
            if section["title"] in PARTITION_SECTION_TITLES:
                partition_rows = section["rows"]
                sections.remove(section)
                break

        return partition_rows

    def _get_default_catalog(self) -> str:
        with suppress(Exception):
            return self._spark().catalog.currentCatalog()

        return FALLBACK_DEFAULT_CATALOG

    def _get_catalog_config_value(self, catalog: str) -> str | None:
        with suppress(Exception):
            return self._spark().conf.get(f"spark.sql.catalog.{catalog}")

        return None

    @staticmethod
    def _is_iceberg_spark_catalog(full_catalog_name: str | None) -> bool:
        return full_catalog_name == ICEBERG_SPARK_CATALOG_CLASS

    def _filter_catalogs_to_include(self, catalogs: list[str]) -> list[str]:
        catalogs_to_include = []
        for catalog in catalogs:
            catalog_config_value = self._get_catalog_config_value(catalog)

            if Env.INCLUDE_NONE_ICEBERG_CATALOGS or self._is_iceberg_spark_catalog(catalog_config_value):
                catalogs_to_include.append(catalog)

        return catalogs_to_include

    def _list_catalog_names(self) -> list[str]:
        catalogs = self._spark().sql("SHOW CATALOGS").collect()

        return [row.catalog for row in catalogs]

    def _collect_databases_in_catalogs(self, catalogs: list[str]) -> list[str]:
        databases_df = None
        for catalog in catalogs:
            df = (
                self._spark()
                .sql(f"show databases in {catalog}")
                .withColumn("database", F.concat(F.lit(f"{catalog}."), F.col("namespace")))
                .select("database")
            )

            if databases_df is None:
                databases_df = df
            else:
                databases_df = databases_df.unionByName(df)

        if databases_df is None:
            return []

        return [row.database for row in databases_df.collect()]

    def _get_database_views_df(self, database: str) -> DataFrame | None:
        try:
            return (
                self._spark()
                .sql(f"show views in {database}")
                .filter(~F.col("isTemporary"))
                .withColumn("table", F.concat(F.lit(f"{database}."), F.col("viewName")))
                .select("table")
            )

        except PySparkException as error:
            logger.warning(f"Could not list views in {database}: {error}")

            return None

    def _collect_catalogs_tables_names(self, databases: list[str]) -> list[str]:
        tables_df = None
        for database in databases:
            df = (
                self._spark()
                .sql(f"show tables in {database}")
                .filter(~F.col("isTemporary"))
                .withColumn("table", F.concat(F.lit(f"{database}."), F.col("tableName")))
                .select("table")
            )

            views_df = self._get_database_views_df(database)
            if views_df is not None:
                df = df.subtract(views_df)

            if tables_df is None:
                tables_df = df
            else:
                tables_df = tables_df.unionByName(df)

        if tables_df is None:
            return []

        return [row.table for row in tables_df.collect()]
