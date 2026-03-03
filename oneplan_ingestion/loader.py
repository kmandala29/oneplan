"""
Databricks Delta loader — writes extracted records to Bronze Delta tables
using MERGE (upsert) to ensure idempotency.
"""
import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from delta.tables import DeltaTable

logger = logging.getLogger(__name__)


class DeltaLoader:
    def __init__(
        self,
        spark: SparkSession,
        catalog: str,
        schema: str,
    ):
        self.spark = spark
        self.catalog = catalog
        self.schema = schema
        self._ensure_schema()

    def _ensure_schema(self):
        self.spark.sql(f"CREATE CATALOG IF NOT EXISTS {self.catalog}")
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.schema}")

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def upsert(
        self,
        table_name: str,
        records: list[dict],
        primary_key: str,
        partition_by: list[str] | None = None,
    ) -> int:
        """
        Write records to a Delta table using MERGE on primary_key.
        Creates the table if it does not exist.
        Returns number of records written.
        """
        if not records:
            logger.info(f"No records to write for {table_name}.")
            return 0

        full_table = f"{self.catalog}.{self.schema}.{table_name}"
        df = self._to_dataframe(records)

        if not self._table_exists(full_table):
            logger.info(f"Creating table {full_table}")
            writer = df.write.format("delta").mode("overwrite")
            if partition_by:
                writer = writer.partitionBy(*partition_by)
            writer.saveAsTable(full_table)
        else:
            logger.info(f"Merging into {full_table} on {primary_key}")
            delta_table = DeltaTable.forName(self.spark, full_table)
            (
                delta_table.alias("target")
                .merge(df.alias("source"), f"target.{primary_key} = source.{primary_key}")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

        logger.info(f"Wrote {len(records)} records to {full_table}")
        return len(records)

    def append(self, table_name: str, records: list[dict]) -> int:
        """Append-only write — useful for event/log tables."""
        if not records:
            return 0
        full_table = f"{self.catalog}.{self.schema}.{table_name}"
        df = self._to_dataframe(records)
        df.write.format("delta").mode("append").saveAsTable(full_table)
        logger.info(f"Appended {len(records)} records to {full_table}")
        return len(records)

    def read(self, table_name: str) -> DataFrame:
        return self.spark.table(f"{self.catalog}.{self.schema}.{table_name}")

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _to_dataframe(self, records: list[dict]) -> DataFrame:
        df = self.spark.createDataFrame(records)
        # Sanitise column names (OData sometimes has @ prefixes)
        for col in df.columns:
            safe = col.replace("@", "_").replace(".", "_").replace(" ", "_")
            if safe != col:
                df = df.withColumnRenamed(col, safe)
        return df

    def _table_exists(self, full_table: str) -> bool:
        try:
            self.spark.table(full_table)
            return True
        except Exception:
            return False
