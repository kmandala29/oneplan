"""
Orchestration pipeline — ties auth, extraction, and loading together.
Supports full and incremental runs per table.
"""
import logging
import yaml
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from .auth import OnePlanAuth
from .extractor import OnePlanExtractor
from .loader import DeltaLoader

logger = logging.getLogger(__name__)


class OnePlanPipeline:
    def __init__(self, config_path: str | Path, spark: SparkSession, api_key: str | None = None, secret_scope: str | None = None):
        with open(config_path) as f:
            self.cfg = yaml.safe_load(f)

        op_cfg = self.cfg["oneplan"]
        db_cfg = self.cfg["databricks"]

        self.auth = OnePlanAuth(api_key=api_key, secret_scope=secret_scope)
        self.extractor = OnePlanExtractor(
            base_url=op_cfg["base_url"],
            auth=self.auth,
            page_size=op_cfg.get("page_size", 500),
            max_retries=op_cfg.get("max_retries", 3),
        )
        self.bronze_loader = DeltaLoader(spark, db_cfg["catalog"], db_cfg["bronze_schema"])
        self.silver_loader = DeltaLoader(spark, db_cfg["catalog"], db_cfg["silver_schema"])
        self.spark = spark
        self.tables = self.cfg.get("tables", [])

    # ------------------------------------------------------------------
    # Run modes
    # ------------------------------------------------------------------

    def run_full(self, table_names: list[str] | None = None) -> dict:
        """Full reload of all (or specified) tables into Bronze."""
        results = {}
        targets = self._resolve_tables(table_names)
        for t in targets:
            results[t["name"]] = self._ingest_table(t, incremental=False)
        self._log_summary(results)
        return results

    def run_incremental(self, table_names: list[str] | None = None) -> dict:
        """Incremental load using ModifiedDate watermark per table."""
        results = {}
        targets = self._resolve_tables(table_names)
        for t in targets:
            results[t["name"]] = self._ingest_table(t, incremental=True)
        self._log_summary(results)
        return results

    # ------------------------------------------------------------------
    # Per-table ingestion
    # ------------------------------------------------------------------

    def _ingest_table(self, table_cfg: dict, incremental: bool) -> dict:
        name        = table_cfg["name"]
        odata_path  = table_cfg["odata_path"]
        primary_key = table_cfg["primary_key"]

        last_run = self._get_watermark(name) if incremental else None
        total_written = 0
        run_start = datetime.now(timezone.utc)

        try:
            for page in self.extractor.extract_table(
                odata_path=odata_path,
                incremental_field="ModifiedDate" if incremental else None,
                last_run=last_run,
            ):
                written = self.bronze_loader.upsert(
                    table_name=name,
                    records=page,
                    primary_key=primary_key,
                )
                total_written += written

            if total_written > 0:
                self._save_watermark(name, run_start)

            status = "success"
        except Exception as e:
            logger.error(f"Failed to ingest {name}: {e}", exc_info=True)
            status = f"failed: {e}"

        return {"status": status, "records_written": total_written, "run_at": run_start.isoformat()}

    # ------------------------------------------------------------------
    # Watermark (incremental state)
    # ------------------------------------------------------------------

    def _get_watermark(self, table_name: str) -> datetime | None:
        try:
            wm_table = f"{self.cfg['databricks']['catalog']}.{self.cfg['databricks']['bronze_schema']}._watermarks"
            row = self.spark.sql(
                f"SELECT last_run FROM {wm_table} WHERE table_name = '{table_name}'"
            ).collect()
            if row:
                return row[0]["last_run"]
        except Exception:
            pass
        return None

    def _save_watermark(self, table_name: str, run_time: datetime):
        catalog = self.cfg["databricks"]["catalog"]
        schema  = self.cfg["databricks"]["bronze_schema"]
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {catalog}.{schema}._watermarks (
                table_name STRING,
                last_run   TIMESTAMP
            ) USING DELTA
        """)
        self.spark.sql(f"""
            MERGE INTO {catalog}.{schema}._watermarks AS t
            USING (SELECT '{table_name}' AS table_name, TIMESTAMP '{run_time.isoformat()}' AS last_run) AS s
            ON t.table_name = s.table_name
            WHEN MATCHED THEN UPDATE SET last_run = s.last_run
            WHEN NOT MATCHED THEN INSERT *
        """)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _resolve_tables(self, table_names: list[str] | None) -> list[dict]:
        if not table_names:
            return self.tables
        return [t for t in self.tables if t["name"] in table_names]

    def _log_summary(self, results: dict):
        logger.info("=== Pipeline Run Summary ===")
        for name, r in results.items():
            logger.info(f"  {name}: {r['status']} — {r['records_written']} records")
