"""Bronze layer: ingest raw POS CSVs into typed Parquet/Delta with ingestion metadata."""

from __future__ import annotations

import json
import logging
from datetime import UTC, date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fnb_pipeline.config import PipelineConfig, get_config
from fnb_pipeline.schemas import RAW_TABLES
from fnb_pipeline.storage import read_table, write_table

logger = logging.getLogger(__name__)


def read_raw_csv(spark: SparkSession, path: str, schema) -> DataFrame:
    """Read a POS CSV with an explicit schema, tolerating malformed values as nulls."""
    return spark.read.csv(str(path), header=True, schema=schema, mode="PERMISSIVE")


def ingest_bronze(
    spark: SparkSession,
    config: PipelineConfig | None = None,
    run_date: str | date | None = None,
) -> dict[str, int]:
    """Write every raw CSV to ``bronze/<table>`` with ingest metadata."""
    config = config or get_config()
    if run_date is None:
        run_date = datetime.now(UTC).date()
    if isinstance(run_date, str):
        run_date = date.fromisoformat(run_date)

    counts: dict[str, int] = {}
    for table, (schema, filename) in RAW_TABLES.items():
        source_path = config.raw_dir / filename
        if not source_path.exists():
            raise FileNotFoundError(
                f"Missing raw file {source_path}. Run `fnb-pipeline generate` first."
            )

        df = read_raw_csv(spark, str(source_path), schema)
        bronze_df = (
            df.withColumn("_ingest_date", F.lit(run_date.isoformat()).cast("date"))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(filename))
        )
        output_path = config.bronze_dir / table
        write_table(bronze_df, output_path, config)
        counts[table] = read_table(spark, output_path, config).count()
        logger.info("Bronze %s: %d rows -> %s", table, counts[table], output_path)

    manifest = {
        "run_date": run_date.isoformat(),
        "counts": counts,
    }
    config.bronze_dir.mkdir(parents=True, exist_ok=True)
    (config.bronze_dir / "_manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    return counts
