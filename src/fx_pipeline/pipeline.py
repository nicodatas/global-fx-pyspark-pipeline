"""End-to-end CLI entrypoint: Extract (REST API) -> Transform (PySpark) -> Quality Gate -> Load (PostgreSQL)."""

from __future__ import annotations

import argparse
from dataclasses import asdict
import json
import logging
import time
from typing import Any

from dotenv import load_dotenv

from fx_pipeline.config import PipelineConfig, load_config
from fx_pipeline.extract import extract_fx_bronze
from fx_pipeline.load_postgres import load_gold_to_postgres
from fx_pipeline.quality import run_quality_checks
from fx_pipeline.spark_transform import run_spark_transforms

logger = logging.getLogger(__name__)


def run_pipeline(
    config: PipelineConfig,
    *,
    incremental: bool = False,
    force: bool = False,
    skip_extract: bool = False,
    load_postgres: bool = False,
) -> dict[str, Any]:
    """Run the full FX Medallion pipeline and return a structured execution report."""
    t0 = time.perf_counter()
    report: dict[str, Any] = {
        "base_currency": config.base_currency,
        "start_date": config.start_date.isoformat(),
        "end_date": config.end_date.isoformat(),
    }

    if not skip_extract:
        extract_summary = extract_fx_bronze(config, incremental=incremental, force=force)
        report["extract"] = asdict(extract_summary)

    spark_result = run_spark_transforms(config.data_dir)
    report["spark"] = asdict(spark_result)

    quality_report = run_quality_checks(config.data_dir)
    report["quality"] = asdict(quality_report)

    if load_postgres:
        if not config.postgres_dsn:
            raise ValueError(
                "POSTGRES_DSN (or --postgres-dsn) is required when --load-postgres is enabled."
            )
        elapsed_so_far = time.perf_counter() - t0
        pg_result = load_gold_to_postgres(
            config.data_dir,
            config.postgres_dsn,
            start_date=quality_report.min_rate_date,
            end_date=quality_report.max_rate_date,
            duration_seconds=elapsed_so_far,
        )
        report["postgres"] = asdict(pg_result)

    report["total_duration_seconds"] = round(time.perf_counter() - t0, 3)
    return report


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    parser = argparse.ArgumentParser(
        description="Run the Global FX Market pipeline (Frankfurter ECB API -> PySpark -> PostgreSQL)."
    )
    parser.add_argument("--start-date", default=None, help="Start date YYYY-MM-DD (default: 2000-01-01).")
    parser.add_argument("--end-date", default=None, help="End date YYYY-MM-DD (default: today).")
    parser.add_argument("--base-currency", default=None, help="Base ISO-4217 currency (default: USD).")
    parser.add_argument("--data-dir", default=None, help="Root data directory (default: data).")
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Resume extraction from saved watermark with a 3-day revision lookback.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite Bronze JSON partitions even if SHA-256 checksum is unchanged.",
    )
    parser.add_argument(
        "--skip-extract",
        action="store_true",
        help="Skip REST API extraction and transform existing Bronze files.",
    )
    parser.add_argument(
        "--load-postgres",
        action="store_true",
        help="Load Gold tables into PostgreSQL using idempotent ON CONFLICT upserts.",
    )
    parser.add_argument("--postgres-dsn", default=None, help="Override POSTGRES_DSN connection string.")

    args = parser.parse_args(argv)
    config = load_config(
        start_date=args.start_date,
        end_date=args.end_date,
        base_currency=args.base_currency,
        data_dir=args.data_dir,
        postgres_dsn=args.postgres_dsn,
    )
    report = run_pipeline(
        config,
        incremental=args.incremental,
        force=args.force,
        skip_extract=args.skip_extract,
        load_postgres=args.load_postgres,
    )
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
