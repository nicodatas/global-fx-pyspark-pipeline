"""Integration tests against a live PostgreSQL 16 instance (executed in CI via services: postgres:16)."""

from __future__ import annotations

from datetime import date, timedelta
import json
import os
from pathlib import Path

import psycopg
import pytest

from fx_pipeline.load_postgres import load_gold_to_postgres
from fx_pipeline.quality import run_quality_checks
from fx_pipeline.spark_transform import run_spark_transforms


@pytest.mark.postgres
@pytest.mark.skipif(
    not os.getenv("POSTGRES_DSN"),
    reason="Requires live PostgreSQL instance via POSTGRES_DSN (enabled in Docker & GitHub Actions CI).",
)
def test_end_to_end_spark_to_postgres_idempotent_upsert(tmp_path: Path) -> None:
    dsn = os.environ["POSTGRES_DSN"]

    # Seed realistic multi-month Bronze JSON files (40 trading days across 2 currencies)
    bronze = tmp_path / "bronze"
    (bronze / "currencies").mkdir(parents=True)
    (bronze / "currencies" / "currencies.json").write_text(
        json.dumps({"EUR": "Euro", "BRL": "Brazilian Real", "USD": "United States Dollar"}),
        encoding="utf-8",
    )

    rates_2025: dict[str, dict[str, float]] = {}
    start = date(2025, 1, 2)
    for i in range(40):
        d = start + timedelta(days=i)
        eur = round(0.95 + (0.001 * (i % 5)), 6)
        brl = round(6.10 + (0.02 * (i % 4)) + (0.85 if i == 35 else 0.0), 6)
        rates_2025[d.isoformat()] = {"EUR": eur, "BRL": brl}

    year_dir = bronze / "fx_rates" / "year=2025"
    year_dir.mkdir(parents=True)
    (year_dir / "fx_rates.json").write_text(
        json.dumps({"base": "USD", "year": 2025, "rates": rates_2025}),
        encoding="utf-8",
    )

    spark_res = run_spark_transforms(tmp_path)
    assert spark_res.gold_daily_rows == 80
    assert spark_res.shock_days_detected >= 1

    quality = run_quality_checks(tmp_path)
    assert quality.passed is True

    # Load TWICE to prove ON CONFLICT upserts are 100% idempotent
    first_load = load_gold_to_postgres(
        tmp_path, dsn, start_date=quality.min_rate_date, end_date=quality.max_rate_date, duration_seconds=1.2
    )
    second_load = load_gold_to_postgres(
        tmp_path, dsn, start_date=quality.min_rate_date, end_date=quality.max_rate_date, duration_seconds=0.9
    )
    assert first_load.daily_rows_upserted == second_load.daily_rows_upserted == 80

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            daily_cnt = cur.execute("select count(*) from gold_fx_daily_metrics").fetchone()[0]
            monthly_cnt = cur.execute("select count(*) from gold_fx_monthly_summary").fetchone()[0]
            runs_cnt = cur.execute("select count(*) from meta_pipeline_runs").fetchone()[0]
            shocks_cnt = cur.execute(
                "select count(*) from gold_fx_daily_metrics where is_shock_day = true"
            ).fetchone()[0]

    assert daily_cnt == 80
    assert monthly_cnt == 4  # Jan & Feb x 2 currencies
    assert runs_cnt >= 2
    assert shocks_cnt >= 1
