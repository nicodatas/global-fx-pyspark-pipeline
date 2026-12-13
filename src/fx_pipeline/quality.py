"""Automated Data Quality gates validating Silver and Gold Parquet outputs before serving."""

from __future__ import annotations

from dataclasses import dataclass
import logging
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.dataset as ds

logger = logging.getLogger(__name__)


class DataQualityError(ValueError):
    """Raised when one or more pipeline data quality assertions fail."""


@dataclass(frozen=True)
class QualityReport:
    passed: bool
    checks_passed: int
    currencies_count: int
    silver_rows: int
    gold_daily_rows: int
    gold_monthly_rows: int
    min_rate_date: str
    max_rate_date: str
    shock_days_detected: int
    top_shocks: list[dict[str, Any]]


def _read_parquet_dir(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise DataQualityError(f"Expected Parquet directory does not exist: {path}")
    dataset = ds.dataset(str(path), format="parquet", partitioning="hive")
    return dataset.to_table().to_pandas()


def validate_gold_and_silver_frames(
    dim_currencies: pd.DataFrame,
    silver_df: pd.DataFrame,
    gold_daily_df: pd.DataFrame,
    gold_monthly_df: pd.DataFrame,
) -> QualityReport:
    """Run all automated quality invariants across currencies, Silver, and Gold DataFrames."""
    failures: list[str] = []
    checks_passed = 0

    def _check(condition: bool, message: str) -> None:
        nonlocal checks_passed
        if condition:
            checks_passed += 1
        else:
            failures.append(message)

    # 1) Non-empty tables
    _check(len(dim_currencies) > 0, "dim_currencies is empty")
    _check(len(silver_df) > 0, "silver_fx_rates is empty")
    _check(len(gold_daily_df) > 0, "gold_fx_daily_metrics is empty")
    _check(len(gold_monthly_df) > 0, "gold_fx_monthly_summary is empty")

    if failures:
        raise DataQualityError("; ".join(failures))

    # 2) Zero null primary keys & positive rates
    _check(
        not dim_currencies[["currency_code", "currency_name", "region"]].isna().any().any(),
        "Found null values in dim_currencies required columns",
    )
    _check(
        not gold_daily_df[["rate_date", "base_currency", "currency_code", "rate"]].isna().any().any(),
        "Found null values in gold_fx_daily_metrics primary key or rate columns",
    )
    rates = gold_daily_df["rate"].astype(float)
    _check(bool((rates > 0).all()), "Found non-positive exchange rates in gold_fx_daily_metrics")

    # 3) Natural key uniqueness
    _check(
        not dim_currencies.duplicated(subset=["currency_code"]).any(),
        "Duplicate currency_code found in dim_currencies",
    )
    _check(
        not silver_df.duplicated(subset=["rate_date", "base_currency", "currency_code"]).any(),
        "Duplicate (rate_date, base_currency, currency_code) found in silver_fx_rates",
    )
    _check(
        not gold_daily_df.duplicated(subset=["rate_date", "base_currency", "currency_code"]).any(),
        "Duplicate (rate_date, base_currency, currency_code) found in gold_fx_daily_metrics",
    )
    _check(
        not gold_monthly_df.duplicated(subset=["month_start", "base_currency", "currency_code"]).any(),
        "Duplicate (month_start, base_currency, currency_code) found in gold_fx_monthly_summary",
    )

    # 4) Row count reconciliation between Silver and Gold Daily
    _check(
        len(gold_daily_df) == len(silver_df),
        f"Row count mismatch: silver={len(silver_df)} vs gold_daily={len(gold_daily_df)}",
    )

    # 5) Referential integrity against dim_currencies
    valid_codes = set(dim_currencies["currency_code"])
    orphan_daily = set(gold_daily_df["currency_code"]) - valid_codes
    _check(not orphan_daily, f"Orphan currency codes in gold_fx_daily_metrics: {sorted(orphan_daily)}")

    # 6) Rolling 52-week bounds invariant (low <= rate <= high)
    low_52w = gold_daily_df["rolling_52w_low"].astype(float)
    high_52w = gold_daily_df["rolling_52w_high"].astype(float)
    _check(
        bool(((rates >= low_52w - 1e-6) & (rates <= high_52w + 1e-6)).all()),
        "Found rate outside [rolling_52w_low, rolling_52w_high] range",
    )

    # 7) Monthly bounds invariant (min <= avg <= max and trading_days > 0)
    m_min = gold_monthly_df["min_rate"].astype(float)
    m_avg = gold_monthly_df["avg_rate"].astype(float)
    m_max = gold_monthly_df["max_rate"].astype(float)
    _check(
        bool(((m_min <= m_avg + 1e-6) & (m_avg <= m_max + 1e-6)).all()),
        "Found monthly summary violating min_rate <= avg_rate <= max_rate",
    )
    _check(
        bool((gold_monthly_df["trading_days"] > 0).all()),
        "Found non-positive trading_days in gold_fx_monthly_summary",
    )

    if failures:
        raise DataQualityError("Data quality checks failed: " + " | ".join(failures))

    shocks = gold_daily_df[gold_daily_df["is_shock_day"].astype(bool)].copy()
    top_shocks: list[dict[str, Any]] = []
    if not shocks.empty:
        shocks["abs_z"] = shocks["z_score_30d"].astype(float).abs()
        for _, row in shocks.sort_values("abs_z", ascending=False).head(5).iterrows():
            top_shocks.append(
                {
                    "rate_date": str(row["rate_date"]),
                    "currency_code": str(row["currency_code"]),
                    "rate": float(row["rate"]),
                    "daily_return_pct": float(row["daily_return_pct"]),
                    "z_score_30d": float(row["z_score_30d"]),
                }
            )

    dates = pd.to_datetime(gold_daily_df["rate_date"])
    report = QualityReport(
        passed=True,
        checks_passed=checks_passed,
        currencies_count=len(dim_currencies),
        silver_rows=len(silver_df),
        gold_daily_rows=len(gold_daily_df),
        gold_monthly_rows=len(gold_monthly_df),
        min_rate_date=dates.min().date().isoformat(),
        max_rate_date=dates.max().date().isoformat(),
        shock_days_detected=len(shocks),
        top_shocks=top_shocks,
    )
    logger.info(
        "Data quality passed | checks=%d rows=%d date_range=%s..%s shocks=%d",
        report.checks_passed,
        report.gold_daily_rows,
        report.min_rate_date,
        report.max_rate_date,
        report.shock_days_detected,
    )
    return report


def run_quality_checks(data_dir: Path) -> QualityReport:
    """Load Silver and Gold Parquet outputs from disk and execute all quality gates."""
    dim_currencies = _read_parquet_dir(data_dir / "gold" / "dim_currencies")
    silver_df = _read_parquet_dir(data_dir / "silver" / "fx_rates")
    gold_daily_df = _read_parquet_dir(data_dir / "gold" / "fx_daily_metrics")
    gold_monthly_df = _read_parquet_dir(data_dir / "gold" / "fx_monthly_summary")
    return validate_gold_and_silver_frames(
        dim_currencies=dim_currencies,
        silver_df=silver_df,
        gold_daily_df=gold_daily_df,
        gold_monthly_df=gold_monthly_df,
    )
