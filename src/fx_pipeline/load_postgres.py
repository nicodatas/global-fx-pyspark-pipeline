"""Idempotent PostgreSQL 16 bulk loader using staging temp tables, COPY, and ON CONFLICT upserts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import logging
from pathlib import Path
from typing import Any
import uuid

import pandas as pd
import pyarrow.dataset as ds
import psycopg

logger = logging.getLogger(__name__)

def _resolve_schema_sql_path(explicit_path: Path | None = None) -> Path:
    """Locate sql/schema.sql across both editable dev checkouts and installed Docker containers."""
    if explicit_path is not None:
        return explicit_path
    for candidate in (
        Path.cwd() / "sql" / "schema.sql",
        Path(__file__).resolve().parents[2] / "sql" / "schema.sql",
    ):
        if candidate.exists():
            return candidate
    return Path("sql/schema.sql")


SCHEMA_SQL_PATH = _resolve_schema_sql_path()


@dataclass(frozen=True)
class PostgresLoadResult:
    run_id: str
    currencies_upserted: int
    daily_rows_upserted: int
    monthly_rows_upserted: int
    shock_days_detected: int


def _read_parquet(path: Path) -> pd.DataFrame:
    return ds.dataset(str(path), format="parquet", partitioning="hive").to_table().to_pandas()


def _clean_val(val: Any) -> Any:
    if pd.isna(val):
        return None
    return val


def _copy_df_to_temp(
    cur: psycopg.Cursor[Any],
    temp_table: str,
    target_table: str,
    df: pd.DataFrame,
    columns: list[str],
) -> None:
    cur.execute(f"create temp table {temp_table} (like {target_table} including defaults) on commit drop")
    col_list = ", ".join(columns)
    with cur.copy(f"copy {temp_table} ({col_list}) from stdin") as copy:
        for row in df[columns].itertuples(index=False, name=None):
            copy.write_row(tuple(_clean_val(v) for v in row))


def load_gold_to_postgres(
    data_dir: Path,
    dsn: str,
    *,
    start_date: str,
    end_date: str,
    duration_seconds: float = 0.0,
    schema_sql_path: Path | None = None,
) -> PostgresLoadResult:
    """Apply DDL and perform idempotent bulk upserts of Gold tables into PostgreSQL."""
    dim_df = _read_parquet(data_dir / "gold" / "dim_currencies")
    daily_df = _read_parquet(data_dir / "gold" / "fx_daily_metrics")
    monthly_df = _read_parquet(data_dir / "gold" / "fx_monthly_summary")

    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    shock_days = int(daily_df["is_shock_day"].astype(bool).sum())
    ddl = _resolve_schema_sql_path(schema_sql_path).read_text(encoding="utf-8")

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(ddl)

            # 1) Upsert dim_currencies
            dim_cols = ["currency_code", "currency_name", "region", "is_g10"]
            _copy_df_to_temp(cur, "stg_dim_currencies", "dim_currencies", dim_df, dim_cols)
            cur.execute(
                """
                insert into dim_currencies (currency_code, currency_name, region, is_g10, updated_at_utc)
                select currency_code, currency_name, region, is_g10, now()
                from stg_dim_currencies
                on conflict (currency_code) do update set
                    currency_name = excluded.currency_name,
                    region = excluded.region,
                    is_g10 = excluded.is_g10,
                    updated_at_utc = now()
                """
            )

            # 2) Upsert gold_fx_daily_metrics
            daily_cols = [
                "rate_date",
                "base_currency",
                "currency_code",
                "rate",
                "prev_rate",
                "daily_return_pct",
                "ma_7d",
                "ma_30d",
                "volatility_30d_pct",
                "rolling_52w_high",
                "rolling_52w_low",
                "z_score_30d",
                "is_shock_day",
                "rate_year",
            ]
            _copy_df_to_temp(
                cur, "stg_gold_fx_daily", "gold_fx_daily_metrics", daily_df, daily_cols
            )
            cur.execute(
                """
                insert into gold_fx_daily_metrics (
                    rate_date, base_currency, currency_code, rate, prev_rate,
                    daily_return_pct, ma_7d, ma_30d, volatility_30d_pct,
                    rolling_52w_high, rolling_52w_low, z_score_30d, is_shock_day,
                    rate_year, loaded_at_utc
                )
                select
                    rate_date, base_currency, currency_code, rate, prev_rate,
                    daily_return_pct, ma_7d, ma_30d, volatility_30d_pct,
                    rolling_52w_high, rolling_52w_low, z_score_30d, is_shock_day,
                    rate_year, now()
                from stg_gold_fx_daily
                on conflict (rate_date, base_currency, currency_code) do update set
                    rate = excluded.rate,
                    prev_rate = excluded.prev_rate,
                    daily_return_pct = excluded.daily_return_pct,
                    ma_7d = excluded.ma_7d,
                    ma_30d = excluded.ma_30d,
                    volatility_30d_pct = excluded.volatility_30d_pct,
                    rolling_52w_high = excluded.rolling_52w_high,
                    rolling_52w_low = excluded.rolling_52w_low,
                    z_score_30d = excluded.z_score_30d,
                    is_shock_day = excluded.is_shock_day,
                    rate_year = excluded.rate_year,
                    loaded_at_utc = now()
                """
            )

            # 3) Upsert gold_fx_monthly_summary
            monthly_cols = [
                "month_start",
                "base_currency",
                "currency_code",
                "region",
                "trading_days",
                "open_rate",
                "close_rate",
                "avg_rate",
                "min_rate",
                "max_rate",
                "monthly_return_pct",
                "avg_volatility_30d_pct",
                "shock_days_count",
            ]
            _copy_df_to_temp(
                cur, "stg_gold_fx_monthly", "gold_fx_monthly_summary", monthly_df, monthly_cols
            )
            cur.execute(
                """
                insert into gold_fx_monthly_summary (
                    month_start, base_currency, currency_code, region, trading_days,
                    open_rate, close_rate, avg_rate, min_rate, max_rate,
                    monthly_return_pct, avg_volatility_30d_pct, shock_days_count, loaded_at_utc
                )
                select
                    month_start, base_currency, currency_code, region, trading_days,
                    open_rate, close_rate, avg_rate, min_rate, max_rate,
                    monthly_return_pct, avg_volatility_30d_pct, shock_days_count, now()
                from stg_gold_fx_monthly
                on conflict (month_start, base_currency, currency_code) do update set
                    region = excluded.region,
                    trading_days = excluded.trading_days,
                    open_rate = excluded.open_rate,
                    close_rate = excluded.close_rate,
                    avg_rate = excluded.avg_rate,
                    min_rate = excluded.min_rate,
                    max_rate = excluded.max_rate,
                    monthly_return_pct = excluded.monthly_return_pct,
                    avg_volatility_30d_pct = excluded.avg_volatility_30d_pct,
                    shock_days_count = excluded.shock_days_count,
                    loaded_at_utc = now()
                """
            )

            # 4) Record audit execution entry
            cur.execute(
                """
                insert into meta_pipeline_runs (
                    run_id, started_at_utc, duration_seconds, status,
                    start_date, end_date, currencies_loaded,
                    daily_rows_upserted, monthly_rows_upserted, shock_days_detected
                ) values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id,
                    started_at,
                    round(duration_seconds, 3),
                    "success",
                    start_date,
                    end_date,
                    len(dim_df),
                    len(daily_df),
                    len(monthly_df),
                    shock_days,
                ),
            )
        conn.commit()

    logger.info(
        "PostgreSQL upsert complete | run_id=%s currencies=%d daily=%d monthly=%d",
        run_id[:8],
        len(dim_df),
        len(daily_df),
        len(monthly_df),
    )
    return PostgresLoadResult(
        run_id=run_id,
        currencies_upserted=len(dim_df),
        daily_rows_upserted=len(daily_df),
        monthly_rows_upserted=len(monthly_df),
        shock_days_detected=shock_days,
    )
