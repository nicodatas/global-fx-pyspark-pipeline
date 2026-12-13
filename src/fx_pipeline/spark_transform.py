"""PySpark Medallion transformations: Bronze JSON -> Silver Parquet -> Gold Daily & Monthly Marts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
import json
import logging
import os
from pathlib import Path
import shutil
import sys
from typing import Final

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

logger = logging.getLogger(__name__)

G10_CURRENCIES: Final[frozenset[str]] = frozenset(
    {"USD", "EUR", "GBP", "JPY", "CHF", "CAD", "AUD", "NZD", "SEK", "NOK"}
)

CURRENCY_REGION_MAP: Final[dict[str, str]] = {
    "ARS": "LATAM",
    "BRL": "LATAM",
    "MXN": "LATAM",
    "USD": "North America",
    "CAD": "North America",
    "EUR": "Europe",
    "GBP": "Europe",
    "CHF": "Europe",
    "SEK": "Europe",
    "NOK": "Europe",
    "DKK": "Europe",
    "PLN": "Europe",
    "CZK": "Europe",
    "HUF": "Europe",
    "RON": "Europe",
    "BGN": "Europe",
    "ISK": "Europe",
    "HRK": "Europe",
    "GRD": "Europe",
    "JPY": "Asia-Pacific",
    "CNY": "Asia-Pacific",
    "AUD": "Asia-Pacific",
    "NZD": "Asia-Pacific",
    "INR": "Asia-Pacific",
    "KRW": "Asia-Pacific",
    "SGD": "Asia-Pacific",
    "HKD": "Asia-Pacific",
    "MYR": "Asia-Pacific",
    "PHP": "Asia-Pacific",
    "IDR": "Asia-Pacific",
    "THB": "Asia-Pacific",
    "TWD": "Asia-Pacific",
    "TRY": "EMEA",
    "TRL": "EMEA",
    "ZAR": "EMEA",
    "ILS": "EMEA",
    "RUB": "EMEA",
    "DZD": "EMEA",
    "MAD": "EMEA",
    "CYP": "Europe",
    "EEK": "Europe",
    "LVL": "Europe",
    "LTL": "Europe",
    "MTL": "Europe",
    "SIT": "Europe",
    "SKK": "Europe",
}

LEGACY_CURRENCY_NAMES: Final[dict[str, str]] = {
    "ARS": "Argentine Peso (Historical ECB)",
    "BGN": "Bulgarian Lev (Legacy)",
    "CYP": "Cypriot Pound (Legacy)",
    "DZD": "Algerian Dinar (Historical ECB)",
    "EEK": "Estonian Kroon (Legacy)",
    "GRD": "Greek Drachma (Legacy)",
    "HRK": "Croatian Kuna (Legacy)",
    "LTL": "Lithuanian Litas (Legacy)",
    "LVL": "Latvian Lats (Legacy)",
    "MAD": "Moroccan Dirham (Historical ECB)",
    "MTL": "Maltese Lira (Legacy)",
    "ROL": "Romanian Leu (Pre-2005)",
    "RUB": "Russian Ruble (ECB Suspended)",
    "SIT": "Slovenian Tolar (Legacy)",
    "SKK": "Slovak Koruna (Legacy)",
    "TRL": "Turkish Lira (Pre-2005)",
    "TWD": "New Taiwan Dollar (Historical ECB)",
}

RAW_FX_SCHEMA: Final[StructType] = StructType(
    [
        StructField("rate_date", DateType(), nullable=False),
        StructField("base_currency", StringType(), nullable=False),
        StructField("currency_code", StringType(), nullable=False),
        StructField("rate", DecimalType(18, 6), nullable=False),
    ]
)

CURRENCIES_SCHEMA: Final[StructType] = StructType(
    [
        StructField("currency_code", StringType(), nullable=False),
        StructField("currency_name", StringType(), nullable=False),
        StructField("region", StringType(), nullable=False),
        StructField("is_g10", BooleanType(), nullable=False),
    ]
)


@dataclass(frozen=True)
class SparkTransformResult:
    currencies_count: int
    silver_rows: int
    gold_daily_rows: int
    gold_monthly_rows: int
    shock_days_detected: int
    silver_path: str
    gold_daily_path: str
    gold_monthly_path: str
    dim_currencies_path: str


def create_spark_session(app_name: str = "GlobalFXLakehousePipeline") -> SparkSession:
    """Create a deterministic local PySpark session pinned to UTC timezone."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


def _read_bronze_records(
    bronze_dir: Path,
) -> tuple[list[tuple[str, str, str, bool]], list[tuple[date, str, str, Decimal]]]:
    curr_file = bronze_dir / "currencies" / "currencies.json"
    if not curr_file.exists():
        raise FileNotFoundError(f"Missing Bronze currencies catalog: {curr_file}")
    raw_currencies: dict[str, str] = json.loads(curr_file.read_text(encoding="utf-8"))

    currency_rows: list[tuple[str, str, str, bool]] = []
    for code, name in sorted(raw_currencies.items()):
        iso = code.strip().upper()
        currency_rows.append(
            (
                iso,
                str(name).strip(),
                CURRENCY_REGION_MAP.get(iso, "Other"),
                iso in G10_CURRENCIES,
            )
        )

    fx_files = sorted((bronze_dir / "fx_rates").glob("year=*/fx_rates.json"))
    if not fx_files:
        raise FileNotFoundError(f"No Bronze FX yearly partitions found under {bronze_dir / 'fx_rates'}")

    rate_rows: list[tuple[date, str, str, Decimal]] = []
    observed_codes: set[str] = set()
    for fx_file in fx_files:
        doc = json.loads(fx_file.read_text(encoding="utf-8"))
        base_curr = str(doc["base"]).strip().upper()
        for rate_date_str, daily_rates in doc.get("rates", {}).items():
            parsed_dt = date.fromisoformat(rate_date_str)
            for curr_code, val in daily_rates.items():
                if val is None:
                    continue
                iso = str(curr_code).strip().upper()
                observed_codes.add(iso)
                rate_rows.append(
                    (
                        parsed_dt,
                        base_curr,
                        iso,
                        Decimal(str(val)).quantize(Decimal("0.000001")),
                    )
                )

    # Backfill retired/legacy ECB currencies present in 2000-2025 history so referential integrity holds
    known_codes = {row[0] for row in currency_rows}
    for legacy_code in sorted(observed_codes - known_codes):
        logger.info("Backfilling legacy historical currency into dim_currencies: %s", legacy_code)
        currency_rows.append(
            (
                legacy_code,
                LEGACY_CURRENCY_NAMES.get(legacy_code, f"{legacy_code} (Historical ECB)"),
                CURRENCY_REGION_MAP.get(legacy_code, "Other"),
                legacy_code in G10_CURRENCIES,
            )
        )

    return currency_rows, rate_rows


def build_silver_fx_rates(raw_df: DataFrame) -> DataFrame:
    """Clean, validate positive rates, deduplicate by natural key, and derive partition year."""
    dedup_window = Window.partitionBy("rate_date", "base_currency", "currency_code").orderBy(
        F.col("rate").desc()
    )
    return (
        raw_df.filter(F.col("rate") > F.lit(0))
        .withColumn("rn", F.row_number().over(dedup_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("rate_year", F.year("rate_date").cast(IntegerType()))
        .select("rate_date", "base_currency", "currency_code", "rate", "rate_year")
    )


def build_gold_daily_metrics(silver_df: DataFrame) -> DataFrame:
    """Compute rolling PySpark window analytics: daily return %, 7d/30d MA, 30d volatility, 52w range, and z-score shocks."""
    w_order = Window.partitionBy("base_currency", "currency_code").orderBy("rate_date")
    w_7d = w_order.rowsBetween(-6, 0)
    w_30d = w_order.rowsBetween(-29, 0)
    w_252d = w_order.rowsBetween(-251, 0)

    with_returns = silver_df.withColumn("prev_rate", F.lag("rate", 1).over(w_order)).withColumn(
        "daily_return_pct",
        F.when(
            F.col("prev_rate").isNotNull() & (F.col("prev_rate") > 0),
            F.round(((F.col("rate") - F.col("prev_rate")) / F.col("prev_rate")) * 100.0, 4),
        ).cast(DecimalType(12, 4)),
    )

    with_windows = (
        with_returns.withColumn("ma_7d", F.round(F.avg("rate").over(w_7d), 6).cast(DecimalType(18, 6)))
        .withColumn("ma_30d", F.round(F.avg("rate").over(w_30d), 6).cast(DecimalType(18, 6)))
        .withColumn("return_obs_30d", F.count("daily_return_pct").over(w_30d))
        .withColumn("mean_return_30d", F.avg("daily_return_pct").over(w_30d))
        .withColumn(
            "volatility_30d_pct",
            F.when(
                F.col("return_obs_30d") >= 2,
                F.round(F.stddev_samp("daily_return_pct").over(w_30d), 4),
            ).cast(DecimalType(12, 4)),
        )
        .withColumn(
            "rolling_52w_high",
            F.max("rate").over(w_252d).cast(DecimalType(18, 6)),
        )
        .withColumn(
            "rolling_52w_low",
            F.min("rate").over(w_252d).cast(DecimalType(18, 6)),
        )
    )

    with_zscore = with_windows.withColumn(
        "z_score_30d",
        F.when(
            (F.col("return_obs_30d") >= 20)
            & F.col("volatility_30d_pct").isNotNull()
            & (F.col("volatility_30d_pct") > 0),
            F.round(
                (F.col("daily_return_pct") - F.col("mean_return_30d")) / F.col("volatility_30d_pct"),
                4,
            ),
        ).cast(DecimalType(10, 4)),
    ).withColumn(
        "is_shock_day",
        F.coalesce(
            (F.abs(F.col("z_score_30d")) >= F.lit(3.0))
            & (F.abs(F.col("daily_return_pct")) >= F.lit(1.0)),
            F.lit(False),
        ),
    )

    return with_zscore.select(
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
    )


def build_gold_monthly_summary(gold_daily_df: DataFrame, dim_currencies_df: DataFrame) -> DataFrame:
    """Aggregate monthly open/close/avg/min/max rates, MoM return %, volatility, and shock counts per currency & region."""
    with_month = gold_daily_df.withColumn("month_start", F.trunc("rate_date", "month"))

    w_month_asc = Window.partitionBy("month_start", "base_currency", "currency_code").orderBy(
        F.col("rate_date").asc()
    )
    w_month_desc = Window.partitionBy("month_start", "base_currency", "currency_code").orderBy(
        F.col("rate_date").desc()
    )

    ranked = (
        with_month.withColumn("rn_first", F.row_number().over(w_month_asc))
        .withColumn("rn_last", F.row_number().over(w_month_desc))
    )

    monthly_agg = (
        ranked.groupBy("month_start", "base_currency", "currency_code")
        .agg(
            F.count("*").cast(IntegerType()).alias("trading_days"),
            F.max(F.when(F.col("rn_first") == 1, F.col("rate"))).cast(DecimalType(18, 6)).alias("open_rate"),
            F.max(F.when(F.col("rn_last") == 1, F.col("rate"))).cast(DecimalType(18, 6)).alias("close_rate"),
            F.round(F.avg("rate"), 6).cast(DecimalType(18, 6)).alias("avg_rate"),
            F.min("rate").cast(DecimalType(18, 6)).alias("min_rate"),
            F.max("rate").cast(DecimalType(18, 6)).alias("max_rate"),
            F.round(F.avg("volatility_30d_pct"), 4).cast(DecimalType(12, 4)).alias("avg_volatility_30d_pct"),
            F.sum(F.when(F.col("is_shock_day"), F.lit(1)).otherwise(F.lit(0)))
            .cast(IntegerType())
            .alias("shock_days_count"),
        )
        .withColumn(
            "monthly_return_pct",
            F.when(
                F.col("open_rate") > 0,
                F.round(((F.col("close_rate") - F.col("open_rate")) / F.col("open_rate")) * 100.0, 4),
            ).cast(DecimalType(12, 4)),
        )
    )

    return (
        monthly_agg.join(
            F.broadcast(dim_currencies_df.select("currency_code", "region")),
            on="currency_code",
            how="left",
        )
        .withColumn("region", F.coalesce(F.col("region"), F.lit("Other")))
        .select(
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
        )
    )


def _spark_schema_to_arrow(schema: StructType, drop_col: str | None = None) -> pa.Schema:
    """Convert Spark StructType to an explicit PyArrow schema so Decimal precision never drifts across partitions."""
    fields: list[pa.Field] = []
    for f in schema.fields:
        if drop_col and f.name == drop_col:
            continue
        dt = f.dataType
        if isinstance(dt, DecimalType):
            pa_type: pa.DataType = pa.decimal128(dt.precision, dt.scale)
        elif isinstance(dt, DateType):
            pa_type = pa.date32()
        elif isinstance(dt, IntegerType):
            pa_type = pa.int32()
        elif isinstance(dt, BooleanType):
            pa_type = pa.bool_()
        else:
            pa_type = pa.string()
        fields.append(pa.field(f.name, pa_type, nullable=f.nullable))
    return pa.schema(fields)


def _write_parquet_cross_platform(
    df: DataFrame,
    target_dir: Path,
    partition_col: str | None = None,
) -> None:
    """Write Parquet via native Spark on Linux/macOS (Docker/CI), or explicit-schema PyArrow fallback on Windows."""
    use_windows_fallback = os.name == "nt" and not os.getenv("HADOOP_HOME")
    if not use_windows_fallback:
        writer = df.write.mode("overwrite")
        if partition_col:
            writer = writer.partitionBy(partition_col)
        writer.parquet(str(target_dir))
        return

    if target_dir.exists():
        shutil.rmtree(target_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    # Use collect() + explicit PyArrow schema to avoid PySpark 3.5 distutils & cross-partition Decimal drift
    pdf = pd.DataFrame([tuple(r) for r in df.collect()], columns=df.columns)
    arrow_schema = _spark_schema_to_arrow(df.schema, drop_col=partition_col)
    if partition_col:
        for part_val, group in pdf.groupby(partition_col):
            part_dir = target_dir / f"{partition_col}={part_val}"
            part_dir.mkdir(parents=True, exist_ok=True)
            table = pa.Table.from_pandas(
                group.drop(columns=[partition_col]), schema=arrow_schema, preserve_index=False
            )
            pq.write_table(table, part_dir / "part-000.parquet")
    else:
        table = pa.Table.from_pandas(pdf, schema=arrow_schema, preserve_index=False)
        pq.write_table(table, target_dir / "part-000.parquet")


def run_spark_transforms(data_dir: Path, spark: SparkSession | None = None) -> SparkTransformResult:
    """Execute full Bronze -> Silver -> Gold PySpark Medallion pipeline."""
    owns_spark = spark is None
    session = spark if spark is not None else create_spark_session()
    bronze_dir = data_dir / "bronze"

    try:
        currency_rows, rate_rows = _read_bronze_records(bronze_dir)
        logger.info(
            "Loaded Bronze JSON into PySpark | currencies=%d raw_observations=%d",
            len(currency_rows),
            len(rate_rows),
        )

        dim_currencies_df = session.createDataFrame(currency_rows, schema=CURRENCIES_SCHEMA)
        raw_fx_df = session.createDataFrame(rate_rows, schema=RAW_FX_SCHEMA)

        silver_df = build_silver_fx_rates(raw_fx_df).cache()
        gold_daily_df = build_gold_daily_metrics(silver_df).cache()
        gold_monthly_df = build_gold_monthly_summary(gold_daily_df, dim_currencies_df).cache()

        currencies_count = dim_currencies_df.count()
        silver_rows = silver_df.count()
        gold_daily_rows = gold_daily_df.count()
        gold_monthly_rows = gold_monthly_df.count()
        shock_days_detected = gold_daily_df.filter(F.col("is_shock_day")).count()

        silver_path = data_dir / "silver" / "fx_rates"
        dim_currencies_path = data_dir / "gold" / "dim_currencies"
        gold_daily_path = data_dir / "gold" / "fx_daily_metrics"
        gold_monthly_path = data_dir / "gold" / "fx_monthly_summary"

        _write_parquet_cross_platform(dim_currencies_df, dim_currencies_path)
        _write_parquet_cross_platform(silver_df, silver_path, partition_col="rate_year")
        _write_parquet_cross_platform(gold_daily_df, gold_daily_path, partition_col="rate_year")
        _write_parquet_cross_platform(gold_monthly_df, gold_monthly_path)

        logger.info(
            "PySpark Medallion complete | silver=%d gold_daily=%d gold_monthly=%d shock_days=%d",
            silver_rows,
            gold_daily_rows,
            gold_monthly_rows,
            shock_days_detected,
        )
        return SparkTransformResult(
            currencies_count=currencies_count,
            silver_rows=silver_rows,
            gold_daily_rows=gold_daily_rows,
            gold_monthly_rows=gold_monthly_rows,
            shock_days_detected=shock_days_detected,
            silver_path=str(silver_path),
            gold_daily_path=str(gold_daily_path),
            gold_monthly_path=str(gold_monthly_path),
            dim_currencies_path=str(dim_currencies_path),
        )
    finally:
        if owns_spark:
            session.stop()
