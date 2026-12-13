from datetime import date, timedelta
from decimal import Decimal

import pytest

from fx_pipeline.spark_transform import (
    CURRENCIES_SCHEMA,
    RAW_FX_SCHEMA,
    build_gold_daily_metrics,
    build_gold_monthly_summary,
    build_silver_fx_rates,
    create_spark_session,
)


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session("GlobalFXPipelineUnitTests")
    yield session
    session.stop()


@pytest.mark.spark
def test_silver_deduplicates_and_filters_non_positive_rates(spark) -> None:
    rows = [
        (date(2025, 1, 2), "USD", "EUR", Decimal("0.950000")),
        (date(2025, 1, 2), "USD", "EUR", Decimal("0.960000")),  # duplicate key
        (date(2025, 1, 3), "USD", "EUR", Decimal("-1.000000")),  # invalid negative
        (date(2025, 1, 3), "USD", "BRL", Decimal("6.100000")),
    ]
    raw_df = spark.createDataFrame(rows, schema=RAW_FX_SCHEMA)
    silver_df = build_silver_fx_rates(raw_df)
    collected = silver_df.orderBy("rate_date", "currency_code").collect()

    assert len(collected) == 2
    assert collected[0]["currency_code"] == "EUR"
    assert collected[0]["rate"] == Decimal("0.960000")
    assert collected[0]["rate_year"] == 2025
    assert collected[1]["currency_code"] == "BRL"


@pytest.mark.spark
def test_gold_window_functions_detect_shock_day_and_monthly_summary(spark) -> None:
    # Build 26 consecutive trading days: 25 steady days alternating tiny +/-0.1% moves, then a massive +15% shock on day 26
    start = date(2025, 1, 1)
    rows = []
    rate = Decimal("5.000000")
    for idx in range(25):
        delta = Decimal("0.005000") if idx % 2 == 0 else Decimal("-0.004000")
        rate = (rate + delta).quantize(Decimal("0.000001"))
        rows.append((start + timedelta(days=idx), "USD", "BRL", rate))

    # Day 26: huge +15% shock day -> |z_score_30d| >> 3.0
    shock_date = start + timedelta(days=25)
    shock_rate = (rate * Decimal("1.15")).quantize(Decimal("0.000001"))
    rows.append((shock_date, "USD", "BRL", shock_rate))

    raw_df = spark.createDataFrame(rows, schema=RAW_FX_SCHEMA)
    dim_df = spark.createDataFrame([("BRL", "Brazilian Real", "LATAM", False)], schema=CURRENCIES_SCHEMA)

    silver_df = build_silver_fx_rates(raw_df)
    daily_df = build_gold_daily_metrics(silver_df)
    monthly_df = build_gold_monthly_summary(daily_df, dim_df)

    daily_rows = daily_df.orderBy("rate_date").collect()
    assert len(daily_rows) == 26
    assert daily_rows[0]["prev_rate"] is None
    assert daily_rows[0]["daily_return_pct"] is None
    assert daily_rows[-1]["is_shock_day"] is True
    assert float(daily_rows[-1]["z_score_30d"]) >= 3.0
    assert float(daily_rows[-1]["daily_return_pct"]) == pytest.approx(15.0, abs=0.05)

    monthly_rows = monthly_df.collect()
    assert len(monthly_rows) == 1
    m = monthly_rows[0]
    assert m["region"] == "LATAM"
    assert m["trading_days"] == 26
    assert m["open_rate"] == daily_rows[0]["rate"]
    assert m["close_rate"] == shock_rate
    assert m["shock_days_count"] == 1
    assert float(m["monthly_return_pct"]) > 14.0
