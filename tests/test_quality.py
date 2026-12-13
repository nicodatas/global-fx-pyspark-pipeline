from datetime import date
import pandas as pd
import pytest

from fx_pipeline.quality import DataQualityError, validate_gold_and_silver_frames


def _sample_frames() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    dim = pd.DataFrame(
        {"currency_code": ["EUR"], "currency_name": ["Euro"], "region": ["Europe"], "is_g10": [True]}
    )
    silver = pd.DataFrame(
        {
            "rate_date": [date(2025, 1, 2)],
            "base_currency": ["USD"],
            "currency_code": ["EUR"],
            "rate": [0.95],
            "rate_year": [2025],
        }
    )
    daily = pd.DataFrame(
        {
            "rate_date": [date(2025, 1, 2)],
            "base_currency": ["USD"],
            "currency_code": ["EUR"],
            "rate": [0.95],
            "prev_rate": [None],
            "daily_return_pct": [None],
            "ma_7d": [0.95],
            "ma_30d": [0.95],
            "volatility_30d_pct": [None],
            "rolling_52w_high": [0.95],
            "rolling_52w_low": [0.95],
            "z_score_30d": [None],
            "is_shock_day": [False],
            "rate_year": [2025],
        }
    )
    monthly = pd.DataFrame(
        {
            "month_start": [date(2025, 1, 1)],
            "base_currency": ["USD"],
            "currency_code": ["EUR"],
            "region": ["Europe"],
            "trading_days": [1],
            "open_rate": [0.95],
            "close_rate": [0.95],
            "avg_rate": [0.95],
            "min_rate": [0.95],
            "max_rate": [0.95],
            "monthly_return_pct": [0.0],
            "avg_volatility_30d_pct": [None],
            "shock_days_count": [0],
        }
    )
    return dim, silver, daily, monthly


def test_quality_gate_passes_on_valid_frames() -> None:
    dim, silver, daily, monthly = _sample_frames()
    report = validate_gold_and_silver_frames(dim, silver, daily, monthly)
    assert report.passed is True
    assert report.checks_passed >= 14
    assert report.gold_daily_rows == 1


def test_quality_gate_rejects_negative_rate_and_orphan_currency() -> None:
    dim, silver, daily, monthly = _sample_frames()
    bad_daily = daily.copy()
    bad_daily.loc[0, "rate"] = -0.5
    with pytest.raises(DataQualityError, match="non-positive"):
        validate_gold_and_silver_frames(dim, silver, bad_daily, monthly)

    orphan_daily = daily.copy()
    orphan_daily.loc[0, "currency_code"] = "XYZ"
    with pytest.raises(DataQualityError, match="Orphan currency"):
        validate_gold_and_silver_frames(dim, silver, orphan_daily, monthly)
