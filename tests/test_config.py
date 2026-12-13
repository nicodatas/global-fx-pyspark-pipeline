from datetime import date
from pathlib import Path
import pytest

from fx_pipeline.config import PipelineConfig, load_config


def test_load_config_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FX_BASE_CURRENCY", raising=False)
    monkeypatch.delenv("FX_START_DATE", raising=False)
    monkeypatch.delenv("FX_END_DATE", raising=False)
    monkeypatch.delenv("POSTGRES_DSN", raising=False)

    cfg = load_config(end_date="2026-12-12")
    assert isinstance(cfg, PipelineConfig)
    assert cfg.base_currency == "USD"
    assert cfg.start_date == date(2000, 1, 1)
    assert cfg.end_date == date(2026, 12, 12)
    assert cfg.data_dir == Path("data")
    assert cfg.postgres_dsn is None


def test_load_config_rejects_bad_currency_and_inverted_dates() -> None:
    with pytest.raises(ValueError, match="ISO-4217"):
        load_config(base_currency="US1", end_date="2026-12-12")

    with pytest.raises(ValueError, match="cannot be after"):
        load_config(start_date="2026-12-10", end_date="2026-01-01")
