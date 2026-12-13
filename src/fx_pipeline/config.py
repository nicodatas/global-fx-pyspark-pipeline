"""Configuration loader for the Global FX PySpark & PostgreSQL pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import os
from pathlib import Path


@dataclass(frozen=True)
class PipelineConfig:
    api_base_url: str
    base_currency: str
    start_date: date
    end_date: date
    data_dir: Path
    postgres_dsn: str | None


def load_config(
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    base_currency: str | None = None,
    data_dir: str | Path | None = None,
    postgres_dsn: str | None = None,
) -> PipelineConfig:
    """Load and validate pipeline configuration from CLI arguments or environment variables."""
    api_url = os.getenv("FX_API_BASE_URL", "https://api.frankfurter.dev/v1").strip().rstrip("/")
    resolved_base = (base_currency or os.getenv("FX_BASE_CURRENCY", "USD")).strip().upper()
    if len(resolved_base) != 3 or not resolved_base.isalpha():
        raise ValueError(f"Invalid ISO-4217 base currency: {resolved_base!r}")

    resolved_start = date.fromisoformat(
        (start_date or os.getenv("FX_START_DATE", "2000-01-01")).strip()
    )
    resolved_end = (
        date.fromisoformat(end_date.strip())
        if end_date
        else date.fromisoformat(os.getenv("FX_END_DATE", date.today().isoformat()).strip())
    )
    if resolved_start > resolved_end:
        raise ValueError(
            f"start_date ({resolved_start}) cannot be after end_date ({resolved_end})."
        )

    resolved_data_dir = Path(data_dir or os.getenv("DATA_DIR", "data"))
    resolved_dsn = (
        postgres_dsn if postgres_dsn is not None else os.getenv("POSTGRES_DSN", "")
    ).strip() or None

    return PipelineConfig(
        api_base_url=api_url,
        base_currency=resolved_base,
        start_date=resolved_start,
        end_date=resolved_end,
        data_dir=resolved_data_dir,
        postgres_dsn=resolved_dsn,
    )
