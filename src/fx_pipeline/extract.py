"""Frankfurter ECB REST API extractor with retries, yearly chunking, SHA-256 skip, and watermarks."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from fx_pipeline.config import PipelineConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ExtractionSummary:
    base_currency: str
    effective_start_date: str
    end_date: str
    incremental: bool
    years_requested: list[int]
    files_written: int
    files_skipped: int
    total_observations: int
    currencies_count: int
    last_ingested_date: str
    manifest_path: str


def build_http_session(total_retries: int = 4, backoff_factor: float = 0.8) -> requests.Session:
    """Create a requests Session configured with exponential backoff retries on transient HTTP errors."""
    session = requests.Session()
    retry = Retry(
        total=total_retries,
        connect=total_retries,
        read=total_retries,
        status=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "global-fx-pyspark-pipeline/0.1.0"})
    return session


def _atomic_write_json(path: Path, payload: dict[str, Any], force: bool = False) -> tuple[str, str]:
    """Write canonical JSON atomically, skipping unchanged content via SHA-256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8")
    checksum = hashlib.sha256(serialized).hexdigest()

    if not force and path.exists():
        existing_hash = hashlib.sha256(path.read_bytes()).hexdigest()
        if existing_hash == checksum:
            return "skipped_unchanged", checksum

    tmp_path = path.parent / f".{path.name}.tmp"
    tmp_path.write_bytes(serialized)
    os.replace(tmp_path, path)
    return "written", checksum


def _iter_year_ranges(start: date, end: date) -> list[tuple[int, date, date]]:
    ranges: list[tuple[int, date, date]] = []
    for year in range(start.year, end.year + 1):
        chunk_start = max(start, date(year, 1, 1))
        chunk_end = min(end, date(year, 12, 31))
        ranges.append((year, chunk_start, chunk_end))
    return ranges


def _load_watermark(state_path: Path) -> date | None:
    if not state_path.exists():
        return None
    data = json.loads(state_path.read_text(encoding="utf-8"))
    raw_date = data.get("last_ingested_date")
    return date.fromisoformat(raw_date) if raw_date else None


def extract_fx_bronze(
    config: PipelineConfig,
    *,
    incremental: bool = False,
    lookback_days: int = 3,
    force: bool = False,
    session: requests.Session | None = None,
) -> ExtractionSummary:
    """Extract official FX rates and currency metadata from Frankfurter API into Bronze JSON partitions."""
    http = session or build_http_session()
    bronze_root = config.data_dir / "bronze"
    state_path = bronze_root / "_state" / "watermark.json"

    effective_start = config.start_date
    if incremental:
        watermark = _load_watermark(state_path)
        if watermark is not None:
            candidate = watermark - timedelta(days=lookback_days)
            effective_start = max(config.start_date, min(candidate, config.end_date))
            logger.info(
                "Incremental extraction active | watermark=%s effective_start=%s",
                watermark.isoformat(),
                effective_start.isoformat(),
            )

    # 1) Extract currency dimension metadata (/currencies)
    currencies_url = f"{config.api_base_url}/currencies"
    logger.info("Fetching currency catalog from %s", currencies_url)
    curr_resp = http.get(currencies_url, timeout=(10, 30))
    curr_resp.raise_for_status()
    currencies_payload: dict[str, str] = curr_resp.json()
    if not isinstance(currencies_payload, dict) or not currencies_payload:
        raise ValueError("Currencies endpoint returned empty or malformed payload")

    curr_path = bronze_root / "currencies" / "currencies.json"
    curr_status, _ = _atomic_write_json(curr_path, currencies_payload, force=force)

    files_written = 1 if curr_status == "written" else 0
    files_skipped = 1 if curr_status == "skipped_unchanged" else 0

    # 2) Extract historical / incremental FX rates chunked by calendar year
    year_ranges = _iter_year_ranges(effective_start, config.end_date)
    years_requested: list[int] = []
    max_observed_date: date | None = None
    total_observations = 0

    for year, chunk_start, chunk_end in year_ranges:
        years_requested.append(year)
        endpoint = f"{config.api_base_url}/{chunk_start.isoformat()}..{chunk_end.isoformat()}"
        logger.info(
            "Fetching FX rates | year=%d range=%s..%s base=%s",
            year,
            chunk_start.isoformat(),
            chunk_end.isoformat(),
            config.base_currency,
        )
        resp = http.get(endpoint, params={"base": config.base_currency}, timeout=(10, 30))
        resp.raise_for_status()
        payload = resp.json()
        rates = payload.get("rates")
        if not isinstance(rates, dict):
            raise ValueError(f"Malformed rates payload for {year}: missing 'rates' dict")

        target_path = bronze_root / "fx_rates" / f"year={year}" / "fx_rates.json"

        # Merge into existing year partition when running incremental updates so prior months stay intact
        merged_rates: dict[str, dict[str, float]] = {}
        if target_path.exists() and incremental:
            existing_doc = json.loads(target_path.read_text(encoding="utf-8"))
            merged_rates.update(existing_doc.get("rates", {}))
        for rate_date_str, daily_map in rates.items():
            parsed_dt = date.fromisoformat(rate_date_str)
            # Keep only dates belonging to this calendar year partition
            if parsed_dt.year == year:
                merged_rates[rate_date_str] = daily_map

        if not merged_rates:
            logger.warning("No trading days returned for year=%d in requested window", year)
            continue

        sorted_dates = sorted(merged_rates.keys())
        latest_in_year = date.fromisoformat(sorted_dates[-1])
        if max_observed_date is None or latest_in_year > max_observed_date:
            max_observed_date = latest_in_year

        year_obs = sum(len(v) for v in merged_rates.values())
        total_observations += year_obs

        partition_doc = {
            "base": config.base_currency,
            "year": year,
            "start_date": sorted_dates[0],
            "end_date": sorted_dates[-1],
            "rates": {d: merged_rates[d] for d in sorted_dates},
        }
        status, _ = _atomic_write_json(target_path, partition_doc, force=force)
        if status == "written":
            files_written += 1
        else:
            files_skipped += 1

    if max_observed_date is None:
        raise ValueError("No FX observations were extracted across the requested date range")

    # 3) Persist incremental watermark and extraction manifest
    watermark_doc = {
        "base_currency": config.base_currency,
        "last_ingested_date": max_observed_date.isoformat(),
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    _atomic_write_json(state_path, watermark_doc, force=True)

    manifest_path = (
        config.data_dir
        / "manifests"
        / f"extract_{config.base_currency}_{config.end_date.isoformat()}.json"
    )
    summary = ExtractionSummary(
        base_currency=config.base_currency,
        effective_start_date=effective_start.isoformat(),
        end_date=config.end_date.isoformat(),
        incremental=incremental,
        years_requested=years_requested,
        files_written=files_written,
        files_skipped=files_skipped,
        total_observations=total_observations,
        currencies_count=len(currencies_payload),
        last_ingested_date=max_observed_date.isoformat(),
        manifest_path=str(manifest_path),
    )
    _atomic_write_json(
        manifest_path,
        {
            "executed_at_utc": datetime.now(timezone.utc).isoformat(),
            **summary.__dict__,
        },
        force=True,
    )
    logger.info(
        "Extraction complete | years=%d observations=%d written=%d skipped=%d watermark=%s",
        len(years_requested),
        total_observations,
        files_written,
        files_skipped,
        max_observed_date.isoformat(),
    )
    return summary
