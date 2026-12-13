import json
from pathlib import Path
from typing import Any

from fx_pipeline.config import load_config
from fx_pipeline.extract import extract_fx_bronze


class _FakeResponse:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, Any]:
        return self._payload


class _FakeSession:
    def __init__(self, responses: dict[str, dict[str, Any]]) -> None:
        self.responses = responses
        self.calls: list[str] = []

    def get(self, url: str, params: dict[str, Any] | None = None, timeout: object = None) -> _FakeResponse:
        self.calls.append(url)
        for suffix, payload in self.responses.items():
            if url.endswith(suffix):
                return _FakeResponse(payload)
        raise AssertionError(f"Unexpected URL requested: {url}")


def test_extract_chunks_by_year_skips_unchanged_and_merges_incremental(tmp_path: Path) -> None:
    responses = {
        "/currencies": {"EUR": "Euro", "BRL": "Brazilian Real", "USD": "United States Dollar"},
        "/2024-12-30..2024-12-31": {
            "base": "USD",
            "rates": {
                "2024-12-30": {"EUR": 0.96, "BRL": 6.18},
                "2024-12-31": {"EUR": 0.962, "BRL": 6.19},
            },
        },
        "/2025-01-01..2025-01-03": {
            "base": "USD",
            "rates": {
                "2025-01-02": {"EUR": 0.968, "BRL": 6.22},
                "2025-01-03": {"EUR": 0.971, "BRL": 6.16},
            },
        },
    }
    session = _FakeSession(responses)
    cfg = load_config(start_date="2024-12-30", end_date="2025-01-03", data_dir=tmp_path)

    first = extract_fx_bronze(cfg, session=session)
    assert first.years_requested == [2024, 2025]
    assert first.files_written == 3  # currencies + 2024 + 2025
    assert first.files_skipped == 0
    assert first.total_observations == 8
    assert first.last_ingested_date == "2025-01-03"

    # Re-running same range skips unchanged SHA-256 JSON files
    second = extract_fx_bronze(cfg, session=session)
    assert second.files_written == 0
    assert second.files_skipped == 3

    # Incremental run starts from watermark - 3 days (2024-12-31) and merges new 2025 day without dropping Jan 2
    inc_responses = {
        "/currencies": {"EUR": "Euro", "BRL": "Brazilian Real", "USD": "United States Dollar"},
        "/2024-12-31..2024-12-31": {
            "base": "USD",
            "rates": {"2024-12-31": {"EUR": 0.962, "BRL": 6.19}},
        },
        "/2025-01-01..2025-01-06": {
            "base": "USD",
            "rates": {"2025-01-06": {"EUR": 0.965, "BRL": 6.10}},
        },
    }
    inc_cfg = load_config(start_date="2024-12-30", end_date="2025-01-06", data_dir=tmp_path)
    inc = extract_fx_bronze(inc_cfg, incremental=True, session=_FakeSession(inc_responses))
    assert inc.effective_start_date == "2024-12-31"
    assert inc.last_ingested_date == "2025-01-06"

    saved_2025 = json.loads(
        (tmp_path / "bronze" / "fx_rates" / "year=2025" / "fx_rates.json").read_text(encoding="utf-8")
    )
    assert sorted(saved_2025["rates"].keys()) == ["2025-01-02", "2025-01-03", "2025-01-06"]
