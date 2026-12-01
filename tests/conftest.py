"""Shared test helpers: settings in a temp folder and a fake API that needs no network."""
from __future__ import annotations

import math

import pandas as pd
import pytest

from pjm_forecast.ingestion.config import Settings


@pytest.fixture
def settings(tmp_path) -> Settings:
    """Settings pointing at a temp data folder, fast retries, fixed start."""
    return Settings(
        api_key="SECRET-TEST-KEY",
        start="2024-01-01T00",
        data_dir=tmp_path / "data",
        backoff_base_s=0.01,
        pause_between_requests_s=0,
        max_retries=3,
        lookback_days=7,
    )


def synthetic_rows(start: str, end: str, types=("D", "DF", "NG", "TI"), bump: float = 0.0) -> list[dict]:
    """API-shaped rows with a daily demand cycle; `bump` simulates an EIA revision."""
    hours = pd.date_range(pd.to_datetime(start, format="%Y-%m-%dT%H"), pd.to_datetime(end, format="%Y-%m-%dT%H"), freq="h")
    base = {"D": 90_000, "DF": 91_000, "NG": 95_000, "TI": -5_000}
    rows = []
    for h in hours:
        cycle = 15_000 * math.sin(2 * math.pi * h.hour / 24)
        for t in types:
            value = base[t] + (cycle if t in ("D", "DF", "NG") else 0) + bump
            rows.append({
                "period": h.strftime("%Y-%m-%dT%H"), "respondent": "PJM", "respondent-name": "PJM Interconnection, LLC",
                "type": t, "type-name": t, "value": str(int(value)), "value-units": "megawatthours",
            })
    return rows


class FakeClient:
    """Stands in for EIAClient in pipeline tests; records every window asked for."""

    def __init__(self, bump: float = 0.0):
        self.calls: list[tuple[str, str]] = []
        self.request_count = 0
        self.bump = bump

    def fetch(self, start: str, end: str) -> list[dict]:
        self.calls.append((start, end))
        self.request_count += 1
        return synthetic_rows(start, end, bump=self.bump)
