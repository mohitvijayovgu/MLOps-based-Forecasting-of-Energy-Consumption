"""Settings for the ingestion pipeline.

All values come from environment variables (or a local `.env` file), so the
API key never lives in the code or in git. In GitHub Actions the key is a
repository secret exposed as EIA_API_KEY.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

try:  # python-dotenv is optional at runtime: plain env vars also work
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass

# EIA-930 series types we collect for one balancing authority
SERIES_TYPES = {
    "D": "demand_mwh",                 # actual demand (target variable)
    "DF": "forecast_mwh",              # PJM's own day-ahead demand forecast (benchmark)
    "NG": "net_generation_mwh",        # net generation
    "TI": "total_interchange_mwh",     # net imports/exports (can be negative)
}

# Plausible value ranges per type in MWh per hour, used by validation and cleaning.
# PJM's all-time peak load is ~165 GW, so anything above 250,000 MWh is a data error
# (the M1 API check found values like 2.1 billion MWh). Interchange can be negative.
PLAUSIBLE_RANGE = {
    "D": (20_000, 250_000),
    "DF": (20_000, 250_000),
    "NG": (0, 250_000),
    "TI": (-60_000, 60_000),
}


def parse_hour(text: str):
    """Parse 'YYYY-MM-DDTHH' (API format) or any ISO date into a UTC pandas Timestamp."""
    import pandas as pd  # local import keeps config importable without pandas

    try:
        return pd.to_datetime(text, format="%Y-%m-%dT%H", utc=True)
    except (ValueError, TypeError):
        ts = pd.Timestamp(text)
        return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def _env(name: str, default: str) -> str:
    """Read an env var, treating empty strings as 'not set'."""
    value = os.environ.get(name, "").strip()
    return value or default


@dataclass(frozen=True)
class Settings:
    """Immutable bundle of all ingestion settings."""

    api_key: str = field(default_factory=lambda: _env("EIA_API_KEY", "DEMO_KEY"))
    base_url: str = "https://api.eia.gov/v2/electricity/rto/region-data/data/"
    respondent: str = field(default_factory=lambda: _env("EIA_RESPONDENT", "PJM"))
    types: tuple[str, ...] = tuple(SERIES_TYPES)
    start: str = field(default_factory=lambda: _env("EIA_START", "2019-01-01T00"))  # first hour (UTC)
    page_size: int = 5000            # API maximum rows per request
    lookback_days: int = field(default_factory=lambda: int(_env("EIA_LOOKBACK_DAYS", "7")))  # EIA revises recent hours
    timeout_s: int = 60              # per HTTP request
    max_retries: int = 6             # attempts per request before giving up
    backoff_base_s: float = 5.0      # first wait; doubles each retry (5, 10, 20, ...)
    backoff_cap_s: float = 300.0     # never wait longer than 5 minutes
    pause_between_requests_s: float = 1.0  # be polite to the API during backfills
    data_dir: Path = field(default_factory=lambda: Path(_env("PJM_DATA_DIR", "data")))

    # Derived folders ------------------------------------------------------
    @property
    def raw_dir(self) -> Path:
        """Raw archive: data/raw/eia930/respondent=PJM/year=YYYY/month=MM.parquet"""
        return self.data_dir / "raw" / "eia930" / f"respondent={self.respondent}"

    @property
    def clean_path(self) -> Path:
        """Clean hourly table consumed by feature engineering."""
        return self.data_dir / "clean" / f"{self.respondent.lower()}_hourly.parquet"

    @property
    def report_dir(self) -> Path:
        """Validation reports (JSON), one per run."""
        return self.data_dir / "reports"

    @property
    def state_path(self) -> Path:
        """Checkpoint file so an interrupted backfill resumes where it stopped."""
        return self.raw_dir / "_state.json"

    @property
    def using_demo_key(self) -> bool:
        return self.api_key == "DEMO_KEY"
