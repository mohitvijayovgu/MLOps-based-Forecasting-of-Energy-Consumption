"""Raw archive on disk + checkpoint state.

Layout (Hive-style partitions so Spark/DuckDB/pandas can read it as one dataset):

    data/raw/eia930/respondent=PJM/year=2019/month=01.parquet
    data/raw/eia930/respondent=PJM/_state.json

One file per calendar month (UTC). Writing a month always replaces the whole
file, so re-running any month is safe (idempotent) and picks up EIA revisions.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from .config import Settings

RAW_COLUMNS = ["period", "respondent", "type", "value", "value_raw", "value_units", "ingested_at_utc", "source"]


@dataclass(frozen=True)
class MonthWindow:
    """One calendar month in UTC, expressed in the API's hour format."""

    year: int
    month: int

    @property
    def key(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    @property
    def first_hour(self) -> pd.Timestamp:
        return pd.Timestamp(year=self.year, month=self.month, day=1, tz="UTC")

    @property
    def last_hour(self) -> pd.Timestamp:
        return self.first_hour + pd.offsets.MonthBegin(1) - pd.Timedelta(hours=1)

    @property
    def api_start(self) -> str:
        return self.first_hour.strftime("%Y-%m-%dT%H")

    @property
    def api_end(self) -> str:
        return self.last_hour.strftime("%Y-%m-%dT%H")


def month_windows(start: pd.Timestamp, end: pd.Timestamp) -> list[MonthWindow]:
    """All months touching [start, end] (both UTC timestamps), in order."""
    months = pd.period_range(start.tz_convert(None).to_period("M"), end.tz_convert(None).to_period("M"), freq="M")
    return [MonthWindow(p.year, p.month) for p in months]


def rows_to_frame(rows: list[dict], ingested_at: datetime | None = None) -> pd.DataFrame:
    """Turn API rows into the raw archive schema (no cleaning, values kept as delivered)."""
    ingested_at = ingested_at or datetime.now(timezone.utc)
    if not rows:
        return pd.DataFrame(columns=RAW_COLUMNS)
    df = pd.DataFrame(rows)
    out = pd.DataFrame(
        {
            # EIA hourly periods are UTC strings like "2019-01-01T05"
            "period": pd.to_datetime(df["period"], format="%Y-%m-%dT%H", utc=True),
            "respondent": df["respondent"].astype(str),
            "type": df["type"].astype(str),
            # value can arrive as str, number or null -> numeric, bad strings become NaN
            "value": pd.to_numeric(df["value"], errors="coerce").astype("float64"),
            # keep the original text too, so nothing is lost in the raw layer
            "value_raw": df["value"].astype("string"),
            "value_units": df.get("value-units", pd.Series(["megawatthours"] * len(df))).astype(str),
            "ingested_at_utc": pd.Timestamp(ingested_at),
            "source": "eia-api-v2/electricity/rto/region-data",
        }
    )
    return out[RAW_COLUMNS].sort_values(["period", "type"]).reset_index(drop=True)


class RawStore:
    """Read/write monthly raw Parquet files and the checkpoint state."""

    def __init__(self, settings: Settings) -> None:
        self.s = settings

    # ---- month files ---------------------------------------------------
    def month_path(self, m: MonthWindow) -> Path:
        return self.s.raw_dir / f"year={m.year:04d}" / f"month={m.month:02d}.parquet"

    def write_month(self, m: MonthWindow, df: pd.DataFrame) -> Path:
        """Atomic write: write to a temp file, then rename over the old file."""
        path = self.month_path(m)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".parquet.tmp")
        df.to_parquet(tmp, index=False)
        os.replace(tmp, path)
        return path

    def read_month_last_period(self, m: MonthWindow) -> str | None:
        """Latest hour with a demand ('D') value in one month file, as ISO text."""
        path = self.month_path(m)
        if not path.exists():
            return None
        df = pd.read_parquet(path, columns=["period", "type", "value"])
        d = df[(df["type"] == "D") & df["value"].notna()]
        return d["period"].max().isoformat() if not d.empty else None

    def read_all(self) -> pd.DataFrame:
        """Load the whole raw archive as one DataFrame (small: ~300k rows for 2019-today)."""
        files = sorted(self.s.raw_dir.glob("year=*/month=*.parquet"))
        if not files:
            return pd.DataFrame(columns=RAW_COLUMNS)
        df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
        return df.sort_values(["period", "type"]).reset_index(drop=True)

    # ---- checkpoint ----------------------------------------------------
    def load_state(self) -> dict:
        if self.s.state_path.exists():
            return json.loads(self.s.state_path.read_text())
        return {"completed_months": [], "last_period_utc": None, "runs": []}

    def save_state(self, state: dict) -> None:
        self.s.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.s.state_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(state, indent=2, sort_keys=True))
        os.replace(tmp, self.s.state_path)
