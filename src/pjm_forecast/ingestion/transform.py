"""Raw archive (long rows) -> clean hourly table (one row per UTC hour).

Output columns
- period_utc               EIA hourly period label, UTC (tz-aware)
- period_local             same instant in PJM local time (America/New_York, DST-aware)
- demand_mwh, forecast_mwh, net_generation_mwh, total_interchange_mwh
- <column>_flag            ok | imputed_missing | imputed_invalid | missing | invalid
- data_cutoff_utc          latest raw hour used (lineage, logged to MLflow later)

Rules
- impossible values (outside PLAUSIBLE_RANGE) are set to NaN and flagged
- short gaps (<= max_gap_hours) are filled by linear interpolation and flagged
- longer gaps stay NaN so models/feature code must decide explicitly
Working in UTC avoids the DST problem (no repeated or missing local hours);
local time is only added as a column for calendar features.
"""
from __future__ import annotations

import pandas as pd

from .config import PLAUSIBLE_RANGE, SERIES_TYPES, Settings, parse_hour

LOCAL_TZ = "America/New_York"


def build_clean(raw: pd.DataFrame, settings: Settings, max_gap_hours: int = 3) -> pd.DataFrame:
    """Pivot, range-check and gap-fill the raw rows."""
    if raw.empty:
        raise ValueError("raw archive is empty - run `backfill` first")

    # If a row was ever stored twice, keep the most recently ingested version
    raw = raw.sort_values("ingested_at_utc").drop_duplicates(["period", "type"], keep="last")
    wide = raw.pivot(index="period", columns="type", values="value")

    # Complete hourly index from the configured start to the latest hour seen
    start = max(parse_hour(settings.start), wide.index.min())
    index = pd.date_range(start, wide.index.max(), freq="h", tz="UTC", name="period_utc")
    wide = wide.reindex(index)

    out = pd.DataFrame(index=index)
    for t, col in SERIES_TYPES.items():
        if t not in settings.types:
            continue
        s = wide[t] if t in wide.columns else pd.Series(index=index, dtype="float64")
        lo, hi = PLAUSIBLE_RANGE[t]
        invalid = s.notna() & ((s < lo) | (s > hi))
        missing = s.isna()
        s = s.mask(invalid)  # impossible -> NaN

        # Interpolate only gaps of at most max_gap_hours consecutive hours
        is_nan = s.isna()
        run_id = (~is_nan).cumsum()                        # same id for each NaN run
        run_len = is_nan.groupby(run_id).transform("sum")  # length of the run each NaN belongs to
        fillable = is_nan & (run_len <= max_gap_hours)
        filled = s.interpolate(method="time", limit_area="inside")
        s = s.where(~fillable, filled)

        flag = pd.Series("ok", index=index, dtype="object")
        flag[missing & s.notna()] = "imputed_missing"
        flag[invalid & s.notna()] = "imputed_invalid"
        flag[missing & s.isna()] = "missing"
        flag[invalid & s.isna()] = "invalid"

        out[col] = s.astype("float64")
        out[f"{col}_flag"] = flag.astype("category")

    out.insert(0, "period_local", out.index.tz_convert(LOCAL_TZ))
    out["data_cutoff_utc"] = raw["period"].max()
    return out.reset_index()


def save_clean(df: pd.DataFrame, settings: Settings) -> None:
    settings.clean_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(settings.clean_path, index=False)


def clean_summary(df: pd.DataFrame) -> dict:
    """Counts of each flag per column - printed by the CLI and stored with the report."""
    summary = {"hours": int(len(df)), "first": df["period_utc"].min().isoformat(), "last": df["period_utc"].max().isoformat()}
    for col in [c for c in df.columns if c.endswith("_flag")]:
        summary[col] = {str(k): int(v) for k, v in df[col].value_counts().items() if v}
    return summary
