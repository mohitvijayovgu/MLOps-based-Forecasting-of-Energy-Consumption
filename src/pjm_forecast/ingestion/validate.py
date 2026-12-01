"""Data-quality checks on the raw archive.

Each check returns pass / warn / fail with a count and a few examples.
- fail: the data cannot be used (wrong schema, empty, duplicates, wrong units)
- warn: known, fixable issues (gaps, nulls, impossible values, spikes, stale data)
        -> the clean step handles them and the dashboards/monitoring show them
The report is saved as JSON so the orchestrator, MLflow (as an artifact) and
the system dashboard can all read the same numbers.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from .config import PLAUSIBLE_RANGE, Settings, parse_hour

REQUIRED = {"period", "type", "value", "value_units"}


@dataclass
class Check:
    name: str
    status: str            # "pass" | "warn" | "fail"
    count: int = 0
    detail: str = ""
    examples: list = field(default_factory=list)


@dataclass
class ValidationReport:
    created_at_utc: str
    respondent: str
    status: str
    rows: int
    first_period_utc: str | None
    last_period_utc: str | None
    rows_per_type: dict
    checks: list[Check]

    def to_dict(self) -> dict:
        d = asdict(self)
        d["checks"] = [asdict(c) for c in self.checks]
        return d

    def summary(self) -> str:
        """One line per check, for logs and the CLI."""
        lines = [f"Validation {self.status.upper()} - {self.rows:,} rows, {self.first_period_utc} .. {self.last_period_utc}"]
        for c in self.checks:
            lines.append(f"  [{c.status:4}] {c.name:<22} {c.count:>7,}  {c.detail}")
        return "\n".join(lines)


def _examples(ts: pd.Series, n: int = 5) -> list[str]:
    return [t.isoformat() for t in pd.to_datetime(ts).head(n)]


def validate(df: pd.DataFrame, settings: Settings, now: pd.Timestamp | None = None,
             max_age_hours: int = 6, spike_threshold: float = 0.30) -> ValidationReport:
    """Run all checks on raw long-format rows (period, type, value, ...)."""
    now = now or pd.Timestamp.now(tz="UTC")
    checks: list[Check] = []

    # 1. schema -----------------------------------------------------------
    missing_cols = REQUIRED - set(df.columns)
    checks.append(Check("schema", "fail" if missing_cols else "pass", len(missing_cols),
                        f"missing columns: {sorted(missing_cols)}" if missing_cols else "all required columns present"))
    if missing_cols or df.empty:
        if not missing_cols:
            checks.append(Check("non_empty", "fail", 0, "no rows in the archive"))
        return _finish(df, settings, checks, now)

    # 2. units --------------------------------------------------------------
    bad_units = df.loc[df["value_units"].str.lower() != "megawatthours", "value_units"]
    checks.append(Check("units", "fail" if len(bad_units) else "pass", len(bad_units),
                        "all values in megawatthours" if bad_units.empty else f"unexpected: {bad_units.unique()[:3].tolist()}"))

    # 3. duplicate (period, type) keys --------------------------------------
    dup = df[df.duplicated(["period", "type"], keep=False)]
    checks.append(Check("duplicates", "fail" if len(dup) else "pass", len(dup),
                        "each (hour, type) appears once" if dup.empty else "same hour delivered twice",
                        _examples(dup["period"])))

    # Per-type checks --------------------------------------------------------
    start = parse_hour(settings.start)
    for t in settings.types:
        s = df.loc[df["type"] == t].set_index("period")["value"].sort_index()
        if s.empty:
            checks.append(Check(f"missing_type_{t}", "fail", 0, f"no rows for type {t}"))
            continue
        # 4. missing hours (gaps in the hourly index)
        expected = pd.date_range(max(start, s.index.min()), s.index.max(), freq="h", tz="UTC")
        gaps = expected.difference(s.index)
        checks.append(Check(f"missing_hours_{t}", "warn" if len(gaps) else "pass", len(gaps),
                            "hours with no row", _examples(pd.Series(gaps))))
        # 5. nulls (row exists but value empty/non-numeric)
        nulls = s[s.isna()]
        checks.append(Check(f"null_values_{t}", "warn" if len(nulls) else "pass", len(nulls),
                            "rows with empty value", _examples(pd.Series(nulls.index))))
        # 6. impossible values
        lo, hi = PLAUSIBLE_RANGE[t]
        bad = s[(s < lo) | (s > hi)]
        checks.append(Check(f"out_of_range_{t}", "warn" if len(bad) else "pass", len(bad),
                            f"outside [{lo:,}, {hi:,}] MWh",
                            [f"{i.isoformat()}={v:,.0f}" for i, v in bad.head(5).items()]))

    # 7. sudden jumps in demand (after removing impossible values) ----------
    d = df.loc[df["type"] == "D"].set_index("period")["value"].sort_index()
    d = d[~d.index.duplicated(keep="last")]  # duplicates are reported above; avoid double counting here
    lo, hi = PLAUSIBLE_RANGE["D"]
    d = d.where((d >= lo) & (d <= hi)).asfreq("h")
    jump = d.pct_change(fill_method=None).abs()
    spikes = jump[jump > spike_threshold]
    checks.append(Check("demand_spikes", "warn" if len(spikes) else "pass", len(spikes),
                        f"hour-on-hour change > {spike_threshold:.0%}", _examples(pd.Series(spikes.index))))

    # 8. freshness -------------------------------------------------------------
    last_d = d.last_valid_index()
    age_h = (now - last_d) / pd.Timedelta(hours=1) if last_d is not None else float("inf")
    checks.append(Check("freshness", "warn" if age_h > max_age_hours else "pass", int(age_h) if age_h != float("inf") else -1,
                        f"latest demand hour is {age_h:.1f} h old (limit {max_age_hours} h)"))

    return _finish(df, settings, checks, now)


def _finish(df: pd.DataFrame, settings: Settings, checks: list[Check], now: pd.Timestamp) -> ValidationReport:
    statuses = {c.status for c in checks}
    status = "fail" if "fail" in statuses else "warn" if "warn" in statuses else "pass"
    has_period = "period" in df.columns and not df.empty
    return ValidationReport(
        created_at_utc=now.isoformat(),
        respondent=settings.respondent,
        status=status,
        rows=int(len(df)),
        first_period_utc=df["period"].min().isoformat() if has_period else None,
        last_period_utc=df["period"].max().isoformat() if has_period else None,
        rows_per_type={str(k): int(v) for k, v in df["type"].value_counts().sort_index().items()} if "type" in df.columns else {},
        checks=checks,
    )


def save_report(report: ValidationReport, settings: Settings) -> Path:
    """Write the report twice: a timestamped copy (history) and latest.json."""
    settings.report_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = settings.report_dir / f"validation_{stamp}.json"
    text = json.dumps(report.to_dict(), indent=2)
    path.write_text(text)
    (settings.report_dir / "validation_latest.json").write_text(text)
    return path
