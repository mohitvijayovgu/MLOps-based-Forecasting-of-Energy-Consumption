"""Ingestion entry points. Plain functions, so the orchestrator (Prefect) can wrap
each one as a task and the CLI can call them directly.

backfill(): one-time load from EIA_START to now, month by month, resumable
update():   hourly job - re-fetch the months inside the look-back window
            (EIA revises recent hours, so we overwrite them instead of appending)
clean():    rebuild the clean hourly table from the raw archive
check():    validate the raw archive and save a JSON report
run_hourly(): update -> check -> clean, the job the orchestrator schedules
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timezone

import pandas as pd

from .config import Settings, parse_hour
from .eia_client import EIAClient
from .storage import MonthWindow, RawStore, month_windows, rows_to_frame
from .transform import build_clean, clean_summary, save_clean
from .validate import ValidationReport, save_report, validate

log = logging.getLogger(__name__)


def _now_hour() -> pd.Timestamp:
    return pd.Timestamp.now(tz="UTC").floor("h")


def _fetch_month(m: MonthWindow, start: pd.Timestamp, end: pd.Timestamp,
                 client: EIAClient, store: RawStore) -> int:
    """Download one month (clipped to [start, end]) and overwrite its Parquet file."""
    a = max(m.first_hour, start).strftime("%Y-%m-%dT%H")
    b = min(m.last_hour, end).strftime("%Y-%m-%dT%H")
    rows = client.fetch(a, b)
    df = rows_to_frame(rows)
    # same hour/type delivered twice inside one response: keep one
    df = df.drop_duplicates(["period", "type"], keep="last")
    if df.empty:
        log.warning("month %s returned no rows", m.key)
        return 0
    path = store.write_month(m, df)
    log.info("month %s: %5d rows -> %s", m.key, len(df), path)
    return len(df)


def _record_run(store: RawStore, state: dict, kind: str, months: list[str], rows: int,
                requests_made: int, started: float) -> dict:
    raw_last = state.get("last_period_utc")
    state.setdefault("runs", []).append({
        "kind": kind,
        "finished_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "months": months,
        "rows": rows,
        "requests": requests_made,
        "seconds": round(time.time() - started, 1),
        "last_period_utc": raw_last,
    })
    state["runs"] = state["runs"][-50:]  # keep the file small
    store.save_state(state)
    return state["runs"][-1]


def backfill(settings: Settings, client: EIAClient | None = None, force: bool = False,
             end: pd.Timestamp | None = None, max_months: int | None = None) -> dict:
    """Load history month by month. Safe to stop and re-run: finished months are skipped.

    force=True re-downloads every month. max_months limits one call (useful with DEMO_KEY).
    """
    started = time.time()
    client = client or EIAClient(settings)
    store = RawStore(settings)
    state = store.load_state()
    start = parse_hour(settings.start)
    end = end or _now_hour()
    settled_before = end - pd.Timedelta(days=settings.lookback_days)  # older months won't change any more

    done = set(state.get("completed_months", []))
    todo = [m for m in month_windows(start, end) if force or m.key not in done]
    if max_months is not None:
        todo = todo[:max_months]
    log.info("backfill: %d month(s) to fetch (%d already complete)", len(todo), len(done))

    total_rows, fetched = 0, []
    for m in todo:
        n = _fetch_month(m, start, end, client, store)
        total_rows += n
        fetched.append(m.key)
        if n and m.last_hour < settled_before:
            done.add(m.key)  # checkpoint: never fetch this month again unless forced
        state["completed_months"] = sorted(done)
        last = store.read_month_last_period(m) if n else None
        if last and (state.get("last_period_utc") is None or last > state["last_period_utc"]):
            state["last_period_utc"] = last
        store.save_state(state)  # after every month, so a crash loses at most one month
    return _record_run(store, state, "backfill", fetched, total_rows, client.request_count, started)


def update(settings: Settings, client: EIAClient | None = None, end: pd.Timestamp | None = None) -> dict:
    """Re-fetch every month that overlaps the look-back window (default 7 days)."""
    started = time.time()
    client = client or EIAClient(settings)
    store = RawStore(settings)
    state = store.load_state()
    end = end or _now_hour()
    start = max(parse_hour(settings.start), end - pd.Timedelta(days=settings.lookback_days))

    total_rows, fetched = 0, []
    for m in month_windows(start, end):
        # fetch the whole month (still one request) so the month file stays complete
        n = _fetch_month(m, parse_hour(settings.start), end, client, store)
        total_rows += n
        fetched.append(m.key)
        last = store.read_month_last_period(m) if n else None
        if last and (state.get("last_period_utc") is None or last > state["last_period_utc"]):
            state["last_period_utc"] = last
    return _record_run(store, state, "update", fetched, total_rows, client.request_count, started)


def check(settings: Settings, now: pd.Timestamp | None = None) -> tuple[ValidationReport, str]:
    """Validate the whole raw archive and save the report."""
    raw = RawStore(settings).read_all()
    report = validate(raw, settings, now=now)
    path = save_report(report, settings)
    return report, str(path)


def clean(settings: Settings) -> dict:
    """Rebuild the clean hourly table from the raw archive."""
    raw = RawStore(settings).read_all()
    df = build_clean(raw, settings)
    save_clean(df, settings)
    summary = clean_summary(df)
    summary["path"] = str(settings.clean_path)
    return summary


def run_hourly(settings: Settings, client: EIAClient | None = None) -> dict:
    """The scheduled job: update -> validate -> clean. Raises if validation fails hard."""
    upd = update(settings, client)
    report, report_path = check(settings)
    if report.status == "fail":
        raise RuntimeError(f"validation failed, clean table NOT rebuilt - see {report_path}")
    cln = clean(settings)
    return {"update": upd, "validation": report.status, "report": report_path, "clean": cln}
