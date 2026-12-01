"""Command line interface.

Examples
    python -m pjm_forecast.ingestion backfill              # 2019 -> now, resumable
    python -m pjm_forecast.ingestion backfill --max-months 20   # small steps with DEMO_KEY
    python -m pjm_forecast.ingestion update                # re-fetch last 7 days
    python -m pjm_forecast.ingestion validate              # JSON report in data/reports/
    python -m pjm_forecast.ingestion clean                 # data/clean/pjm_hourly.parquet
    python -m pjm_forecast.ingestion hourly                # update + validate + clean
    python -m pjm_forecast.ingestion status                # what is on disk

Exit codes: 0 ok, 1 validation failed / error, 2 bad arguments.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys

from .config import Settings
from .eia_client import EIAError
from .pipeline import backfill, check, clean, run_hourly, update
from .storage import RawStore


def _status(settings: Settings) -> dict:
    """Short overview of the local archive."""
    state = RawStore(settings).load_state()
    files = sorted(settings.raw_dir.glob("year=*/month=*.parquet"))
    return {
        "respondent": settings.respondent,
        "raw_dir": str(settings.raw_dir),
        "month_files": len(files),
        "completed_months": len(state.get("completed_months", [])),
        "last_period_utc": state.get("last_period_utc"),
        "last_run": (state.get("runs") or [None])[-1],
        "clean_table": str(settings.clean_path) if settings.clean_path.exists() else None,
        "api_key": "DEMO_KEY (rate-limited)" if settings.using_demo_key else "own key (from env)",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pjm-ingest", description="EIA-930 ingestion for PJM")
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    sub = parser.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("backfill", help="load history month by month (resumable)")
    b.add_argument("--force", action="store_true", help="re-download months already complete")
    b.add_argument("--max-months", type=int, default=None, help="stop after N months (resume later)")
    sub.add_parser("update", help="re-fetch the look-back window (default 7 days)")
    sub.add_parser("validate", help="run data-quality checks, save JSON report")
    sub.add_parser("clean", help="rebuild the clean hourly table")
    sub.add_parser("hourly", help="update + validate + clean (scheduled job)")
    sub.add_parser("status", help="show what is stored locally")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )
    logging.getLogger("urllib3").setLevel(logging.WARNING)  # urllib3 debug logs would print full URLs incl. key
    settings = Settings()
    if settings.using_demo_key and args.cmd in {"backfill", "update", "hourly"}:
        logging.warning("Using DEMO_KEY - set EIA_API_KEY in .env for reliable runs")

    try:
        if args.cmd == "backfill":
            result = backfill(settings, force=args.force, max_months=args.max_months)
        elif args.cmd == "update":
            result = update(settings)
        elif args.cmd == "validate":
            report, path = check(settings)
            print(report.summary())
            print(f"report: {path}")
            return 1 if report.status == "fail" else 0
        elif args.cmd == "clean":
            result = clean(settings)
        elif args.cmd == "hourly":
            result = run_hourly(settings)
        else:
            result = _status(settings)
    except (EIAError, RuntimeError, ValueError) as exc:
        logging.error("%s", exc)
        return 1
    print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
