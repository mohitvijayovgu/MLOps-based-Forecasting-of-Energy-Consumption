"""Backfill / update / hourly run with a fake API client (no network)."""
import json

import pandas as pd

from pjm_forecast.ingestion import pipeline
from pjm_forecast.ingestion.cli import main
from pjm_forecast.ingestion.storage import RawStore

from conftest import FakeClient

END = pd.Timestamp("2024-03-20T10", tz="UTC")


def test_backfill_writes_one_file_per_month(settings):
    client = FakeClient()
    run = pipeline.backfill(settings, client=client, end=END)
    files = sorted(p.relative_to(settings.raw_dir).as_posix() for p in settings.raw_dir.glob("year=*/month=*.parquet"))
    assert files == ["year=2024/month=01.parquet", "year=2024/month=02.parquet", "year=2024/month=03.parquet"]
    assert run["months"] == ["2024-01", "2024-02", "2024-03"]
    # last call is clipped to the end hour, not the end of March
    assert client.calls[-1] == ("2024-03-01T00", "2024-03-20T10")
    raw = RawStore(settings).read_all()
    assert raw["period"].max() == END and len(raw) == raw[["period", "type"]].drop_duplicates().shape[0]


def test_backfill_resumes_and_skips_settled_months(settings):
    pipeline.backfill(settings, client=FakeClient(), end=END, max_months=1)  # stops after January
    state = RawStore(settings).load_state()
    assert state["completed_months"] == ["2024-01"]
    client = FakeClient()
    pipeline.backfill(settings, client=client, end=END)
    assert [c[0][:7] for c in client.calls] == ["2024-02", "2024-03"]     # January not fetched again
    # March is inside the 7-day look-back window -> not marked complete
    assert RawStore(settings).load_state()["completed_months"] == ["2024-01", "2024-02"]


def test_update_overwrites_revised_hours(settings):
    pipeline.backfill(settings, client=FakeClient(), end=END)
    before = RawStore(settings).read_all().set_index(["period", "type"])["value"]
    revised = FakeClient(bump=111)                                        # EIA "revises" every value by +111
    pipeline.update(settings, client=revised, end=END)
    assert [c[0][:7] for c in revised.calls] == ["2024-03"]               # only the look-back month
    after = RawStore(settings).read_all().set_index(["period", "type"])["value"]
    diff = (after - before).reset_index()
    in_march = diff["period"] >= pd.Timestamp("2024-03-01", tz="UTC")
    assert (diff.loc[in_march, "value"] == 111).all()                     # new values stored
    assert (diff.loc[~in_march, "value"] == 0).all()                      # older months untouched
    assert len(after) == len(before)                                      # overwritten, not appended


def test_update_crossing_month_boundary(settings):
    end = pd.Timestamp("2024-03-03T00", tz="UTC")
    client = FakeClient()
    pipeline.update(settings, client=client, end=end)
    assert [c[0][:7] for c in client.calls] == ["2024-02", "2024-03"]


def test_run_hourly_produces_clean_table_and_report(settings, monkeypatch):
    monkeypatch.setattr(pipeline, "_now_hour", lambda: END)
    pipeline.backfill(settings, client=FakeClient(), end=END)
    monkeypatch.setattr(pipeline, "check", lambda s, now=None: _check_at(s, END))
    out = pipeline.run_hourly(settings, client=FakeClient())
    assert out["validation"] == "pass"
    clean = pd.read_parquet(settings.clean_path)
    assert clean["period_utc"].is_monotonic_increasing and clean["demand_mwh"].notna().all()
    report = json.loads((settings.report_dir / "validation_latest.json").read_text())
    assert report["status"] == "pass"


def _check_at(settings, now):
    from pjm_forecast.ingestion.validate import save_report, validate
    report = validate(RawStore(settings).read_all(), settings, now=now)
    return report, str(save_report(report, settings))


def test_cli_status_runs_without_network(settings, monkeypatch, capsys):
    monkeypatch.setenv("PJM_DATA_DIR", str(settings.data_dir))
    assert main(["status"]) == 0
    assert '"month_files": 0' in capsys.readouterr().out
