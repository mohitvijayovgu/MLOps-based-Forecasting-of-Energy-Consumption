"""Validation checks and the clean hourly table, on small synthetic data."""
import pandas as pd

from pjm_forecast.ingestion.storage import month_windows, rows_to_frame
from pjm_forecast.ingestion.transform import build_clean
from pjm_forecast.ingestion.validate import validate

from conftest import synthetic_rows


def raw_frame(start="2024-01-01T00", end="2024-01-03T23"):
    return rows_to_frame(synthetic_rows(start, end))


def status_of(report, name):
    return next(c for c in report.checks if c.name == name)


def test_month_windows_cover_range():
    ms = month_windows(pd.Timestamp("2024-01-15", tz="UTC"), pd.Timestamp("2024-03-02", tz="UTC"))
    assert [m.key for m in ms] == ["2024-01", "2024-02", "2024-03"]
    assert ms[1].api_start == "2024-02-01T00" and ms[1].api_end == "2024-02-29T23"  # leap year


def test_rows_to_frame_coerces_bad_values():
    rows = synthetic_rows("2024-01-01T00", "2024-01-01T00", types=("D",))
    rows[0]["value"] = None
    df = rows_to_frame(rows)
    assert df["value"].isna().all() and str(df["period"].dt.tz) == "UTC"


def test_clean_data_passes(settings):
    now = pd.Timestamp("2024-01-04T01", tz="UTC")
    report = validate(raw_frame(), settings, now=now)
    assert report.status == "pass", report.summary()
    assert report.rows_per_type == {"D": 72, "DF": 72, "NG": 72, "TI": 72}


def test_detects_gap_null_outlier_duplicate(settings):
    df = raw_frame()
    d = df["type"] == "D"
    df = df.drop(df[d & (df["period"] == pd.Timestamp("2024-01-02T05", tz="UTC"))].index)  # gap
    df.loc[d & (df["period"] == pd.Timestamp("2024-01-02T10", tz="UTC")), "value"] = None  # null
    df.loc[d & (df["period"] == pd.Timestamp("2024-01-02T12", tz="UTC")), "value"] = 2.1e9  # impossible
    df = pd.concat([df, df.iloc[[0]]])                                                       # duplicate
    report = validate(df, settings, now=pd.Timestamp("2024-01-04T01", tz="UTC"))
    assert status_of(report, "missing_hours_D").count == 1
    assert status_of(report, "null_values_D").count == 1
    assert status_of(report, "out_of_range_D").count == 1
    assert status_of(report, "duplicates").status == "fail"
    assert report.status == "fail"


def test_stale_data_warns(settings):
    report = validate(raw_frame(), settings, now=pd.Timestamp("2024-01-10T00", tz="UTC"))
    assert status_of(report, "freshness").status == "warn"


def test_empty_archive_fails(settings):
    report = validate(rows_to_frame([]), settings)
    assert report.status == "fail"


def test_clean_table_fills_short_gaps_only(settings):
    df = raw_frame()
    d = df["type"] == "D"
    short = pd.date_range("2024-01-02T03", periods=2, freq="h", tz="UTC")   # 2 h gap -> filled
    long_ = pd.date_range("2024-01-02T12", periods=5, freq="h", tz="UTC")   # 5 h gap -> stays NaN
    df = df.drop(df[d & df["period"].isin(short.append(long_))].index)
    df.loc[d & (df["period"] == pd.Timestamp("2024-01-03T06", tz="UTC")), "value"] = 2.1e9
    clean = build_clean(df, settings).set_index("period_utc")
    assert len(clean) == 72                                   # complete hourly index
    assert (clean.loc[short, "demand_mwh_flag"] == "imputed_missing").all()
    assert clean.loc[short, "demand_mwh"].notna().all()
    assert (clean.loc[long_, "demand_mwh_flag"] == "missing").all()
    assert clean.loc[long_, "demand_mwh"].isna().all()
    assert clean.loc[pd.Timestamp("2024-01-03T06", tz="UTC"), "demand_mwh_flag"] == "imputed_invalid"
    assert (clean["forecast_mwh_flag"] == "ok").all()


def test_local_time_handles_dst(settings):
    # US DST starts 2024-03-10 07:00 UTC: local clock jumps 01:59 -> 03:00
    df = rows_to_frame(synthetic_rows("2024-03-10T05", "2024-03-10T09"))
    s = settings.__class__(**{**settings.__dict__, "start": "2024-03-10T05"})
    clean = build_clean(df, s)
    assert len(clean) == 5                                    # UTC: no missing hour
    assert [t.hour for t in clean["period_local"]] == [0, 1, 3, 4, 5]
