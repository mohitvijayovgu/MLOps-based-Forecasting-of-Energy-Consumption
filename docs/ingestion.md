# Data ingestion – EIA-930 hourly data for PJM

Owner: Anant Sharma (Data Management & Data Engineering) · DSPM stage: Data Collection, Exploration, Preparation

## What it does

```
EIA API v2 ──► eia_client ──► raw archive (Parquet, 1 file / month) ──► validate ──► clean hourly table
 region-data    pagination,     data/raw/eia930/respondent=PJM/...       JSON report    data/clean/pjm_hourly.parquet
                retries                                                    data/reports/
```

| Series | EIA type | Column in clean table | Use |
|---|---|---|---|
| Demand | `D` | `demand_mwh` | target |
| Day-ahead demand forecast | `DF` | `forecast_mwh` | benchmark (PJM ≈ 3.5 % MAPE) |
| Net generation | `NG` | `net_generation_mwh` | context feature |
| Total interchange | `TI` | `total_interchange_mwh` | context feature (can be negative) |

## Setup

```bash
pip install -e ".[dev]"
cp .env.example .env        # then put your own key in EIA_API_KEY
```

Get a free key at <https://www.eia.gov/opendata/register.php>. `DEMO_KEY` works but is rate-limited.
In GitHub Actions store the key as repository secret `EIA_API_KEY`. Never commit `.env`.

## Commands

```bash
python -m pjm_forecast.ingestion backfill     # 2019-01 → now, month by month, resumable
python -m pjm_forecast.ingestion update       # re-fetch months in the last 7 days (EIA revises data)
python -m pjm_forecast.ingestion validate     # quality checks → data/reports/validation_latest.json
python -m pjm_forecast.ingestion clean        # → data/clean/pjm_hourly.parquet
python -m pjm_forecast.ingestion hourly       # update + validate + clean (the scheduled job)
python -m pjm_forecast.ingestion status       # what is on disk
```

`pjm-ingest <command>` does the same after `pip install -e .`.

## Design decisions

- **UTC everywhere.** EIA's `hourly` frequency is UTC, so there are no repeated or missing hours at
  DST changes. `period_local` (America/New_York) is added only for calendar features.
- **Month files are overwritten, not appended.** Re-running any month is safe and picks up EIA revisions.
- **Checkpoint.** `_state.json` lists finished months. A month counts as finished only when it is older
  than the look-back window (7 days); newer months are fetched again by `update`.
- **Retries.** 429 / 5xx / network errors / JSON error bodies → exponential backoff (5 s, 10 s, 20 s … max 5 min,
  with jitter, `Retry-After` respected). 400/401/403/404 fail immediately (bad request or bad key).
- **The API key is never logged.** It is masked in all error messages.
- **Raw stays raw.** The archive keeps the original value text (`value_raw`) plus `ingested_at_utc`.
  All cleaning happens in the clean step, so it can be changed and re-run without downloading again.

## Validation checks

| Check | Fail / warn | Meaning |
|---|---|---|
| schema, units, duplicates, empty, missing type | **fail** | data unusable → `hourly` stops, clean table not rebuilt |
| missing_hours_*, null_values_* | warn | gaps; short ones are interpolated in the clean step |
| out_of_range_* | warn | impossible values (e.g. 2.1 billion MWh on 2021-10-19) |
| demand_spikes | warn | > 30 % change hour-on-hour |
| freshness | warn | latest demand hour older than 6 h |

## Clean table rules

- Values outside the plausible range (`config.PLAUSIBLE_RANGE`) → NaN.
- Gaps of ≤ 3 consecutive hours → linear interpolation; longer gaps stay NaN.
- Every value column has a `<column>_flag`: `ok`, `imputed_missing`, `imputed_invalid`, `missing`, `invalid`.
- `data_cutoff_utc` = latest raw hour used (log it to MLflow with each training run).

## For the orchestrator (Prefect)

`pipeline.run_hourly(Settings())` is the hourly job. It raises on a hard validation failure, so the flow
run is marked failed and the alert goes to the system dashboard. Each function (`update`, `check`,
`clean`) can also be wrapped as its own Prefect task.

## Tests

```bash
pytest -q        # mocked API, no key or network needed
```
