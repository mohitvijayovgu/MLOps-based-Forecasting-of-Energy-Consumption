# MLOps-based Data Science Process Model – PJM Electricity Demand Forecasting

OVGU team project (ITI chair): an MLOps platform that forecasts hourly electricity demand for the
PJM region (USA) from the EIA Open Data API, following the MLOps-DSPM process model.

| Area | Owner |
|---|---|
| Strategy & project management | Shushruth Lohith Kumar |
| Data management & data engineering | Anant Sharma |
| Analytical modeling & experiments | Navish Kumar Saini |
| Data infrastructure & operations | Mohit Vijay |

## Quick start

```bash
pip install -e ".[dev]"
cp .env.example .env              # add your EIA API key
python -m pjm_forecast.ingestion backfill
python -m pjm_forecast.ingestion validate
python -m pjm_forecast.ingestion clean
pytest -q
```

## Repository layout

```
src/pjm_forecast/ingestion/   EIA client, raw archive, validation, clean hourly table, CLI
tests/                        unit tests (mocked API, no key needed)
docs/ingestion.md             how the ingestion works and why
.github/workflows/tests.yml   CI: tests on every push / pull request
data/                         local only (git-ignored): raw/, clean/, reports/
```
