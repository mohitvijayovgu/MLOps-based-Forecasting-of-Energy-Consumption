"""Data ingestion from the EIA Open Data API v2 (Form EIA-930, hourly region data).

Modules
-------
config     settings from environment variables / `.env`
eia_client HTTP client: pagination, retries with backoff, key masking
storage    raw Parquet archive (one file per month) and checkpoint state
validate   data-quality checks -> JSON report
transform  raw long rows -> clean hourly UTC table
pipeline   backfill / update / build-clean entry points (orchestrator-friendly)
cli        command line interface (`python -m pjm_forecast.ingestion ...`)
"""
