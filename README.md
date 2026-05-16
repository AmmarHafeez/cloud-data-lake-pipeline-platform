# cloud-data-lake-pipeline-platform

Local data lake pipeline scaffold for deterministic industrial telemetry events. The project turns bronze JSONL into validated silver Parquet, aggregates gold Parquet summaries, and writes a quality report for each run.

## Why It Matters

Data lake pipelines need repeatable inputs, explicit rejection rules, and simple local execution before they are connected to larger infrastructure. This scaffold keeps those concerns visible in a small, testable Python codebase.

## Key Capabilities

- Deterministic event generation with known invalid records.
- Bronze JSONL ingestion with validation and rejected-record output.
- Silver Parquet creation for accepted events.
- Gold daily device summary creation.
- JSON quality report with raw, silver, rejected, and gold counts.
- Lightweight Airflow DAG template for local orchestration design.
- Docker and GitHub Actions workflow for repeatable execution.

## Common Commands

Generate bronze events:

```bash
python -m cloud_data_lake_pipeline.data.generate_events --output data/lake/bronze/events.jsonl --days 7 --devices 20 --random-state 42
```

Run bronze to silver, silver to gold, and the quality report:

```bash
python -m cloud_data_lake_pipeline.cli.run_pipeline --lake-root data/lake --reports-dir reports/metrics
```

Run tests:

```bash
pytest
```

Run with Docker Compose:

```bash
docker compose up --build
```

## Artifact Policy

Generated lake data and metrics are runtime artifacts and are ignored by Git:

- `data/lake/bronze/`
- `data/lake/silver/`
- `data/lake/gold/`
- `reports/metrics/`

## Results Summary

Latest local smoke-test result:

- `python -m pytest`: 7 passed
- Bronze JSONL: `data/lake/bronze/events.jsonl`
- Silver valid Parquet: `data/lake/silver/events.parquet`
- Rejected Parquet: `data/lake/silver/rejected_events.parquet`
- Gold daily summary Parquet: `data/lake/gold/daily_device_summary.parquet`
- Quality report: `reports/metrics/pipeline_quality_report.json`

Quality report:

- `raw_record_count`: 3365
- `silver_record_count`: 3360
- `rejected_record_count`: 5
- `duplicate_event_count`: 1
- `missing_timestamp_count`: 1
- `invalid_event_type_count`: 1
- `negative_energy_count`: 1
- `impossible_temperature_count`: 1
- `gold_daily_summary_rows`: 160
- `pipeline_status`: `completed_with_rejections`

The rejected records are expected because the deterministic demo data intentionally includes seeded quality issues. The pipeline keeps valid records in the silver layer and writes rejected records separately. These are tiny local smoke-test results, not a benchmark.
