# Results

These are local smoke-test results from the commands in `docs/reproducibility.md`. They are not benchmark results.

## Test Result

- `python -m pytest`: 7 passed

## Generated Outputs

- Bronze JSONL: `data/lake/bronze/events.jsonl`
- Silver valid Parquet: `data/lake/silver/events.parquet`
- Rejected Parquet: `data/lake/silver/rejected_events.parquet`
- Gold daily summary Parquet: `data/lake/gold/daily_device_summary.parquet`
- Quality report: `reports/metrics/pipeline_quality_report.json`

## Quality Report

| Metric | Value |
| --- | ---: |
| `raw_record_count` | 3365 |
| `silver_record_count` | 3360 |
| `rejected_record_count` | 5 |
| `duplicate_event_count` | 1 |
| `missing_timestamp_count` | 1 |
| `invalid_event_type_count` | 1 |
| `negative_energy_count` | 1 |
| `impossible_temperature_count` | 1 |
| `gold_daily_summary_rows` | 160 |

`pipeline_status`: `completed_with_rejections`

## Interpretation

The rejected records are expected because the deterministic demo data intentionally includes seeded quality issues. The pipeline keeps valid records in the silver layer and writes rejected records separately.
