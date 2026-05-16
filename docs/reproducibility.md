# Reproducibility

Use the same random state, day count, and device count to regenerate the same bronze input.

## Generate Events

```bash
python -m cloud_data_lake_pipeline.data.generate_events --output data/lake/bronze/events.jsonl --days 7 --devices 20 --random-state 42
```

## Run Pipeline

```bash
python -m cloud_data_lake_pipeline.cli.run_pipeline --lake-root data/lake --reports-dir reports/metrics
```

## Run Tests

```bash
pytest
```

## Output Locations

- Bronze: `data/lake/bronze/events.jsonl`
- Silver: `data/lake/silver/events.parquet`
- Rejected: `data/lake/silver/rejected_events.parquet`
- Gold: `data/lake/gold/daily_device_summary.parquet`
- Metrics: `reports/metrics/pipeline_quality_report.json`
