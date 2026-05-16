# Architecture

The scaffold follows a bronze, silver, and gold lake layout. Bronze stores raw JSONL, silver stores validated Parquet, gold stores analytic summaries, and the metrics report captures pipeline quality counts.

```mermaid
flowchart LR
    A["Deterministic event generator"] --> B["Bronze JSONL"]
    B --> C["Bronze to silver validation"]
    C --> D["Silver events Parquet"]
    C --> E["Rejected events Parquet"]
    D --> F["Silver to gold aggregation"]
    F --> G["Gold daily device summary Parquet"]
    B --> H["Quality report"]
    D --> H
    E --> H
    G --> H
```

## Layers

- Bronze: raw event records written as line-delimited JSON.
- Silver: accepted events with parsed timestamps and typed numeric measures.
- Rejected: invalid records with rejection reasons for inspection.
- Gold: daily device-level aggregates for downstream analysis.
- Metrics: JSON report with record counts and validation counts.
