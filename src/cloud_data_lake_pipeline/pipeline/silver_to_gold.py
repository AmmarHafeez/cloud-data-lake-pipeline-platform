"""Aggregate silver Parquet events into gold daily summaries."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb
import pandas as pd

from cloud_data_lake_pipeline.schema import EVENT_COLUMNS

GOLD_COLUMNS = (
    "event_date",
    "device_id",
    "event_count",
    "heartbeat_count",
    "reading_count",
    "warning_count",
    "fault_count",
    "maintenance_count",
    "energy_kwh_total",
    "avg_temperature_c",
    "max_vibration_mm_s",
)


def _empty_gold_frame() -> pd.DataFrame:
    return pd.DataFrame(columns=GOLD_COLUMNS)


def silver_to_gold(
    silver_path: str | Path,
    gold_path: str | Path,
) -> dict[str, int]:
    """Read silver events and write a daily device summary Parquet file."""
    silver_path = Path(silver_path)
    gold_path = Path(gold_path)
    if not silver_path.exists():
        raise FileNotFoundError(f"Silver input not found: {silver_path}")

    silver = pd.read_parquet(silver_path)
    for column in EVENT_COLUMNS:
        if column not in silver.columns:
            silver[column] = pd.NA

    if silver.empty:
        summary = _empty_gold_frame()
    else:
        with duckdb.connect(database=":memory:") as connection:
            connection.register("silver_events", silver.loc[:, EVENT_COLUMNS])
            summary = connection.execute(
                """
                SELECT
                    CAST(timestamp AS DATE) AS event_date,
                    device_id,
                    CAST(COUNT(*) AS BIGINT) AS event_count,
                    CAST(SUM(CASE WHEN event_type = 'heartbeat' THEN 1 ELSE 0 END) AS BIGINT)
                        AS heartbeat_count,
                    CAST(SUM(CASE WHEN event_type = 'reading' THEN 1 ELSE 0 END) AS BIGINT)
                        AS reading_count,
                    CAST(SUM(CASE WHEN event_type = 'warning' THEN 1 ELSE 0 END) AS BIGINT)
                        AS warning_count,
                    CAST(SUM(CASE WHEN event_type = 'fault' THEN 1 ELSE 0 END) AS BIGINT)
                        AS fault_count,
                    CAST(SUM(CASE WHEN event_type = 'maintenance' THEN 1 ELSE 0 END) AS BIGINT)
                        AS maintenance_count,
                    ROUND(SUM(energy_kwh), 6) AS energy_kwh_total,
                    ROUND(AVG(temperature_c), 6) AS avg_temperature_c,
                    ROUND(MAX(vibration_mm_s), 6) AS max_vibration_mm_s
                FROM silver_events
                GROUP BY event_date, device_id
                ORDER BY event_date, device_id
                """
            ).fetchdf()

    gold_path.parent.mkdir(parents=True, exist_ok=True)
    summary.loc[:, GOLD_COLUMNS].to_parquet(gold_path, index=False)
    return {"gold_daily_summary_rows": int(len(summary))}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Aggregate silver events.")
    parser.add_argument("--input", required=True, help="Silver Parquet input path.")
    parser.add_argument("--output", required=True, help="Gold Parquet output path.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    silver_to_gold(silver_path=args.input, gold_path=args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
