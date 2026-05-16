"""Write a JSON quality report for the local pipeline outputs."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from cloud_data_lake_pipeline.schema import (
    ACCEPTED_EVENT_TYPES,
    EVENT_COLUMNS,
    TEMPERATURE_MAX_C,
    TEMPERATURE_MIN_C,
)

QUALITY_REPORT_NAME = "pipeline_quality_report.json"
QUALITY_REPORT_KEYS = (
    "raw_record_count",
    "silver_record_count",
    "rejected_record_count",
    "duplicate_event_count",
    "missing_timestamp_count",
    "invalid_event_type_count",
    "negative_energy_count",
    "impossible_temperature_count",
    "gold_daily_summary_rows",
    "pipeline_status",
)


def _read_jsonl(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"Bronze input not found: {path}")
    if path.stat().st_size == 0:
        return pd.DataFrame(columns=EVENT_COLUMNS)
    frame = pd.read_json(path, lines=True)
    for column in EVENT_COLUMNS:
        if column not in frame.columns:
            frame[column] = pd.NA
    return frame.loc[:, EVENT_COLUMNS]


def _missing_text_count(series: pd.Series) -> int:
    missing = series.isna() | series.astype("string").str.strip().eq("").fillna(True)
    return int(missing.sum())


def _parquet_row_count(path: Path) -> int:
    if not path.exists():
        raise FileNotFoundError(f"Parquet input not found: {path}")
    return int(len(pd.read_parquet(path)))


def build_quality_report(
    bronze_path: str | Path,
    silver_path: str | Path,
    rejected_path: str | Path,
    gold_path: str | Path,
) -> dict[str, int | str]:
    """Build quality metrics from bronze, silver, rejected, and gold outputs."""
    raw = _read_jsonl(Path(bronze_path))
    silver_record_count = _parquet_row_count(Path(silver_path))
    rejected_record_count = _parquet_row_count(Path(rejected_path))
    gold_daily_summary_rows = _parquet_row_count(Path(gold_path))

    energy_kwh = pd.to_numeric(raw["energy_kwh"], errors="coerce")
    temperature_c = pd.to_numeric(raw["temperature_c"], errors="coerce")
    impossible_temperature = (
        temperature_c.lt(TEMPERATURE_MIN_C) | temperature_c.gt(TEMPERATURE_MAX_C)
    ).fillna(False)

    report: dict[str, int | str] = {
        "raw_record_count": int(len(raw)),
        "silver_record_count": silver_record_count,
        "rejected_record_count": rejected_record_count,
        "duplicate_event_count": int(raw["event_id"].duplicated(keep="first").sum()),
        "missing_timestamp_count": _missing_text_count(raw["timestamp"]),
        "invalid_event_type_count": int(
            (~raw["event_type"].astype("string").isin(ACCEPTED_EVENT_TYPES)).sum()
        ),
        "negative_energy_count": int(energy_kwh.lt(0).fillna(False).sum()),
        "impossible_temperature_count": int(impossible_temperature.sum()),
        "gold_daily_summary_rows": gold_daily_summary_rows,
        "pipeline_status": (
            "passed" if rejected_record_count == 0 else "completed_with_rejections"
        ),
    }
    return {key: report[key] for key in QUALITY_REPORT_KEYS}


def run_quality_report(
    lake_root: str | Path,
    reports_dir: str | Path,
) -> dict[str, int | str]:
    """Write the pipeline quality report and return its content."""
    lake_root = Path(lake_root)
    reports_dir = Path(reports_dir)
    report = build_quality_report(
        bronze_path=lake_root / "bronze" / "events.jsonl",
        silver_path=lake_root / "silver" / "events.parquet",
        rejected_path=lake_root / "silver" / "rejected_events.parquet",
        gold_path=lake_root / "gold" / "daily_device_summary.parquet",
    )
    reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = reports_dir / QUALITY_REPORT_NAME
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Write pipeline quality report.")
    parser.add_argument("--lake-root", required=True, help="Data lake root path.")
    parser.add_argument("--reports-dir", required=True, help="Metrics report directory.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    run_quality_report(lake_root=args.lake_root, reports_dir=args.reports_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
