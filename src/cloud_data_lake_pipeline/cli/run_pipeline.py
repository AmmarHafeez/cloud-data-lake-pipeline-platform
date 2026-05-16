"""Run the local bronze-to-silver-to-gold pipeline."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from cloud_data_lake_pipeline.pipeline.bronze_to_silver import bronze_to_silver
from cloud_data_lake_pipeline.pipeline.silver_to_gold import silver_to_gold
from cloud_data_lake_pipeline.quality.run_quality_report import run_quality_report


def run_pipeline(lake_root: str | Path, reports_dir: str | Path) -> dict[str, int | str]:
    """Run transformations and return the quality report."""
    lake_root = Path(lake_root)
    bronze_path = lake_root / "bronze" / "events.jsonl"
    silver_path = lake_root / "silver" / "events.parquet"
    rejected_path = lake_root / "silver" / "rejected_events.parquet"
    gold_path = lake_root / "gold" / "daily_device_summary.parquet"

    bronze_to_silver(
        bronze_path=bronze_path,
        silver_path=silver_path,
        rejected_path=rejected_path,
    )
    silver_to_gold(silver_path=silver_path, gold_path=gold_path)
    return run_quality_report(lake_root=lake_root, reports_dir=reports_dir)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the local data lake pipeline.")
    parser.add_argument("--lake-root", required=True, help="Data lake root path.")
    parser.add_argument("--reports-dir", required=True, help="Metrics report directory.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = run_pipeline(lake_root=args.lake_root, reports_dir=args.reports_dir)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
