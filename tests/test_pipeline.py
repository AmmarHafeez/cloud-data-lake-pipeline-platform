import json

import pandas as pd

from cloud_data_lake_pipeline.cli.run_pipeline import main as run_pipeline_main
from cloud_data_lake_pipeline.data.generate_events import generate_events
from cloud_data_lake_pipeline.pipeline.bronze_to_silver import bronze_to_silver
from cloud_data_lake_pipeline.pipeline.silver_to_gold import GOLD_COLUMNS, silver_to_gold
from cloud_data_lake_pipeline.quality.run_quality_report import (
    QUALITY_REPORT_KEYS,
    QUALITY_REPORT_NAME,
    run_quality_report,
)


def _make_bronze(tmp_path):
    lake_root = tmp_path / "data" / "lake"
    bronze_path = lake_root / "bronze" / "events.jsonl"
    generate_events(bronze_path, days=1, devices=2, random_state=42)
    return lake_root, bronze_path


def test_silver_valid_and_rejected_parquet_creation(tmp_path):
    lake_root, bronze_path = _make_bronze(tmp_path)
    silver_path = lake_root / "silver" / "events.parquet"
    rejected_path = lake_root / "silver" / "rejected_events.parquet"

    result = bronze_to_silver(bronze_path, silver_path, rejected_path)
    silver = pd.read_parquet(silver_path)
    rejected = pd.read_parquet(rejected_path)

    assert silver_path.exists()
    assert rejected_path.exists()
    assert result["silver_record_count"] == 24 * 2
    assert result["rejected_record_count"] == 5
    assert len(silver) == 24 * 2
    assert len(rejected) == 5


def test_invalid_records_are_rejected(tmp_path):
    lake_root, bronze_path = _make_bronze(tmp_path)
    silver_path = lake_root / "silver" / "events.parquet"
    rejected_path = lake_root / "silver" / "rejected_events.parquet"

    bronze_to_silver(bronze_path, silver_path, rejected_path)
    rejected = pd.read_parquet(rejected_path)
    reasons = "|".join(rejected["rejection_reasons"].tolist())

    assert "duplicate_event_id" in reasons
    assert "missing_timestamp" in reasons
    assert "invalid_event_type" in reasons
    assert "negative_energy_kwh" in reasons
    assert "impossible_temperature_c" in reasons


def test_gold_summary_creation(tmp_path):
    lake_root, bronze_path = _make_bronze(tmp_path)
    silver_path = lake_root / "silver" / "events.parquet"
    rejected_path = lake_root / "silver" / "rejected_events.parquet"
    gold_path = lake_root / "gold" / "daily_device_summary.parquet"

    bronze_to_silver(bronze_path, silver_path, rejected_path)
    result = silver_to_gold(silver_path, gold_path)
    gold = pd.read_parquet(gold_path)

    assert gold_path.exists()
    assert result["gold_daily_summary_rows"] == len(gold)
    assert len(gold) > 0
    assert set(GOLD_COLUMNS).issubset(gold.columns)
    assert gold[["event_date", "device_id"]].notna().all(axis=None)
    assert not gold.duplicated(["event_date", "device_id"]).any()
    assert (gold["event_count"] > 0).all()
    assert (
        gold[
            [
                "heartbeat_count",
                "reading_count",
                "warning_count",
                "fault_count",
                "maintenance_count",
            ]
        ].sum(axis=1)
        == gold["event_count"]
    ).all()


def test_quality_report_keys(tmp_path):
    lake_root, bronze_path = _make_bronze(tmp_path)
    reports_dir = tmp_path / "reports" / "metrics"
    silver_path = lake_root / "silver" / "events.parquet"
    rejected_path = lake_root / "silver" / "rejected_events.parquet"
    gold_path = lake_root / "gold" / "daily_device_summary.parquet"

    bronze_to_silver(bronze_path, silver_path, rejected_path)
    silver_to_gold(silver_path, gold_path)
    report = run_quality_report(lake_root, reports_dir)
    report_path = reports_dir / QUALITY_REPORT_NAME
    persisted = json.loads(report_path.read_text())

    assert report_path.exists()
    assert set(report) == set(QUALITY_REPORT_KEYS)
    assert set(persisted) == set(QUALITY_REPORT_KEYS)
    assert report["duplicate_event_count"] == 1
    assert report["missing_timestamp_count"] == 1
    assert report["invalid_event_type_count"] == 1
    assert report["negative_energy_count"] == 1
    assert report["impossible_temperature_count"] == 1


def test_cli_smoke_test(tmp_path):
    lake_root, _ = _make_bronze(tmp_path)
    reports_dir = tmp_path / "reports" / "metrics"

    exit_code = run_pipeline_main(
        ["--lake-root", str(lake_root), "--reports-dir", str(reports_dir)]
    )

    assert exit_code == 0
    assert (lake_root / "silver" / "events.parquet").exists()
    assert (lake_root / "silver" / "rejected_events.parquet").exists()
    assert (lake_root / "gold" / "daily_device_summary.parquet").exists()
    assert (reports_dir / QUALITY_REPORT_NAME).exists()
