"""Validate bronze JSONL events and write silver Parquet outputs."""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from cloud_data_lake_pipeline.schema import (
    ACCEPTED_EVENT_TYPES,
    EVENT_COLUMNS,
    REJECTED_COLUMNS,
    TEMPERATURE_MAX_C,
    TEMPERATURE_MIN_C,
)


def _read_bronze_jsonl(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"Bronze input not found: {path}")

    if path.stat().st_size == 0:
        return pd.DataFrame(columns=EVENT_COLUMNS)

    frame = pd.read_json(path, lines=True)
    for column in EVENT_COLUMNS:
        if column not in frame.columns:
            frame[column] = pd.NA
    return frame.loc[:, EVENT_COLUMNS]


def _text_missing(series: pd.Series) -> pd.Series:
    return series.isna() | series.astype("string").str.strip().eq("").fillna(True)


def _build_rejection_reasons(checks: dict[str, pd.Series]) -> pd.Series:
    reasons = pd.Series("", index=next(iter(checks.values())).index, dtype="string")
    for reason, mask in checks.items():
        reasons = reasons.mask(
            mask,
            reasons.where(reasons.eq(""), reasons + "|") + reason,
        )
    return reasons


def validate_events(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split raw events into valid silver rows and rejected rows."""
    if frame.empty:
        return (
            pd.DataFrame(columns=EVENT_COLUMNS),
            pd.DataFrame(columns=REJECTED_COLUMNS),
        )

    event_id_missing = _text_missing(frame["event_id"])
    duplicate_event_id = frame["event_id"].duplicated(keep="first")
    device_id_missing = _text_missing(frame["device_id"])

    timestamp_missing = _text_missing(frame["timestamp"])
    parsed_timestamp = pd.to_datetime(frame["timestamp"], utc=True, errors="coerce")
    invalid_timestamp = parsed_timestamp.isna() & ~timestamp_missing

    event_type = frame["event_type"].astype("string")
    invalid_event_type = ~event_type.isin(ACCEPTED_EVENT_TYPES)

    energy_kwh = pd.to_numeric(frame["energy_kwh"], errors="coerce")
    energy_missing = energy_kwh.isna()
    negative_energy = energy_kwh.lt(0).fillna(False)

    temperature_c = pd.to_numeric(frame["temperature_c"], errors="coerce")
    temperature_missing = temperature_c.isna()
    impossible_temperature = (
        temperature_c.lt(TEMPERATURE_MIN_C) | temperature_c.gt(TEMPERATURE_MAX_C)
    ).fillna(False)

    vibration_mm_s = pd.to_numeric(frame["vibration_mm_s"], errors="coerce")
    vibration_missing = vibration_mm_s.isna()
    negative_vibration = vibration_mm_s.lt(0).fillna(False)

    payload_version = pd.to_numeric(frame["payload_version"], errors="coerce")
    payload_version_missing = payload_version.isna()

    checks = {
        "missing_event_id": event_id_missing,
        "duplicate_event_id": duplicate_event_id,
        "missing_device_id": device_id_missing,
        "missing_timestamp": timestamp_missing,
        "invalid_timestamp": invalid_timestamp,
        "invalid_event_type": invalid_event_type,
        "missing_energy_kwh": energy_missing,
        "negative_energy_kwh": negative_energy,
        "missing_temperature_c": temperature_missing,
        "impossible_temperature_c": impossible_temperature,
        "missing_vibration_mm_s": vibration_missing,
        "negative_vibration_mm_s": negative_vibration,
        "missing_payload_version": payload_version_missing,
    }
    rejection_mask = pd.DataFrame(checks).any(axis=1)

    rejected = frame.loc[rejection_mask, EVENT_COLUMNS].copy()
    if not rejected.empty:
        rejected["rejection_reasons"] = _build_rejection_reasons(checks).loc[
            rejection_mask
        ]
    else:
        rejected = pd.DataFrame(columns=REJECTED_COLUMNS)

    silver = frame.loc[~rejection_mask, EVENT_COLUMNS].copy()
    if not silver.empty:
        silver["timestamp"] = parsed_timestamp.loc[~rejection_mask]
        silver["energy_kwh"] = energy_kwh.loc[~rejection_mask]
        silver["temperature_c"] = temperature_c.loc[~rejection_mask]
        silver["vibration_mm_s"] = vibration_mm_s.loc[~rejection_mask]
        silver["payload_version"] = payload_version.loc[~rejection_mask].astype("int64")
    else:
        silver = pd.DataFrame(columns=EVENT_COLUMNS)

    return silver.loc[:, EVENT_COLUMNS], rejected.loc[:, REJECTED_COLUMNS]


def bronze_to_silver(
    bronze_path: str | Path,
    silver_path: str | Path,
    rejected_path: str | Path,
) -> dict[str, int]:
    """Read bronze JSONL and write silver and rejected Parquet datasets."""
    bronze_path = Path(bronze_path)
    silver_path = Path(silver_path)
    rejected_path = Path(rejected_path)

    raw = _read_bronze_jsonl(bronze_path)
    silver, rejected = validate_events(raw)

    silver_path.parent.mkdir(parents=True, exist_ok=True)
    rejected_path.parent.mkdir(parents=True, exist_ok=True)
    silver.to_parquet(silver_path, index=False)
    rejected.to_parquet(rejected_path, index=False)

    return {
        "raw_record_count": int(len(raw)),
        "silver_record_count": int(len(silver)),
        "rejected_record_count": int(len(rejected)),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate bronze events.")
    parser.add_argument("--input", required=True, help="Bronze JSONL input path.")
    parser.add_argument("--silver-output", required=True, help="Silver Parquet path.")
    parser.add_argument(
        "--rejected-output",
        required=True,
        help="Rejected events Parquet path.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    bronze_to_silver(
        bronze_path=args.input,
        silver_path=args.silver_output,
        rejected_path=args.rejected_output,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
