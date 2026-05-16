"""Generate deterministic bronze telemetry events as JSONL."""

from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

from cloud_data_lake_pipeline.schema import ACCEPTED_EVENT_TYPES, EVENT_COLUMNS

EVENT_TYPE_WEIGHTS = (0.45, 0.35, 0.10, 0.05, 0.05)
FAULT_CODES = ("F101", "F203", "F305")


def _format_timestamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _ordered_record(record: dict[str, object]) -> dict[str, object]:
    return {column: record.get(column) for column in EVENT_COLUMNS}


def _valid_events(days: int, devices: int, random_state: int) -> list[dict[str, object]]:
    rng = random.Random(random_state)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    events: list[dict[str, object]] = []

    for day_offset in range(days):
        for hour in range(24):
            for device_index in range(devices):
                device_id = f"device-{device_index + 1:03d}"
                timestamp = start + timedelta(
                    days=day_offset,
                    hours=hour,
                    minutes=device_index % 6,
                )
                event_type = rng.choices(
                    ACCEPTED_EVENT_TYPES,
                    weights=EVENT_TYPE_WEIGHTS,
                    k=1,
                )[0]
                fault_code = rng.choice(FAULT_CODES) if event_type == "fault" else None
                event_id = (
                    f"evt-{timestamp.strftime('%Y%m%dT%H%M%SZ')}-{device_id}"
                )

                events.append(
                    _ordered_record(
                        {
                            "event_id": event_id,
                            "device_id": device_id,
                            "timestamp": _format_timestamp(timestamp),
                            "event_type": event_type,
                            "energy_kwh": round(rng.uniform(0.05, 4.5), 3),
                            "temperature_c": round(rng.uniform(18.0, 85.0), 2),
                            "vibration_mm_s": round(rng.uniform(0.1, 12.0), 3),
                            "fault_code": fault_code,
                            "payload_version": 1,
                        }
                    )
                )

    return events


def _bad_records(duplicate_event_id: str) -> list[dict[str, object]]:
    base_timestamp = datetime(2024, 2, 1, tzinfo=timezone.utc)
    base_record = {
        "device_id": "device-999",
        "timestamp": _format_timestamp(base_timestamp),
        "event_type": "reading",
        "energy_kwh": 1.25,
        "temperature_c": 45.0,
        "vibration_mm_s": 1.5,
        "fault_code": None,
        "payload_version": 1,
    }

    return [
        _ordered_record({"event_id": duplicate_event_id, **base_record}),
        _ordered_record(
            {
                "event_id": "bad-missing-timestamp",
                **base_record,
                "timestamp": None,
            }
        ),
        _ordered_record(
            {
                "event_id": "bad-invalid-event-type",
                **base_record,
                "event_type": "calibration",
            }
        ),
        _ordered_record(
            {
                "event_id": "bad-negative-energy",
                **base_record,
                "energy_kwh": -1.0,
            }
        ),
        _ordered_record(
            {
                "event_id": "bad-impossible-temperature",
                **base_record,
                "temperature_c": 250.0,
            }
        ),
    ]


def build_events(days: int, devices: int, random_state: int) -> list[dict[str, object]]:
    """Build deterministic events including known invalid records."""
    if days <= 0:
        raise ValueError("days must be greater than zero")
    if devices <= 0:
        raise ValueError("devices must be greater than zero")

    events = _valid_events(days=days, devices=devices, random_state=random_state)
    events.extend(_bad_records(duplicate_event_id=str(events[0]["event_id"])))
    return events


def write_jsonl(records: Iterable[dict[str, object]], output: Path) -> int:
    """Write records to JSONL and return the number of records written."""
    output.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with output.open("w", encoding="utf-8", newline="\n") as file_obj:
        for record in records:
            file_obj.write(json.dumps(_ordered_record(record), separators=(",", ":")))
            file_obj.write("\n")
            count += 1
    return count


def generate_events(
    output: str | Path,
    days: int,
    devices: int,
    random_state: int,
) -> int:
    """Generate events and write them to the requested bronze JSONL path."""
    records = build_events(days=days, devices=devices, random_state=random_state)
    return write_jsonl(records=records, output=Path(output))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate deterministic events.")
    parser.add_argument("--output", required=True, help="Output JSONL path.")
    parser.add_argument("--days", type=int, required=True, help="Number of days.")
    parser.add_argument("--devices", type=int, required=True, help="Device count.")
    parser.add_argument(
        "--random-state",
        type=int,
        required=True,
        help="Random state for deterministic generation.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    generate_events(
        output=args.output,
        days=args.days,
        devices=args.devices,
        random_state=args.random_state,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
