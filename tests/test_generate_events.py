import json

from cloud_data_lake_pipeline.data.generate_events import generate_events
from cloud_data_lake_pipeline.schema import EVENT_COLUMNS


def test_event_generation_is_deterministic(tmp_path):
    first_output = tmp_path / "first" / "events.jsonl"
    second_output = tmp_path / "second" / "events.jsonl"

    generate_events(first_output, days=1, devices=2, random_state=42)
    generate_events(second_output, days=1, devices=2, random_state=42)

    assert first_output.read_text() == second_output.read_text()


def test_bronze_file_creation(tmp_path):
    output = tmp_path / "data" / "lake" / "bronze" / "events.jsonl"

    record_count = generate_events(output, days=1, devices=2, random_state=42)
    lines = output.read_text().splitlines()
    first_record = json.loads(lines[0])

    assert output.exists()
    assert record_count == 24 * 2 + 5
    assert len(lines) == record_count
    assert set(first_record) == set(EVENT_COLUMNS)
