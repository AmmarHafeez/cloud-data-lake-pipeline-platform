"""Shared schema and validation constants."""

ACCEPTED_EVENT_TYPES = (
    "heartbeat",
    "reading",
    "warning",
    "fault",
    "maintenance",
)

EVENT_COLUMNS = (
    "event_id",
    "device_id",
    "timestamp",
    "event_type",
    "energy_kwh",
    "temperature_c",
    "vibration_mm_s",
    "fault_code",
    "payload_version",
)

REJECTED_COLUMNS = EVENT_COLUMNS + ("rejection_reasons",)

TEMPERATURE_MIN_C = -80.0
TEMPERATURE_MAX_C = 100.0
