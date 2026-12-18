"""Enveloppe commune des événements Kafka (voir contracts/events/envelope.schema.json)."""
import uuid
from datetime import datetime, timezone


def make_event(event_type: str, payload: dict, producer: str) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "producer": producer,
        "schema_version": 1,
        "payload": payload,
    }
