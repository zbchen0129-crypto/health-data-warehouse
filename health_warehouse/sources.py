"""Source contracts and normalization shared by local and cloud ingestion."""

import csv
import json
import math
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

PROVIDERS = {"provider_a": "csv", "provider_b": "jsonl", "provider_c": "hl7"}
CSV_FIELDS = (
    "type",
    "id",
    "patient",
    "encounter",
    "recorded",
    "code",
    "value",
    "unit",
    "note",
)
SEGMENTS = {"Patient": "PID", "Encounter": "PV1", "Observation": "OBX"}
RESOURCE_BY_SEGMENT = {segment: resource for resource, segment in SEGMENTS.items()}


@dataclass(frozen=True)
class Record:
    provider: str
    resource_type: str
    record_id: str
    patient_id: str
    encounter_id: str | None
    event_ts: str
    code: str | None
    result_value: float | None
    result_unit: str | None
    note: str | None

    @property
    def raw_date(self) -> str:
        return self.event_ts[:10]

    def ndjson(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False, allow_nan=False)


def encode(record: Record) -> str:
    """Convert a fixture to the wire format of its source provider."""
    row = (
        record.resource_type,
        record.record_id,
        record.patient_id,
        record.encounter_id or "",
        record.event_ts,
        record.code or "",
        "" if record.result_value is None else str(record.result_value),
        record.result_unit or "",
        record.note or "",
    )
    if any("\n" in field or "\r" in field for field in row):
        raise ValueError("fixtures must fit on one line")
    if record.provider == "provider_a":
        from io import StringIO

        buffer = StringIO(newline="")
        csv.writer(buffer).writerow(row)
        return buffer.getvalue().removesuffix("\r\n")
    if record.provider == "provider_b":
        return json.dumps(
            {
                "resourceType": record.resource_type,
                "id": record.record_id,
                "subject": {"reference": f"Patient/{record.patient_id}"},
                "encounter": (
                    {"reference": f"Encounter/{record.encounter_id}"}
                    if record.encounter_id
                    else None
                ),
                "meta": {"lastUpdated": record.event_ts},
                "code": {"coding": [{"code": record.code}]} if record.code else None,
                "valueQuantity": (
                    {"value": record.result_value, "unit": record.result_unit}
                    if record.result_value is not None
                    else None
                ),
                "note": [{"text": record.note}] if record.note else [],
            },
            separators=(",", ":"),
        )
    if record.provider == "provider_c":
        if any("|" in field for field in row):
            raise ValueError("pipe is reserved by the provider_c fixture format")
        return "|".join((SEGMENTS[record.resource_type], *row[1:]))
    raise ValueError("unknown provider")


def reference(value: dict, resource_type: str) -> str:
    prefix = f"{resource_type}/"
    ref = value["reference"]
    if not isinstance(ref, str) or not ref.startswith(prefix):
        raise ValueError(f"expected {resource_type} reference")
    return ref[len(prefix) :]


def decode(provider: str, line: str) -> Record:
    try:
        if provider == "provider_a":
            parts = next(csv.reader([line], strict=True))
        elif provider == "provider_b":
            obj = json.loads(line)
            quantity = obj.get("valueQuantity") or {}
            notes = obj.get("note", [])
            parts = [
                obj["resourceType"],
                obj["id"],
                reference(obj["subject"], "Patient"),
                reference(obj["encounter"], "Encounter") if obj.get("encounter") else "",
                obj["meta"]["lastUpdated"],
                obj["code"]["coding"][0]["code"] if obj.get("code") else "",
                quantity.get("value", ""),
                quantity.get("unit", ""),
                notes[0]["text"] if notes else "",
            ]
        elif provider == "provider_c":
            parts = line.rstrip("\r\n").split("|")
            parts[0] = RESOURCE_BY_SEGMENT[parts[0]]
        else:
            raise ValueError("unknown provider")
        kind, record_id, patient, encounter, recorded, code, value, unit, note = parts
        cleaned_fields = (record_id, patient, encounter, recorded, code, unit, note)
        if not all(isinstance(field, str) for field in cleaned_fields):
            raise ValueError("text fields must be strings")
        if kind not in SEGMENTS or not record_id.strip() or not patient.strip():
            raise ValueError("required identity field is missing or invalid")
        timestamp = datetime.fromisoformat(recorded)
        if timestamp.tzinfo is None:
            raise ValueError("event timestamp requires a timezone")
        if isinstance(value, bool):
            raise ValueError("boolean result value")
        number = None if value == "" else float(value)
        if number is not None and not math.isfinite(number):
            raise ValueError("non-finite result value")
        if kind == "Patient" and (patient != record_id or encounter):
            raise ValueError("invalid patient references")
        if kind == "Encounter" and encounter != record_id:
            raise ValueError("invalid encounter reference")
        if kind == "Observation":
            if not all(field.strip() for field in (encounter, code, unit)) or number is None:
                raise ValueError("observation requires encounter, code, value and unit")
        elif code or unit or number is not None:
            raise ValueError("unexpected observation fields")
        return Record(
            provider,
            kind,
            record_id,
            patient,
            encounter or None,
            timestamp.astimezone(UTC).isoformat(timespec="seconds"),
            code or None,
            number,
            unit or None,
            note or None,
        )
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, csv.Error) as exc:
        raise ValueError(f"{provider}: invalid source record ({exc})") from exc
