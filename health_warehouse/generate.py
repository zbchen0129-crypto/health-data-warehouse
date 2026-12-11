"""Write sharded synthetic fixtures and a manifest without loading the dataset in memory."""

import argparse
import json
import random
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TextIO

from .sources import CSV_FIELDS, PROVIDERS, Record, encode

START = datetime(2025, 1, 1, tzinfo=UTC)
TESTS = (
    ("718-7", "g/dL", 10.0, 17.0),
    ("2345-7", "mg/dL", 65.0, 130.0),
    ("4548-4", "%", 4.0, 9.0),
)
SYNTHETIC_NOTE = (
    "Synthetic fixture for warehouse integration testing. "
    "The source emits de-identified resource-shaped records and simulated encounter history. "
    "Measurements are generated solely for query and data quality demonstrations. "
)


@dataclass
class Shard:
    path: Path
    stream: TextIO
    rows: int = 0


def fixture(index: int, rng: random.Random, note_bytes: int) -> Record:
    group, slot = divmod(index, 5)
    provider = tuple(PROVIDERS)[group % len(PROVIDERS)]
    patient = f"patient-{group}"
    encounter = f"encounter-{group}"
    day = (group // len(PROVIDERS)) % 30
    event_ts = START + timedelta(days=day, minutes=(group // 30) % 1400 + slot)
    suffix = f"Synthetic encounter reference {group}. "
    note = (suffix + SYNTHETIC_NOTE * (note_bytes // len(SYNTHETIC_NOTE) + 1))[:note_bytes]
    fields = {
        "provider": provider,
        "patient_id": patient,
        "event_ts": event_ts.isoformat(timespec="seconds"),
        "note": note or None,
    }
    if slot == 0:
        return Record(
            **fields,
            resource_type="Patient",
            record_id=patient,
            encounter_id=None,
            code=None,
            result_value=None,
            result_unit=None,
        )
    if slot == 1:
        return Record(
            **fields,
            resource_type="Encounter",
            record_id=encounter,
            encounter_id=encounter,
            code=None,
            result_value=None,
            result_unit=None,
        )
    code, unit, low, high = TESTS[(group + slot) % len(TESTS)]
    return Record(
        **fields,
        resource_type="Observation",
        record_id=f"observation-{index}",
        encounter_id=encounter,
        code=code,
        result_value=round(rng.uniform(low, high), 2),
        result_unit=unit,
    )


def generate(output: Path, rows: int, seed: int, shard_rows: int, note_bytes: int) -> dict:
    if rows < 11 or shard_rows < 1 or not 0 <= note_bytes <= 16_384:
        raise ValueError("use at least 11 rows, a positive shard size and 0–16384 note bytes")
    duplicate_rows = rows // 100
    unique_rows = rows - duplicate_rows
    output.mkdir(parents=True, exist_ok=False)
    rng = random.Random(seed)
    counts = dict.fromkeys(PROVIDERS, 0)
    files = []
    shards: dict[str, Shard] = {}
    with ExitStack() as stack:
        for index in range(unique_rows):
            record = fixture(index, rng, note_bytes)
            provider = record.provider
            line = encode(record)
            repeat = (
                index + 1
            ) * duplicate_rows // unique_rows - index * duplicate_rows // unique_rows
            for _ in range(1 + repeat):
                current = shards.get(provider)
                if current is None or current.rows == shard_rows:
                    if current is not None:
                        current.stream.close()
                    part = counts[provider] // shard_rows
                    path = output / f"{provider}/part-{part:05}.{PROVIDERS[provider]}"
                    path.parent.mkdir(exist_ok=True)
                    stream = stack.enter_context(path.open("w", encoding="utf-8", newline=""))
                    if provider == "provider_a":
                        stream.write(",".join(CSV_FIELDS) + "\n")
                    current = shards[provider] = Shard(path, stream)
                    files.append((provider, current))
                current.stream.write(line + "\n")
                current.rows += 1
                counts[provider] += 1
    manifest = {
        "seed": seed,
        "source_rows": sum(counts.values()),
        "unique_rows_expected": unique_rows,
        "duplicate_rows_injected": duplicate_rows,
        "providers": counts,
        "files": [
            {
                "provider": provider,
                "path": shard.path.relative_to(output).as_posix(),
                "rows": shard.rows,
                "bytes": shard.path.stat().st_size,
            }
            for provider, shard in files
        ],
    }
    manifest["source_bytes"] = sum(entry["bytes"] for entry in manifest["files"])
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for the fixture run")
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--shard-rows", type=int, default=100_000)
    parser.add_argument("--note-bytes", type=int, default=750)
    options = parser.parse_args()
    manifest = generate(
        options.output, options.rows, options.seed, options.shard_rows, options.note_bytes
    )
    print(json.dumps({key: value for key, value in manifest.items() if key != "files"}, indent=2))


if __name__ == "__main__":
    main()
