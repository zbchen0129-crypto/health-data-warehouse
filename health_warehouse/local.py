"""Normalize a fixture dataset, run shared warehouse SQL, and publish local Parquet."""

import argparse
import json
import tempfile
from contextlib import closing
from pathlib import Path

import duckdb

from .sources import CSV_FIELDS, PROVIDERS, decode

SQL = Path(__file__).resolve().parents[1] / "sql"


def normalize(source: Path, manifest: dict, staged: Path) -> int:
    source = source.resolve()
    read_rows = 0
    with staged.open("w", encoding="utf-8") as normalized:
        for entry in manifest["files"]:
            provider = entry["provider"]
            path = (source / entry["path"]).resolve()
            if path.parent != source / provider or path.suffix != "." + PROVIDERS[provider]:
                raise ValueError("invalid manifest source path")
            with path.open(encoding="utf-8", newline="") as raw:
                if provider == "provider_a" and raw.readline().rstrip("\r\n") != ",".join(
                    CSV_FIELDS
                ):
                    raise ValueError(f"invalid CSV header in {path.name}")
                rows = 0
                for rows, line in enumerate(raw, 1):
                    try:
                        normalized.write(decode(provider, line).ndjson() + "\n")
                    except ValueError as exc:
                        raise ValueError(f"{path.name}, record {rows}: {exc}") from exc
                if rows != entry["rows"]:
                    raise ValueError(f"manifest row count differs for {path.name}")
                read_rows += rows
    return read_rows


def local_etl(source: Path, output: Path) -> dict:
    if output.exists():
        raise FileExistsError(f"choose a new output directory: {output}")
    manifest = json.loads((source / "manifest.json").read_text(encoding="utf-8"))
    output = output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent, prefix=".warehouse-") as work:
        workspace = Path(work)
        staged = workspace / "canonical.ndjson"
        rows = normalize(source, manifest, staged)
        with closing(duckdb.connect(str(workspace / "warehouse.duckdb"))) as conn:
            conn.execute("SET TimeZone = 'UTC'")
            canonical = conn.read_json(
                str(staged),
                columns={
                    "provider": "VARCHAR",
                    "resource_type": "VARCHAR",
                    "record_id": "VARCHAR",
                    "patient_id": "VARCHAR",
                    "encounter_id": "VARCHAR",
                    "event_ts": "TIMESTAMPTZ",
                    "code": "VARCHAR",
                    "result_value": "DOUBLE",
                    "result_unit": "VARCHAR",
                    "note": "VARCHAR",
                },
            )
            canonical.create_view("canonical_input")
            conn.execute("CREATE TABLE curated AS " + (SQL / "curated.sql").read_text())
            curated_rows, duplicate_keys, missing_keys = conn.execute(
                (SQL / "quality.sql").read_text()
            ).fetchone()
            report = {
                "source_rows": rows,
                "curated_rows": curated_rows,
                "duplicates_removed": rows - curated_rows,
                "duplicate_keys": duplicate_keys,
                "rows_missing_keys": missing_keys,
                "critical_null_rate": missing_keys / curated_rows if curated_rows else None,
            }
            if (
                rows != manifest["source_rows"]
                or curated_rows != manifest["unique_rows_expected"]
                or rows - curated_rows != manifest["duplicate_rows_injected"]
                or duplicate_keys
                or not curated_rows
                or report["critical_null_rate"] >= 0.01
            ):
                raise ValueError(f"local data quality failure: {json.dumps(report)}")
            result = workspace / "result"
            result.mkdir()
            conn.execute(
                "COPY curated TO $path (FORMAT PARQUET, PARTITION_BY (provider, date))",
                {"path": str(result / "curated")},
            )
            report["parquet_bytes"] = sum(part.stat().st_size for part in result.rglob("*.parquet"))
            (result / "quality.json").write_text(
                json.dumps(report, indent=2) + "\n", encoding="utf-8"
            )
        result.rename(output)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    options = parser.parse_args()
    print(json.dumps(local_etl(options.source, options.output), indent=2))


if __name__ == "__main__":
    main()
