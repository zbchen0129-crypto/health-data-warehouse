import json
import tempfile
import unittest
from pathlib import Path

import duckdb

from health_warehouse.generate import generate
from health_warehouse.local import local_etl
from health_warehouse.sources import Record, decode, encode


class SourceContractTests(unittest.TestCase):
    def test_round_trip_each_provider(self):
        for provider in ("provider_a", "provider_b", "provider_c"):
            with self.subTest(provider=provider):
                record = Record(
                    provider,
                    "Observation",
                    "obs-1",
                    "pat-1",
                    "enc-1",
                    "2025-01-01T00:00:00+00:00",
                    "718-7",
                    0.0,
                    "g/dL",
                    'Synthetic, "note"',
                )
                self.assertEqual(decode(provider, encode(record)), record)

    def test_reject_bad_values(self):
        for line in (
            "OBX|o|p|e|2025-01-01T00:00:00|718-7|11|g/dL|",
            "OBX|o|p||2025-01-01T00:00:00Z|718-7|11|g/dL|",
            "OBX|o|p|e|2025-01-01T00:00:00Z|718-7|NaN|g/dL|",
            "PID|o|p||2025-01-01T00:00:00Z||||",
        ):
            with self.subTest(line=line), self.assertRaises(ValueError):
                decode("provider_c", line)


class LocalWarehouseTests(unittest.TestCase):
    def test_generate_deduplicate_and_read_partitioned_parquet(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            source, output = base / "source", base / "output"
            manifest = generate(source, rows=231, seed=5, shard_rows=7, note_bytes=60)
            self.assertEqual(
                manifest["source_bytes"],
                sum(path.stat().st_size for path in source.glob("*/*")),
            )
            self.assertEqual(manifest["source_rows"], 231)
            self.assertEqual(manifest["duplicate_rows_injected"], 2)
            report = local_etl(source, output)
            self.assertEqual(report["curated_rows"], 229)
            self.assertEqual(report["duplicates_removed"], 2)
            self.assertEqual(report["duplicate_keys"], 0)
            with duckdb.connect() as conn:
                provider_rows = conn.execute(
                    "SELECT provider, count(*) FROM read_parquet(?) GROUP BY provider",
                    [str(output / "curated/**/*.parquet")],
                ).fetchall()
                self.assertEqual(len(provider_rows), 3)
                self.assertEqual(sum(rows for _, rows in provider_rows), 229)

    def test_bad_reconciliation_does_not_publish_output(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            source, output = base / "source", base / "output"
            manifest = generate(source, rows=100, seed=5, shard_rows=100, note_bytes=0)
            manifest["unique_rows_expected"] = 97
            (source / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "data quality failure"):
                local_etl(source, output)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
