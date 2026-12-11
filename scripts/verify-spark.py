"""Verify mixed-channel Spark ETL and compare its full result with DuckDB."""

import argparse
import json
from pathlib import Path

import duckdb

from health_warehouse.generate import generate
from health_warehouse.ingest import pieces
from health_warehouse.local import local_etl
from health_warehouse.sources import PROVIDERS
from health_warehouse.spark_etl import local
from health_warehouse.stream import raw_bytes


def compare(outputs: list[Path]) -> None:
    with duckdb.connect() as conn:
        for index, output in enumerate(outputs):
            conn.read_parquet(
                str(output.resolve() / "**/*.parquet"), hive_partitioning=True
            ).create_view(f"output_{index}")
        columns = ", ".join(sorted(conn.table("output_0").columns))
        for index in range(1, len(outputs)):
            for left, right in ((0, index), (index, 0)):
                count = conn.execute(
                    f"SELECT COUNT(*) FROM (SELECT {columns} FROM output_{left} "
                    f"EXCEPT ALL SELECT {columns} FROM output_{right})"
                ).fetchone()[0]
                if count:
                    raise ValueError(f"{count} rows differ between outputs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_directory", type=Path)
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--repeat", action="store_true", help="run Spark a second time")
    options = parser.parse_args()
    base = options.run_directory
    source = base / "source"
    duckdb_output = base / "duckdb"
    manifest = generate(source, options.rows, 42, 1000, 750)
    duck = local_etl(source, duckdb_output)
    stream = base / "stream"
    for provider in PROVIDERS:
        batch = sorted((source / provider).iterdir())
        if len(batch) < 2:
            raise ValueError("use a larger run so every provider has both channels")
        first = batch[0]
        channel = stream / provider
        channel.mkdir(parents=True)
        for index, payload in pieces(first, "local-spark-test", provider):
            message = json.loads(payload)
            (channel / f"{index:06}.jsonl").write_bytes(raw_bytes(provider, message["lines"]))
        first.unlink()
    spark_outputs = [base / "spark"]
    spark = local(source, spark_outputs[0], stream)
    report = {"raw": manifest["source_rows"], "duckdb": duck, "spark": spark}
    if options.repeat:
        spark_outputs.append(base / "spark-replay")
        report["spark_replay"] = local(source, spark_outputs[1], stream, previous=spark_outputs[0])
    compare([duckdb_output / "curated", *spark_outputs])
    report["symmetric_row_difference"] = 0
    (base / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
