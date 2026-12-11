"""Execute the repository's five analytical queries in DuckDB or Athena."""

import argparse
import json
import math
import time
from pathlib import Path

FILES = tuple(sorted((Path(__file__).resolve().parents[1] / "sql/queries").glob("*.sql")))


def quantile(samples: list[float], fraction: float) -> float:
    if not samples or not 0 < fraction <= 1:
        raise ValueError("quantile requires samples and a fraction in (0, 1]")
    return sorted(samples)[math.ceil(fraction * len(samples)) - 1]


def local(path: Path, runs: int) -> dict:
    import duckdb

    parts = list(path.rglob("*.parquet"))
    if not parts:
        raise ValueError("no partitioned Parquet found")
    report = {"engine": "duckdb", "parquet_bytes": sum(p.stat().st_size for p in parts)}
    queries = {}
    with duckdb.connect() as conn:
        conn.read_parquet(str(path / "**/*.parquet"), hive_partitioning=True).create_view(
            "health_records"
        )
        report["rows"] = conn.execute("SELECT COUNT(*) FROM health_records").fetchone()[0]
        for file in FILES:
            sql = file.read_text()
            samples = []
            for _ in range(runs):
                now = time.perf_counter()
                result = conn.execute(sql).fetchall()
                samples.append((time.perf_counter() - now) * 1000)
            queries[file.stem] = {
                "milliseconds": samples,
                "p95_ms": quantile(samples, 0.95),
                "sample": result[:5],
            }
    report["queries"] = queries
    return report


def athena_run(client, sql: str, database: str, workgroup: str) -> dict:
    begin = time.monotonic()
    query_id = client.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        WorkGroup=workgroup,
        ResultReuseConfiguration={"ResultReuseByAgeConfiguration": {"Enabled": False}},
    )["QueryExecutionId"]
    while True:
        execution = client.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        status = execution["Status"]
        if status["State"] == "SUCCEEDED":
            elapsed = (time.monotonic() - begin) * 1000
            break
        if status["State"] in {"FAILED", "CANCELLED"}:
            raise RuntimeError(f"Athena {query_id}: {status.get('StateChangeReason', status)}")
        if time.monotonic() - begin >= 120:
            client.stop_query_execution(QueryExecutionId=query_id)
            raise TimeoutError(f"Athena query {query_id} exceeded the deadline")
        time.sleep(0.2)
    sample = client.get_query_results(QueryExecutionId=query_id, MaxResults=6)["ResultSet"]["Rows"]
    stats = execution["Statistics"]
    return {
        "query_id": query_id,
        "wall_ms": elapsed,
        "athena_total_ms": stats["TotalExecutionTimeInMillis"],
        "engine_ms": stats["EngineExecutionTimeInMillis"],
        "bytes_scanned": stats["DataScannedInBytes"],
        "sample": [[column.get("VarCharValue") for column in row["Data"]] for row in sample],
    }


def athena(client, database: str, workgroup: str, runs: int) -> dict:
    queries = {}
    for file in FILES:
        sql = file.read_text()
        samples = [athena_run(client, sql, database, workgroup) for _ in range(runs)]
        queries[file.stem] = {
            "p95_ms": quantile([sample["wall_ms"] for sample in samples], 0.95),
            "samples": samples,
        }
    return {"engine": "athena", "queries": queries}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    on_local = commands.add_parser("local")
    on_local.add_argument("parquet", type=Path)
    on_aws = commands.add_parser("athena")
    for option in ("region", "database", "workgroup"):
        on_aws.add_argument("--" + option, required=True)
    for command in (on_local, on_aws):
        command.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    if args.command == "local":
        report = local(args.parquet, args.runs)
    else:
        import boto3

        report = athena(
            boto3.client("athena", region_name=args.region),
            args.database,
            args.workgroup,
            args.runs,
        )
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
