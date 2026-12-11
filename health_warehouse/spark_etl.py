"""Apply the warehouse transform using Spark in Glue or on the local fixture dataset."""

import argparse
import json
import os
import re
import sys
from collections.abc import Iterator
from dataclasses import astuple
from pathlib import Path

from .sources import CSV_FIELDS, PROVIDERS, Record, decode

SOURCE = re.compile(r"/(provider_[abc])/")
CSV_HEADER = ",".join(CSV_FIELDS)
CANONICAL_SCHEMA = """
provider STRING, resource_type STRING, record_id STRING, patient_id STRING,
encounter_id STRING, event_ts STRING, code STRING, result_value DOUBLE,
result_unit STRING, note STRING
"""


def to_records(rows: Iterator, channel: str) -> Iterator[tuple]:
    for row in rows:
        provider_match = SOURCE.search(row.source)
        if provider_match is None:
            raise ValueError("no provider in input object path")
        provider = provider_match.group(1)
        if channel == "batch":
            if provider == "provider_a" and row.value == CSV_HEADER:
                continue
            yield astuple(decode(provider, row.value))
        else:
            record = Record(**json.loads(row.value))
            if record.provider != provider:
                raise ValueError("provider disagrees with stream path")
            yield astuple(record)


def transform(spark, sources: dict[str, list[str]], output: str, manifest: dict, sql: dict) -> dict:
    from pyspark import StorageLevel
    from pyspark.sql import functions as f

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")

    streams = []
    for channel, paths in sources.items():
        rows = (
            spark.read.option("recursiveFileLookup", "true")
            .text(paths)
            .withColumn("source", f.input_file_name())
        )
        if channel == "batch":
            records = rows.rdd.mapPartitions(lambda part: to_records(part, "batch"))
        elif channel == "stream":
            records = rows.rdd.mapPartitions(lambda part: to_records(part, "stream"))
        else:
            raise ValueError(f"unknown raw channel {channel}")
        streams.append(spark.createDataFrame(records, CANONICAL_SCHEMA))

    canonical = streams[0]
    for stream in streams[1:]:
        canonical = canonical.unionByName(stream)
    canonical.persist(StorageLevel.DISK_ONLY)
    canonical.createOrReplaceTempView("canonical_input")
    curated = spark.sql(sql["curated"]).persist(StorageLevel.DISK_ONLY)
    curated.createOrReplaceTempView("curated")
    try:
        source_rows = canonical.count()
        result = spark.sql(sql["quality"]).first().asDict()
        curated_rows = result["curated_rows"]
        result.update(
            source_rows=source_rows,
            duplicates_removed=source_rows - curated_rows,
            critical_null_rate=result["rows_missing_keys"] / curated_rows if curated_rows else None,
        )
        if (
            source_rows != manifest["source_rows"]
            or curated_rows != manifest["unique_rows_expected"]
            or result["duplicates_removed"] != manifest["duplicate_rows_injected"]
            or result["duplicate_keys"]
            or not curated_rows
            or result["critical_null_rate"] >= 0.01
        ):
            raise ValueError(f"Spark quality failure: {json.dumps(result)}")
        curated.write.mode("errorifexists").partitionBy("provider", "date").parquet(output)
        return result
    finally:
        curated.unpersist()
        canonical.unpersist()


def local(source: Path, output: Path, stream: Path | None, previous: Path | None = None) -> dict:
    from pyspark.sql import SparkSession

    source = source.resolve()
    output = output.resolve()
    if output.exists():
        raise FileExistsError(output)
    manifest = json.loads((source / "manifest.json").read_text())
    directory = Path(__file__).resolve().parents[1] / "sql"
    sources = {"batch": [str(source / provider) for provider in PROVIDERS]}
    if stream:
        sources["stream"] = [str(stream.resolve())]
    sql = {name: (directory / f"{name}.sql").read_text() for name in ("curated", "quality")}
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("health-warehouse-local")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    try:
        report = transform(spark, sources, str(output), manifest, sql)
        if previous is not None:
            assert_replay(spark, str(previous.resolve()), str(output))
            report["compared_previous_snapshot"] = True
        return report
    finally:
        spark.stop()


def glue() -> None:
    import boto3
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    from .stream import RUN_ID

    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "bucket",
            "run_id",
            "execution_id",
            "sql_prefix",
            "catalog_database",
            "catalog_table",
        ],
    )
    run_id = args["run_id"]
    execution = args["execution_id"]
    if not RUN_ID.fullmatch(run_id) or not re.fullmatch(r"[0-9a-f]{32}", execution):
        raise ValueError("invalid run or execution ID")
    bucket = args["bucket"]
    s3 = boto3.client("s3")

    def read(key: str) -> str:
        with s3.get_object(Bucket=bucket, Key=key)["Body"] as stream:
            return stream.read().decode()

    manifest = json.loads(read(f"manifests/{run_id}.json"))
    sql = {name: read(f"{args['sql_prefix']}/{name}.sql") for name in ("curated", "quality")}
    sources = {
        channel: [f"s3://{bucket}/raw/{channel}/run={run_id}/"] for channel in ("batch", "stream")
    }
    output = f"s3://{bucket}/curated/runs/{run_id}/{execution}/"
    context = GlueContext(SparkContext.getOrCreate())
    job = Job(context)
    job.init(args["JOB_NAME"], args)
    report = transform(context.spark_session, sources, output, manifest, sql)
    report["curated_location"] = output
    catalog = boto3.client("glue")
    table = catalog.get_table(DatabaseName=args["catalog_database"], Name=args["catalog_table"])[
        "Table"
    ]
    if table["Parameters"].get("warehouse_run") == run_id:
        assert_replay(context.spark_session, table["StorageDescriptor"]["Location"], output)
        report["compared_previous_snapshot"] = True
    s3.put_object(
        Bucket=bucket,
        Key=f"reports/{run_id}/{execution}.json",
        Body=json.dumps(report).encode(),
        ContentType="application/json",
    )
    publish_catalog(catalog, args["catalog_database"], args["catalog_table"], run_id, output)
    print(json.dumps(report))
    job.commit()


def assert_replay(spark, previous: str, current: str) -> None:
    prior = spark.read.parquet(previous)
    latest = spark.read.parquet(current).select(*prior.columns)
    if prior.exceptAll(latest).limit(1).count() or latest.exceptAll(prior).limit(1).count():
        raise ValueError("replayed input produced a different curated snapshot")


def publish_catalog(client, database: str, name: str, run_id: str, location: str) -> None:
    table = client.get_table(DatabaseName=database, Name=name)["Table"]
    fields = (
        "Name",
        "Description",
        "TableType",
        "StorageDescriptor",
        "PartitionKeys",
        "Parameters",
    )
    updated = {key: table[key] for key in fields if key in table}
    updated["StorageDescriptor"] = dict(updated["StorageDescriptor"], Location=location)
    updated["Parameters"] = {
        **updated["Parameters"],
        "storage.location.template": location + "provider=${provider}/date=${date}/",
        "warehouse_run": run_id,
    }
    client.update_table(DatabaseName=database, TableInput=updated, SkipArchive=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--stream", type=Path, help="directory containing normalized Kinesis shards"
    )
    options = parser.parse_args()
    print(json.dumps(local(options.source, options.output, options.stream), indent=2))


if __name__ == "__main__":
    main()
