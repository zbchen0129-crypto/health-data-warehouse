"""Run a deployed AWS warehouse from synthetic input to Athena queries."""

import argparse
import json
import subprocess
import time
import uuid
from pathlib import Path

import boto3

from .generate import generate
from .ingest import ingest
from .queries import athena
from .stream import RUN_ID


def glue_run(glue, s3, bucket: str, job_name: str, run: str) -> dict:
    execution = uuid.uuid4().hex
    job_id = glue.start_job_run(
        JobName=job_name, Arguments={"--run_id": run, "--execution_id": execution}
    )["JobRunId"]
    expires = time.monotonic() + 30 * 60
    while True:
        state = glue.get_job_run(JobName=job_name, RunId=job_id)["JobRun"]
        if state["JobRunState"] == "SUCCEEDED":
            break
        if state["JobRunState"] in {"FAILED", "ERROR", "STOPPED", "TIMEOUT", "EXPIRED"}:
            raise RuntimeError(f"Glue {job_id}: {state.get('ErrorMessage', state['JobRunState'])}")
        if time.monotonic() >= expires:
            glue.batch_stop_job_run(JobName=job_name, JobRunIds=[job_id])
            raise TimeoutError(f"Glue job {job_id} exceeded the client deadline")
        time.sleep(5)
    with s3.get_object(Bucket=bucket, Key=f"reports/{run}/{execution}.json")["Body"] as report:
        summary = json.load(report)
    return {"glue_job_id": job_id, **summary}


def terraform_outputs(directory: Path) -> dict:
    command = ["terraform", f"-chdir={directory}", "output", "-json"]
    values = json.loads(subprocess.run(command, check=True, capture_output=True, text=True).stdout)
    return {name: entry["value"] for name, entry in values.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_directory", type=Path)
    parser.add_argument("--run", required=True)
    parser.add_argument("--region", required=True)
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--shard-rows", type=int, default=1000)
    parser.add_argument("--terraform-dir", type=Path, default=Path("terraform"))
    options = parser.parse_args()
    if not RUN_ID.fullmatch(options.run):
        parser.error("invalid run ID")
    outputs = terraform_outputs(options.terraform_dir)
    session = boto3.Session(region_name=options.region)
    s3 = session.client("s3")
    bucket, job = outputs["warehouse_bucket"], outputs["etl_job"]
    source = options.run_directory / "raw"
    generate(source, options.rows, 42, options.shard_rows, 750)
    ingestion = ingest(
        s3, session.client("kinesis"), source, bucket, outputs["raw_stream"], options.run, 1, 300
    )
    glue = session.client("glue")
    first = glue_run(glue, s3, bucket, job, options.run)
    second = glue_run(glue, s3, bucket, job, options.run)
    if first["curated_rows"] != second["curated_rows"] or not second.get(
        "compared_previous_snapshot"
    ):
        raise ValueError("failed to verify Glue idempotence")
    queries = athena(
        session.client("athena"), outputs["catalog_database"], outputs["athena_workgroup"], 3
    )
    report = {
        "ingestion": ingestion,
        "first_etl": first,
        "replay_etl": second,
        "athena": queries,
        "athena_p95_target_met": all(
            query["p95_ms"] < 5000 for query in queries["queries"].values()
        ),
    }
    text = json.dumps(report, indent=2)
    (options.run_directory / "aws-report.json").write_text(text + "\n")
    print(text)
    if not report["athena_p95_target_met"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
