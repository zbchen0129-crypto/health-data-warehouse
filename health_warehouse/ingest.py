"""Send one generated dataset to AWS using both the batch and streaming paths."""

import argparse
import hashlib
import json
import time
from collections import defaultdict
from pathlib import Path

import boto3

from .sources import CSV_FIELDS, PROVIDERS
from .stream import MAX_PAYLOAD, RUN_ID, put_once, raw_bytes, raw_key

STREAM_ROWS_PER_PIECE = 128
MAX_BATCH_BYTES = 4 * 1024 * 1024
RETRY_ATTEMPTS = 8


def envelope(run: str, provider: str, shard: str, piece: int, lines: list[bytes]) -> bytes:
    prefix = json.dumps(
        {"run": run, "provider": provider, "shard": shard, "piece": piece},
        separators=(",", ":"),
    ).encode()
    return prefix[:-1] + b',"lines":[' + b",".join(lines) + b"]}"


def pieces(path: Path, run: str, provider: str):
    """Pack bounded envelopes while preserving provider shard identity and input order."""
    encoded: list[bytes] = []
    piece = 0
    size = len(envelope(run, provider, path.stem, piece, encoded))
    with path.open(encoding="utf-8", newline="") as stream:
        if provider == "provider_a" and stream.readline().rstrip("\r\n") != ",".join(CSV_FIELDS):
            raise ValueError(f"invalid CSV header in {path.name}")
        for line in stream:
            row = json.dumps(line.rstrip("\r\n"), ensure_ascii=False).encode()
            if encoded and (
                len(encoded) == STREAM_ROWS_PER_PIECE or size + len(row) + 1 > MAX_PAYLOAD
            ):
                yield piece, envelope(run, provider, path.stem, piece, encoded)
                piece += 1
                encoded = []
                size = len(envelope(run, provider, path.stem, piece, encoded))
            size += len(row) + bool(encoded)
            if size > MAX_PAYLOAD:
                raise ValueError(f"input row exceeds stream envelope limit in {path.name}")
            encoded.append(row)
    if encoded:
        yield piece, envelope(run, provider, path.stem, piece, encoded)


def publish(client, stream_name: str, records: list[dict]) -> None:
    pending = records
    for attempt in range(RETRY_ATTEMPTS):
        response = client.put_records(StreamName=stream_name, Records=pending)
        if len(response["Records"]) != len(pending):
            raise RuntimeError("Kinesis response does not match request")
        pending = [
            record
            for record, status in zip(pending, response["Records"], strict=True)
            if "ErrorCode" in status
        ]
        if not pending:
            return
        if attempt + 1 < RETRY_ATTEMPTS:
            time.sleep(min(2**attempt, 15))
    raise RuntimeError(f"Kinesis did not accept {len(pending)} records")


def wait_for_objects(s3, bucket: str, prefix: str, expected: dict, seconds: int) -> None:
    deadline = time.monotonic() + seconds
    paginator = s3.get_paginator("list_objects_v2")
    while True:
        actual = {
            obj["Key"]: obj["Size"]
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
            for obj in page.get("Contents", [])
        }
        if any(key not in expected or expected[key] != size for key, size in actual.items()):
            raise ValueError(f"unexpected raw objects at {prefix}; use a new run ID")
        if actual == expected:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{len(expected) - len(actual)} missing raw objects at {prefix}")
        time.sleep(2)


def ingest(
    s3,
    kinesis,
    source: Path,
    bucket: str,
    stream_name: str,
    run: str,
    stream_files: int,
    wait_seconds: int,
) -> dict:
    if not RUN_ID.fullmatch(run) or stream_files < 1 or wait_seconds < 1:
        raise ValueError("invalid run ID, stream file count or timeout")
    source = source.resolve()
    manifest = json.loads((source / "manifest.json").read_text(encoding="utf-8"))
    by_provider: dict[str, list[dict]] = defaultdict(list)
    for entry in manifest["files"]:
        by_provider[entry["provider"]].append(entry)
    if set(by_provider) != set(PROVIDERS):
        raise ValueError("the input manifest must contain all three providers")
    streaming_paths = {
        entry["path"] for files in by_provider.values() for entry in files[:stream_files]
    }
    if len(streaming_paths) == len(manifest["files"]):
        raise ValueError("generate more shards or select fewer stream files to exercise batch")
    expected: dict[str, dict[str, int]] = {"batch": {}, "stream": {}}
    rows = dict.fromkeys(expected, 0)
    pending = []
    pending_bytes = 0
    for entry in manifest["files"]:
        provider = entry["provider"]
        path = (source / entry["path"]).resolve()
        if path.parent != source / provider or path.suffix != "." + PROVIDERS[provider]:
            raise ValueError("invalid manifest source path")
        if path.stat().st_size != entry["bytes"]:
            raise ValueError(f"source file size differs from manifest: {path.name}")
        if entry["path"] not in streaming_paths:
            key = f"raw/batch/run={run}/{provider}/{path.name}"
            with path.open("rb") as body:
                digest = hashlib.file_digest(body, "sha256").hexdigest()
                body.seek(0)
                put_once(s3, bucket, key, body, digest)
            expected["batch"][key] = entry["bytes"]
            rows["batch"] += entry["rows"]
            continue
        for piece, payload in pieces(path, run, provider):
            key = raw_key(run, provider, path.stem, piece)
            msg = json.loads(payload)
            stored = raw_bytes(provider, msg["lines"])
            expected["stream"][key] = len(stored)
            rows["stream"] += len(msg["lines"])
            record_bytes = len(payload) + len(key)
            if pending and pending_bytes + record_bytes > MAX_BATCH_BYTES:
                publish(kinesis, stream_name, pending)
                pending, pending_bytes = [], 0
            pending.append({"Data": payload, "PartitionKey": key})
            pending_bytes += record_bytes
            if len(pending) == 500:
                publish(kinesis, stream_name, pending)
                pending, pending_bytes = [], 0
    if pending:
        publish(kinesis, stream_name, pending)
    if sum(rows.values()) != manifest["source_rows"]:
        raise ValueError("stream and batch row counts do not reconcile")
    for channel, objects in expected.items():
        wait_for_objects(s3, bucket, f"raw/{channel}/run={run}/", objects, wait_seconds)
    summary = {
        "run": run,
        "source_rows": manifest["source_rows"],
        "source_bytes": manifest["source_bytes"],
        "unique_rows_expected": manifest["unique_rows_expected"],
        "duplicate_rows_injected": manifest["duplicate_rows_injected"],
        "stream_rows": rows["stream"],
        "batch_rows": rows["batch"],
        "stream_objects": len(expected["stream"]),
        "batch_objects": len(expected["batch"]),
    }
    content = (json.dumps(summary, indent=2) + "\n").encode()
    put_once(s3, bucket, f"manifests/{run}.json", content, hashlib.sha256(content).hexdigest())
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--stream", required=True)
    parser.add_argument("--region", required=True)
    parser.add_argument("--run", required=True)
    parser.add_argument("--stream-files-per-provider", type=int, default=1)
    parser.add_argument("--wait-seconds", type=int, default=300)
    args = parser.parse_args()
    session = boto3.Session(region_name=args.region)
    summary = ingest(
        session.client("s3"),
        session.client("kinesis"),
        args.source,
        args.bucket,
        args.stream,
        args.run,
        args.stream_files_per_provider,
        args.wait_seconds,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
