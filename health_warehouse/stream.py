"""Kinesis delivery handler. Persist original provider shards in S3 raw."""

import base64
import hashlib
import json
import logging
import os
import re

from botocore.exceptions import ClientError

from .sources import CSV_FIELDS, PROVIDERS

LOG = logging.getLogger(__name__)
RUN_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
SHARD = re.compile(r"part-[0-9]{5,}")
MAX_PAYLOAD = 128 * 1024


def raw_key(run_id: str, provider: str, shard: str, piece: int) -> str:
    if (
        not isinstance(run_id, str)
        or not RUN_ID.fullmatch(run_id)
        or provider not in PROVIDERS
        or not SHARD.fullmatch(shard)
        or type(piece) is not int
        or not 0 <= piece < 1_000_000
    ):
        raise ValueError("invalid stream object identity")
    return f"raw/stream/run={run_id}/{provider}/{shard}/{piece:06}.{PROVIDERS[provider]}"


def put_once(s3, bucket: str, key: str, body, digest: str) -> None:
    """Retrying the same object is safe. Conflicting content requires a new run ID."""
    try:
        s3.put_object(
            Bucket=bucket, Key=key, Body=body, Metadata={"sha256": digest}, IfNoneMatch="*"
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {"412", "PreconditionFailed"}:
            raise
        existing = s3.head_object(Bucket=bucket, Key=key)
        if existing["Metadata"].get("sha256") != digest:
            raise ValueError(f"run already contains different data at {key}") from exc


def raw_bytes(provider: str, lines: list[str]) -> bytes:
    if not lines or not all(
        isinstance(line, str) and line and "\r" not in line and "\n" not in line for line in lines
    ):
        raise ValueError("stream records require nonempty single-line source rows")
    header = ",".join(CSV_FIELDS) + "\n" if provider == "provider_a" else ""
    return (header + "\n".join(lines) + "\n").encode()


def deliver(event: dict, s3, bucket: str) -> dict:
    failures = []
    for item in event["Records"]:
        sequence = item["kinesis"]["sequenceNumber"]
        try:
            payload = base64.b64decode(item["kinesis"]["data"], validate=True)
            if len(payload) > MAX_PAYLOAD:
                raise ValueError("stream record exceeds envelope limit")
            msg = json.loads(payload)
            key = raw_key(msg["run"], msg["provider"], msg["shard"], msg["piece"])
            if not isinstance(msg["lines"], list):
                raise ValueError("invalid source rows in stream envelope")
            body = raw_bytes(msg["provider"], msg["lines"])
            put_once(s3, bucket, key, body, hashlib.sha256(body).hexdigest())
        except (AttributeError, ClientError, KeyError, TypeError, ValueError) as exc:
            LOG.error("raw_delivery_failed sequence=%s kind=%s", sequence, type(exc).__name__)
            failures.append({"itemIdentifier": sequence})
    return {"batchItemFailures": failures}


def handler(event, _context):
    import boto3

    return deliver(event, boto3.client("s3"), os.environ["RAW_BUCKET"])
