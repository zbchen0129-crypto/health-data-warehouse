import base64
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from botocore.exceptions import ClientError

from health_warehouse.generate import generate
from health_warehouse.ingest import ingest, pieces, publish
from health_warehouse.stream import MAX_PAYLOAD, deliver


class MemoryS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, *, Bucket, Key, Body, Metadata, IfNoneMatch):
        assert IfNoneMatch == "*"
        if (Bucket, Key) in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        body = Body if isinstance(Body, bytes) else Body.read()
        self.objects[Bucket, Key] = body, Metadata

    def head_object(self, *, Bucket, Key):
        return {"Metadata": self.objects[Bucket, Key][1]}

    def get_paginator(self, _):
        return self

    def paginate(self, *, Bucket, Prefix):
        yield {
            "Contents": [
                {"Key": key, "Size": len(body)}
                for (bucket, key), (body, _) in self.objects.items()
                if bucket == Bucket and key.startswith(Prefix)
            ]
        }


class MemoryStream:
    def __init__(self, s3, bucket):
        self.s3 = s3
        self.bucket = bucket

    def put_records(self, *, StreamName, Records):
        event = {
            "Records": [
                {
                    "kinesis": {
                        "sequenceNumber": str(index),
                        "data": base64.b64encode(record["Data"]).decode(),
                    }
                }
                for index, record in enumerate(Records)
            ]
        }
        response = deliver(event, self.s3, self.bucket)
        if response["batchItemFailures"]:
            raise AssertionError(response)
        return {"Records": [{"SequenceNumber": str(i)} for i in range(len(Records))]}


class IngestTests(unittest.TestCase):
    def test_two_channels_and_replay(self):
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "raw"
            fixture = generate(source, 600, 42, 50, 750)
            bucket = "fixture-warehouse"
            s3 = MemoryS3()
            kinesis = MemoryStream(s3, bucket)
            args = (s3, kinesis, source, bucket, "raw", "test-run", 1, 1)
            result = ingest(*args)
            self.assertGreater(result["stream_rows"], 0)
            self.assertGreater(result["batch_rows"], 0)
            self.assertEqual(result["stream_rows"] + result["batch_rows"], fixture["source_rows"])
            snapshot = s3.objects.copy()
            self.assertEqual(ingest(*args), result)
            self.assertEqual(s3.objects, snapshot)
            batch_keys = [key for _, key in snapshot if "raw/batch/" in key]
            self.assertEqual(len(batch_keys), result["batch_objects"])
            stream_keys = [key for _, key in snapshot if "raw/stream/" in key]
            self.assertEqual(len(stream_keys), result["stream_objects"])
            manifest = json.loads(snapshot[bucket, "manifests/test-run.json"][0])
            self.assertEqual(manifest, result)

    def test_envelopes_stay_below_byte_cap_with_escaped_input(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "part-00000.jsonl"
            row = json.dumps({"note": '"' * 16_384})
            path.write_text((row + "\n") * 50, encoding="utf-8")
            output = list(pieces(path, "test-run", "provider_b"))
            self.assertGreater(len(output), 1)
            self.assertTrue(all(len(payload) <= MAX_PAYLOAD for _, payload in output))
            self.assertEqual(
                [line for _, payload in output for line in json.loads(payload)["lines"]],
                [row] * 50,
            )

    def test_partial_publish_only_retries_unsent_records(self):
        class Client:
            def __init__(self):
                self.requests = []

            def put_records(self, *, StreamName, Records):
                self.requests.append(Records)
                if len(self.requests) == 1:
                    return {
                        "Records": [{}, {"ErrorCode": "ProvisionedThroughputExceededException"}]
                    }
                return {"Records": [{}]}

        client = Client()
        records = [{"Data": b"first"}, {"Data": b"second"}]
        with patch("health_warehouse.ingest.time.sleep"):
            publish(client, "raw", records)
        self.assertEqual(client.requests, [records, records[1:]])

    def test_conflicting_record_is_reported_as_failed(self):
        s3 = MemoryS3()
        msg = {"run": "test", "provider": "provider_c", "shard": "part-00000", "piece": 0}
        for sequence, line in enumerate(("11", "12")):
            msg["lines"] = [f"OBX|o|p|e|2025-01-01T00:00:00Z|718-7|{line}|g/dL|"]
            event = {
                "Records": [
                    {
                        "kinesis": {
                            "sequenceNumber": str(sequence),
                            "data": base64.b64encode(json.dumps(msg).encode()).decode(),
                        }
                    }
                ]
            }
            response = deliver(event, s3, "warehouse")
            expected = [{"itemIdentifier": "1"}] if sequence else []
            self.assertEqual(response["batchItemFailures"], expected)
        self.assertEqual(len(s3.objects), 1)
        self.assertEqual(json.loads(next(iter(s3.objects.values()))[0])["result_value"], 11.0)


if __name__ == "__main__":
    unittest.main()
