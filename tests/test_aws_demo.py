import io
import json
import unittest
from datetime import date
from unittest.mock import Mock

from health_warehouse.aws_demo import glue_run
from health_warehouse.cost import cost


class EvidenceTests(unittest.TestCase):
    def test_successful_glue_run_loads_its_own_report(self):
        glue, s3 = Mock(), Mock()
        glue.start_job_run.return_value = {"JobRunId": "job-run-test"}
        glue.get_job_run.return_value = {"JobRun": {"JobRunState": "SUCCEEDED"}}
        s3.get_object.return_value = {"Body": io.BytesIO(json.dumps({"curated_rows": 5}).encode())}
        result = glue_run(glue, s3, "test-bucket", "job", "batch-run")
        execution = glue.start_job_run.call_args.kwargs["Arguments"]["--execution_id"]
        s3.get_object.assert_called_once_with(
            Bucket="test-bucket", Key=f"reports/batch-run/{execution}.json"
        )
        self.assertEqual(result, {"glue_job_id": "job-run-test", "curated_rows": 5})

    def test_cost_sums_pages_and_marks_unsettled_data(self):
        client = Mock()
        client.get_cost_and_usage.side_effect = [
            {
                "NextPageToken": "page-2",
                "ResultsByTime": [{"Estimated": False, "Groups": [self.charge("Glue", "0.20")]}],
            },
            {"ResultsByTime": [{"Estimated": True, "Groups": [self.charge("Glue", "0.30")]}]},
        ]
        result = cost(client, "synthetic", date(2025, 1, 1), date(2025, 1, 3))
        self.assertEqual(result["total"], "0.50")
        self.assertTrue(result["estimated"])
        self.assertEqual(client.get_cost_and_usage.call_args.kwargs["NextPageToken"], "page-2")

    def test_no_tagged_billing_data_does_not_report_zero_cost(self):
        client = Mock()
        client.get_cost_and_usage.return_value = {"ResultsByTime": []}
        result = cost(client, "synthetic", date(2025, 1, 1), date(2025, 1, 3))
        self.assertIsNone(result["total"])

    @staticmethod
    def charge(service: str, amount: str) -> dict:
        return {"Keys": [service], "Metrics": {"UnblendedCost": {"Amount": amount, "Unit": "USD"}}}


if __name__ == "__main__":
    unittest.main()
