import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from health_warehouse.generate import generate
from health_warehouse.local import local_etl
from health_warehouse.queries import local, quantile
from health_warehouse.spark_etl import publish_catalog


class WarehouseQueriesTests(unittest.TestCase):
    def test_shared_queries_execute_against_curated_parquet(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            generate(root / "raw", 1000, 42, 100, 750)
            local_etl(root / "raw", root / "result")
            report = local(root / "result/curated", 3)
        self.assertEqual(report["rows"], 990)
        self.assertEqual(len(report["queries"]), 5)
        for result in report["queries"].values():
            self.assertEqual(len(result["milliseconds"]), 3)
            self.assertTrue(result["sample"])
        self.assertTrue(all(row[2:] == (0, 0) for row in report["queries"]["05_quality"]["sample"]))

    def test_catalog_publishes_one_immutable_location(self):
        glue = Mock()
        glue.get_table.return_value = {
            "Table": {
                "Name": "health_records",
                "VersionId": "42",
                "StorageDescriptor": {"Location": "s3://old/"},
                "Parameters": {"projection.enabled": "true"},
            }
        }
        publish_catalog(glue, "fixture", "health_records", "run-9", "s3://test/output/")
        args = glue.update_table.call_args.kwargs
        table = args["TableInput"]
        self.assertEqual(table["StorageDescriptor"]["Location"], "s3://test/output/")
        self.assertEqual(
            table["Parameters"]["storage.location.template"],
            "s3://test/output/provider=${provider}/date=${date}/",
        )
        self.assertEqual(table["Parameters"]["warehouse_run"], "run-9")
        self.assertEqual(table["Parameters"]["projection.enabled"], "true")
        self.assertNotIn("VersionId", table)

    def test_nearest_rank_p95_for_athena_trials(self):
        self.assertEqual(quantile([200, 100, 300], 0.95), 300)


if __name__ == "__main__":
    unittest.main()
