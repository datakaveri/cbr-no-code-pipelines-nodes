"""Offline smoke tests for the built wide-table node; no platform credentials needed."""

import contextlib
import importlib
import io
import json
import unittest
from unittest.mock import MagicMock, patch

import polars as pl

import transform


class WideTableNodeTests(unittest.TestCase):
    def test_missing_or_blank_column_type_keeps_description_labels(self):
        for value in (None, "", "   "):
            with self.subTest(value=value):
                self.assertEqual(transform.parse_column_type(value), "source_field_description")

    def test_accepts_both_label_options(self):
        for value in ("source_field_description", "source_field_name"):
            with self.subTest(value=value):
                self.assertEqual(transform.parse_column_type(f" {value} "), value)

    def test_rejects_unknown_labels_before_authenticating(self):
        context = {
            "node": {"name": "wide_export"},
            "config": {"column_type": "unknown_label"},
            "output": {"files": []},
        }
        with (
            patch.object(transform, "parse_context", return_value=context),
            patch.object(transform, "build_authenticated_client") as authenticate,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(ValueError, "Column Type must be one of"):
                transform.main()
            authenticate.assert_not_called()

    def test_node_writes_and_uploads_both_column_types_and_legacy_default(self):
        aggregate_module = importlib.import_module("cbr_data_access.aggregate")
        for configured in (None, "source_field_description", "source_field_name"):
            expected = configured or "source_field_description"
            expected_label = "MMSE total score" if expected == "source_field_description" else "mmse_total"
            with self.subTest(column_type=configured):
                config = {"name": "wide_export", "cohort": "__all__"}
                if configured is not None:
                    config["column_type"] = configured
                context = {
                    "node": {"name": "wide_export"},
                    "config": config,
                    "output": {
                        "files": [{"name": "result", "path": "s3://artifacts/test-user/run/result.parquet"}]
                    },
                }
                calls = []
                uploads = []

                def aggregate(client, cohort, **kwargs):
                    calls.append((cohort, kwargs["source_field"]))
                    return {
                        "Cognition": pl.DataFrame({
                            "Cohort": ["TEST_COHORT"],
                            "Barcode": ["TEST001"],
                            "Visit": ["V1"],
                            expected_label: [28.0],
                        })
                    }

                def upload(local_path, bucket, key, **kwargs):
                    uploads.append((bucket, key, pl.read_parquet(local_path)))

                storage = MagicMock()
                storage.upload_file.side_effect = upload
                client = MagicMock()
                client.token_claims = {"sub": "test-user"}
                client.__enter__.return_value = client
                stdout = io.StringIO()
                with (
                    patch.object(transform.env, "node_context_raw", return_value=json.dumps(context)),
                    patch.object(transform.env, "require_artifact_bucket", return_value="artifacts"),
                    patch.object(transform, "build_authenticated_client", return_value=client),
                    patch.object(transform.boto3, "client", return_value=storage),
                    patch.object(aggregate_module, "aggregate", side_effect=aggregate),
                    contextlib.redirect_stdout(stdout),
                ):
                    transform.main()

                self.assertEqual(calls, [(None, expected)])
                self.assertEqual(len(uploads), 1)
                bucket, key, frame = uploads[0]
                self.assertEqual((bucket, key), ("artifacts", "test-user/run/result.parquet"))
                self.assertEqual(frame[expected_label].to_list(), [28.0])
                self.assertEqual(frame["dataset"].to_list(), ["Cognition"])
                status = json.loads(stdout.getvalue().splitlines()[-1])
                self.assertTrue(status["success"])
                self.assertEqual(status["columnType"], expected)
                self.assertEqual(status["version"], "2026-12-08.2-column-type")
                self.assertEqual(status["rows"], 1)


if __name__ == "__main__":
    unittest.main()
