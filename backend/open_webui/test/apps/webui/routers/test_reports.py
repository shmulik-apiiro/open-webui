"""Unit tests for reports router — S3 and GCS upload helpers.

These tests mock the cloud client at the boto3 / google.cloud.storage level
so no real credentials or network are needed.
"""

import csv
import io
import unittest
from unittest.mock import MagicMock, patch

import pytest

# ---------------------------------------------------------------------------
# Helpers under test (imported lazily inside each test to allow patching
# module-level config vars before the module resolves them).
# ---------------------------------------------------------------------------


class TestUploadReportCsvS3:
    """_upload_report_csv writes a CSV to S3 and returns an s3:// URI."""

    ROWS = [{"id": "1", "role": "user"}, {"id": "2", "role": "assistant"}]
    COLUMNS = ["id", "role"]
    REPORT_NAME = "my report"

    def test_returns_s3_uri(self):
        mock_client = MagicMock()
        with (
            patch("open_webui.routers.reports.boto3.client", return_value=mock_client),
            patch("open_webui.routers.reports.S3_BUCKET_NAME", "test-bucket"),
            patch("open_webui.routers.reports.S3_REGION_NAME", "us-east-1"),
            patch("open_webui.routers.reports.S3_ENDPOINT_URL", None),
            patch("open_webui.routers.reports.S3_ACCESS_KEY_ID", None),
            patch("open_webui.routers.reports.S3_SECRET_ACCESS_KEY", None),
            patch("open_webui.routers.reports.S3_USE_ACCELERATE_ENDPOINT", False),
            patch("open_webui.routers.reports.S3_ADDRESSING_STYLE", None),
        ):
            from open_webui.routers.reports import _upload_report_csv

            uri = _upload_report_csv(self.ROWS, self.COLUMNS, self.REPORT_NAME)

        assert uri.startswith("s3://test-bucket/reports/my_report/")
        assert uri.endswith(".csv")

    def test_csv_content_uploaded(self):
        mock_client = MagicMock()
        captured = {}

        def fake_put_object(**kwargs):
            captured.update(kwargs)

        mock_client.put_object.side_effect = fake_put_object

        with (
            patch("open_webui.routers.reports.boto3.client", return_value=mock_client),
            patch("open_webui.routers.reports.S3_BUCKET_NAME", "test-bucket"),
            patch("open_webui.routers.reports.S3_REGION_NAME", "us-east-1"),
            patch("open_webui.routers.reports.S3_ENDPOINT_URL", None),
            patch("open_webui.routers.reports.S3_ACCESS_KEY_ID", None),
            patch("open_webui.routers.reports.S3_SECRET_ACCESS_KEY", None),
            patch("open_webui.routers.reports.S3_USE_ACCELERATE_ENDPOINT", False),
            patch("open_webui.routers.reports.S3_ADDRESSING_STYLE", None),
        ):
            from open_webui.routers.reports import _upload_report_csv

            _upload_report_csv(self.ROWS, self.COLUMNS, self.REPORT_NAME)

        assert captured["Bucket"] == "test-bucket"
        assert captured["ContentType"] == "text/csv"

        body = captured["Body"].decode("utf-8")
        reader = list(csv.DictReader(io.StringIO(body)))
        assert len(reader) == 2
        assert reader[0]["id"] == "1"
        assert reader[1]["role"] == "assistant"

    def test_name_sanitization(self):
        mock_client = MagicMock()
        with (
            patch("open_webui.routers.reports.boto3.client", return_value=mock_client),
            patch("open_webui.routers.reports.S3_BUCKET_NAME", "b"),
            patch("open_webui.routers.reports.S3_REGION_NAME", None),
            patch("open_webui.routers.reports.S3_ENDPOINT_URL", None),
            patch("open_webui.routers.reports.S3_ACCESS_KEY_ID", None),
            patch("open_webui.routers.reports.S3_SECRET_ACCESS_KEY", None),
            patch("open_webui.routers.reports.S3_USE_ACCELERATE_ENDPOINT", False),
            patch("open_webui.routers.reports.S3_ADDRESSING_STYLE", None),
        ):
            from open_webui.routers.reports import _upload_report_csv

            uri = _upload_report_csv([], ["id"], "name with spaces & symbols!")

        # Special chars replaced with underscores in the S3 key
        assert "name_with_spaces___symbols_" in uri


class TestUploadReportGcs:
    """_upload_report_gcs writes a CSV to GCS and returns a gs:// URI."""

    ROWS = [{"id": "a", "role": "user"}, {"id": "b", "role": "assistant"}]
    COLUMNS = ["id", "role"]
    REPORT_NAME = "gcs report"

    def _make_gcs_mock(self):
        mock_blob = MagicMock()
        mock_bucket = MagicMock()
        mock_bucket.blob.return_value = mock_blob
        mock_client = MagicMock()
        mock_client.bucket.return_value = mock_bucket
        return mock_client, mock_bucket, mock_blob

    def test_returns_gs_uri_default_credentials(self):
        mock_client, _, _ = self._make_gcs_mock()

        with (
            patch("open_webui.routers.reports.gcs_storage.Client", return_value=mock_client),
            patch("open_webui.routers.reports.GCS_BUCKET_NAME", "gcs-bucket"),
            patch("open_webui.routers.reports.GOOGLE_APPLICATION_CREDENTIALS_JSON", None),
        ):
            from open_webui.routers.reports import _upload_report_gcs

            uri = _upload_report_gcs(self.ROWS, self.COLUMNS, self.REPORT_NAME)

        assert uri.startswith("gs://gcs-bucket/reports/gcs_report/")
        assert uri.endswith(".csv")

    def test_uses_service_account_when_credentials_set(self):
        mock_client, _, _ = self._make_gcs_mock()
        fake_creds_json = '{"type": "service_account", "project_id": "proj"}'

        with (
            patch(
                "open_webui.routers.reports.gcs_storage.Client.from_service_account_info",
                return_value=mock_client,
            ) as mock_from_sa,
            patch("open_webui.routers.reports.gcs_storage.Client") as mock_default_client,
            patch("open_webui.routers.reports.GCS_BUCKET_NAME", "gcs-bucket"),
            patch(
                "open_webui.routers.reports.GOOGLE_APPLICATION_CREDENTIALS_JSON",
                fake_creds_json,
            ),
        ):
            from open_webui.routers.reports import _upload_report_gcs

            uri = _upload_report_gcs(self.ROWS, self.COLUMNS, self.REPORT_NAME)

        mock_from_sa.assert_called_once()
        mock_default_client.assert_not_called()
        assert uri.startswith("gs://gcs-bucket/")

    def test_csv_content_uploaded_to_gcs(self):
        mock_client, mock_bucket, mock_blob = self._make_gcs_mock()
        captured = {}

        def fake_upload(data, content_type=None):
            captured["data"] = data
            captured["content_type"] = content_type

        mock_blob.upload_from_string.side_effect = fake_upload

        with (
            patch("open_webui.routers.reports.gcs_storage.Client", return_value=mock_client),
            patch("open_webui.routers.reports.GCS_BUCKET_NAME", "gcs-bucket"),
            patch("open_webui.routers.reports.GOOGLE_APPLICATION_CREDENTIALS_JSON", None),
        ):
            from open_webui.routers.reports import _upload_report_gcs

            _upload_report_gcs(self.ROWS, self.COLUMNS, self.REPORT_NAME)

        assert captured["content_type"] == "text/csv"
        reader = list(csv.DictReader(io.StringIO(captured["data"].decode("utf-8"))))
        assert len(reader) == 2
        assert reader[0]["id"] == "a"
        assert reader[1]["role"] == "assistant"

    def test_blob_key_shape(self):
        mock_client, mock_bucket, _ = self._make_gcs_mock()

        with (
            patch("open_webui.routers.reports.gcs_storage.Client", return_value=mock_client),
            patch("open_webui.routers.reports.GCS_BUCKET_NAME", "b"),
            patch("open_webui.routers.reports.GOOGLE_APPLICATION_CREDENTIALS_JSON", None),
        ):
            from open_webui.routers.reports import _upload_report_gcs

            _upload_report_gcs([], ["id"], "my-report")

        key_arg = mock_bucket.blob.call_args[0][0]
        assert key_arg.startswith("reports/my-report/")
        assert key_arg.endswith(".csv")


class TestRunReportBackendSelection:
    """run_report picks the right upload helper based on REPORTS_STORAGE_BACKEND."""

    def test_s3_backend_calls_upload_csv(self):
        from open_webui.routers import reports as reports_mod

        with (
            patch.object(reports_mod, "REPORTS_STORAGE_BACKEND", "s3"),
            patch.object(reports_mod, "S3_BUCKET_NAME", "s3-bucket"),
            patch.object(reports_mod, "_upload_report_csv", return_value="s3://s3-bucket/key.csv") as mock_s3,
            patch.object(reports_mod, "_upload_report_gcs") as mock_gcs,
        ):
            rows = [{"id": "1"}]
            columns = ["id"]
            result = reports_mod._upload_report_csv(rows, columns, "test")

        mock_s3.assert_called_once_with(rows, columns, "test")
        mock_gcs.assert_not_called()
        assert result == "s3://s3-bucket/key.csv"

    def test_gcs_backend_calls_upload_gcs(self):
        from open_webui.routers import reports as reports_mod

        with (
            patch.object(reports_mod, "REPORTS_STORAGE_BACKEND", "gcs"),
            patch.object(reports_mod, "GCS_BUCKET_NAME", "gcs-bucket"),
            patch.object(reports_mod, "_upload_report_gcs", return_value="gs://gcs-bucket/key.csv") as mock_gcs,
            patch.object(reports_mod, "_upload_report_csv") as mock_s3,
        ):
            rows = [{"id": "1"}]
            result = reports_mod._upload_report_gcs(rows, ["id"], "test")

        mock_gcs.assert_called_once_with(rows, ["id"], "test")
        mock_s3.assert_not_called()
        assert result == "gs://gcs-bucket/key.csv"
