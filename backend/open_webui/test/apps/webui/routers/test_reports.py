"""Tests for the reports router upload helpers and backend dispatcher."""

import io
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError

import open_webui.routers.reports as reports_module
from open_webui.routers.reports import (
    _upload_report,
    _upload_report_csv,
    _upload_report_gcs,
)


# ---------------------------------------------------------------------------
# S3 upload helper
# ---------------------------------------------------------------------------


class TestUploadReportS3:
    def _make_client_error(self):
        return ClientError(
            {'Error': {'Code': 'NoSuchBucket', 'Message': 'The specified bucket does not exist'}},
            'PutObject',
        )

    def test_put_object_called_with_correct_args(self):
        mock_s3 = MagicMock()
        with (
            patch.object(reports_module, '_make_s3_client', return_value=mock_s3),
            patch.object(reports_module, 'S3_BUCKET_NAME', 'my-bucket'),
            patch.object(reports_module, 'time') as mock_time,
        ):
            mock_time.time.return_value = 1_700_000_000
            _upload_report_csv('My Report', b'col1,col2\n1,2\n')

        mock_s3.put_object.assert_called_once_with(
            Bucket='my-bucket',
            Key='reports/My_Report/1700000000.csv',
            Body=b'col1,col2\n1,2\n',
            ContentType='text/csv',
        )

    def test_report_name_sanitised(self):
        mock_s3 = MagicMock()
        with (
            patch.object(reports_module, '_make_s3_client', return_value=mock_s3),
            patch.object(reports_module, 'S3_BUCKET_NAME', 'bucket'),
            patch.object(reports_module, 'time') as mock_time,
        ):
            mock_time.time.return_value = 1_000
            _upload_report_csv('hello world/report!', b'')

        _, kwargs = mock_s3.put_object.call_args
        assert kwargs['Key'].startswith('reports/hello_world_report_/')

    def test_returns_s3_uri(self):
        mock_s3 = MagicMock()
        with (
            patch.object(reports_module, '_make_s3_client', return_value=mock_s3),
            patch.object(reports_module, 'S3_BUCKET_NAME', 'test-bucket'),
            patch.object(reports_module, 'time') as mock_time,
        ):
            mock_time.time.return_value = 42
            uri = _upload_report_csv('rep', b'')

        assert uri.startswith('s3://test-bucket/reports/rep/42.csv')

    def test_client_error_raises_runtime_error(self):
        mock_s3 = MagicMock()
        mock_s3.put_object.side_effect = self._make_client_error()
        with (
            patch.object(reports_module, '_make_s3_client', return_value=mock_s3),
            patch.object(reports_module, 'S3_BUCKET_NAME', 'bucket'),
        ):
            with pytest.raises(RuntimeError, match='S3 upload failed'):
                _upload_report_csv('rep', b'data')


# ---------------------------------------------------------------------------
# GCS upload helper
# ---------------------------------------------------------------------------


class TestUploadReportGcs:
    def test_upload_from_string_called_with_correct_args(self):
        mock_blob = MagicMock()
        mock_bucket = MagicMock()
        mock_bucket.blob.return_value = mock_blob
        mock_client = MagicMock()
        mock_client.bucket.return_value = mock_bucket

        with (
            patch.object(reports_module.gcs_storage, 'Client', return_value=mock_client),
            patch.object(reports_module, 'GCS_BUCKET_NAME', 'gcs-bucket'),
            patch.object(reports_module, 'time') as mock_time,
        ):
            mock_time.time.return_value = 9_999
            _upload_report_gcs('my-report', b'a,b\n1,2\n')

        mock_client.bucket.assert_called_once_with('gcs-bucket')
        mock_bucket.blob.assert_called_once_with('reports/my-report/9999.csv')
        mock_blob.upload_from_string.assert_called_once_with(b'a,b\n1,2\n', content_type='text/csv')

    def test_report_name_sanitised(self):
        mock_blob = MagicMock()
        mock_bucket = MagicMock()
        mock_bucket.blob.return_value = mock_blob
        mock_client = MagicMock()
        mock_client.bucket.return_value = mock_bucket

        with (
            patch.object(reports_module.gcs_storage, 'Client', return_value=mock_client),
            patch.object(reports_module, 'GCS_BUCKET_NAME', 'bucket'),
            patch.object(reports_module, 'time') as mock_time,
        ):
            mock_time.time.return_value = 1
            _upload_report_gcs('hello world/gcs!', b'')

        key = mock_bucket.blob.call_args[0][0]
        assert key.startswith('reports/hello_world_gcs_/')

    def test_returns_gs_uri(self):
        mock_blob = MagicMock()
        mock_bucket = MagicMock()
        mock_bucket.blob.return_value = mock_blob
        mock_client = MagicMock()
        mock_client.bucket.return_value = mock_bucket

        with (
            patch.object(reports_module.gcs_storage, 'Client', return_value=mock_client),
            patch.object(reports_module, 'GCS_BUCKET_NAME', 'my-gcs-bucket'),
            patch.object(reports_module, 'time') as mock_time,
        ):
            mock_time.time.return_value = 7
            uri = _upload_report_gcs('rep', b'')

        assert uri == 'gs://my-gcs-bucket/reports/rep/7.csv'

    def test_gcs_error_raises_runtime_error(self):
        from google.cloud.exceptions import GoogleCloudError

        mock_blob = MagicMock()
        mock_blob.upload_from_string.side_effect = GoogleCloudError('forbidden')
        mock_bucket = MagicMock()
        mock_bucket.blob.return_value = mock_blob
        mock_client = MagicMock()
        mock_client.bucket.return_value = mock_bucket

        with (
            patch.object(reports_module.gcs_storage, 'Client', return_value=mock_client),
            patch.object(reports_module, 'GCS_BUCKET_NAME', 'bucket'),
        ):
            with pytest.raises(RuntimeError, match='GCS upload failed'):
                _upload_report_gcs('rep', b'data')


# ---------------------------------------------------------------------------
# Backend dispatcher
# ---------------------------------------------------------------------------


class TestUploadReportDispatcher:
    def test_dispatches_to_s3(self):
        with (
            patch.object(reports_module, 'REPORTS_STORAGE_BACKEND', 's3'),
            patch.object(reports_module, '_upload_report_csv', return_value='s3://b/k') as mock_s3,
        ):
            result = _upload_report('rep', b'data')

        mock_s3.assert_called_once_with('rep', b'data')
        assert result == 's3://b/k'

    def test_dispatches_to_gcs(self):
        with (
            patch.object(reports_module, 'REPORTS_STORAGE_BACKEND', 'gcs'),
            patch.object(reports_module, '_upload_report_gcs', return_value='gs://b/k') as mock_gcs,
        ):
            result = _upload_report('rep', b'data')

        mock_gcs.assert_called_once_with('rep', b'data')
        assert result == 'gs://b/k'

    def test_backend_matching_is_case_insensitive(self):
        with (
            patch.object(reports_module, 'REPORTS_STORAGE_BACKEND', 'S3'),
            patch.object(reports_module, '_upload_report_csv', return_value='s3://b/k') as mock_s3,
        ):
            _upload_report('rep', b'')

        mock_s3.assert_called_once()

    def test_unknown_backend_raises_value_error(self):
        with patch.object(reports_module, 'REPORTS_STORAGE_BACKEND', 'azure'):
            with pytest.raises(ValueError, match="Unknown REPORTS_STORAGE_BACKEND: 'azure'"):
                _upload_report('rep', b'data')
