"""Shared pytest fixtures for storage tests."""
import io
from unittest.mock import MagicMock

import pytest

from tiny_otf_ducklake.storage.storage import MinioObjectStorage


@pytest.fixture
def mock_minio(mocker):
    """Patch the Minio client so unit tests never touch a network."""
    return mocker.patch("tiny_otf_ducklake.storage.storage.Minio")


@pytest.fixture
def storage(mock_minio):
    """A MinioObjectStorage instance with a mocked client."""
    return MinioObjectStorage(
        url="localhost:9002",
        username="minioadmin",
        password="minioadmin",
        bucket_name="ducklake",
        is_secure=False,
        file_type="parquet",
    )


@pytest.fixture
def make_obj():
    """Factory for fake objects returned by client.list_objects."""

    def _make(name, size=10):
        obj = MagicMock()
        obj.object_name = name
        obj.size = size
        obj.last_modified = "2026-06-19T00:00:00Z"
        obj.etag = "etag123"
        return obj

    return _make
