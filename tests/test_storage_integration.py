"""Integration tests for MinioObjectStorage against a real MinIO backend.

A throwaway MinIO container is started once per test session via testcontainers.
If Docker is unavailable, the whole module is skipped so unit tests still run.

Run only these with:  pytest -m integration
Skip these with:      pytest -m "not integration"
"""
import uuid

import pandas as pd
import pytest

from tiny_otf_ducklake.storage.storage import MinioObjectStorage

pytestmark = pytest.mark.integration

try:
    from testcontainers.minio import MinioContainer
except ImportError:  # pragma: no cover
    MinioContainer = None


@pytest.fixture(scope="session")
def minio_container():
    if MinioContainer is None:
        pytest.skip("testcontainers[minio] not installed")
    try:
        with MinioContainer() as container:
            yield container
    except Exception as exc:  # Docker not running, etc.
        pytest.skip(f"Could not start MinIO container: {exc}")


@pytest.fixture
def storage(minio_container):
    host_ip = minio_container.get_container_host_ip()
    port = minio_container.get_exposed_port(9000)
    creds = minio_container.get_config()
    s = MinioObjectStorage(
        url=f"{host_ip}:{port}",
        username=creds["access_key"],
        password=creds["secret_key"],
        bucket_name=f"ducklake-{uuid.uuid4().hex[:8]}",
        is_secure=False,
        file_type="parquet",
    )
    s.create_bucket()
    return s


def test_write_then_read_roundtrip(storage):
    df = pd.DataFrame(
        {"id": [1, 2, 3], "product": ["a", "b", "c"], "price": [10.0, 20.0, 30.0]}
    )
    storage.create_schema("shop")
    storage.create_table("shop", "sales")

    storage.write_table("shop", "sales", df)
    result = storage.read_table("shop", "sales")

    assert len(result) == 3
    assert set(result["product"]) == {"a", "b", "c"}


def test_time_travel_reads_all_appended_files(storage):
    storage.create_table("shop", "events")
    storage.write_table("shop", "events", pd.DataFrame({"id": [1, 2]}))
    storage.write_table("shop", "events", pd.DataFrame({"id": [3]}))

    result = storage.read_table("shop", "events")
    assert sorted(result["id"].tolist()) == [1, 2, 3]


def test_partitioned_write_and_filtered_read(storage):
    df = pd.DataFrame(
        {"id": [1, 2, 3], "region": ["US", "US", "EU"], "amount": [5, 6, 7]}
    )
    storage.create_table("shop", "orders")
    storage.write_table("shop", "orders", df, partition_columns=["region"])

    us = storage.read_table("shop", "orders", partition_filter={"region": "US"})
    assert len(us) == 2
    # Partition column lives in the path, not the file payload.
    assert "region" not in us.columns

    everything = storage.read_table("shop", "orders")
    assert len(everything) == 3


def test_read_with_column_selection_and_limit(storage):
    df = pd.DataFrame(
        {"id": [1, 2, 3], "product": ["a", "b", "c"], "price": [10.0, 20.0, 30.0]}
    )
    storage.create_table("shop", "catalog")
    storage.write_table("shop", "catalog", df)

    cols = storage.read_table("shop", "catalog", columns=["product", "price"])
    assert list(cols.columns) == ["product", "price"]

    limited = storage.read_table("shop", "catalog", limit=2)
    assert len(limited) == 2


def test_list_files_and_metadata(storage):
    storage.create_table("shop", "log")
    storage.write_table("shop", "log", pd.DataFrame({"id": [1]}))

    files = storage.list_files("shop", "log")
    assert len(files) == 1
    assert files[0]["file_path"].endswith(".parquet")
    assert files[0]["size_bytes"] > 0
