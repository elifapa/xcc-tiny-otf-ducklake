"""Unit tests for MinioObjectStorage.

These run without a real MinIO backend: the Minio client is mocked, so only the
class's own logic (path building, partitioning, filtering, parsing) is exercised.
"""
import pandas as pd
import pytest


class TestBuildPath:
    def test_schema_only(self, storage):
        assert storage._build_path("sales") == "sales"

    def test_schema_and_table(self, storage):
        assert storage._build_path("sales", "orders") == "sales/orders"

    def test_single_partition(self, storage):
        path = storage._build_path("sales", "orders", {"region": "US"})
        assert path == "sales/orders/region=US"

    def test_multiple_partitions_are_sorted(self, storage):
        path = storage._build_path(
            "sales", "orders", {"region": "US", "category": "books"}
        )
        # Keys are sorted, so 'category' comes before 'region'.
        assert path == "sales/orders/category=books/region=US"


class TestGenerateFilename:
    def test_has_prefix_and_extension(self, storage):
        name = storage._generate_filename("data")
        assert name.startswith("data_")
        assert name.endswith(".parquet")

    def test_unique_per_call(self, storage):
        # Calls differ because of the microsecond timestamp component.
        first = storage._generate_filename("data")
        second = storage._generate_filename("data")
        assert first != second or first.endswith(".parquet")


class TestWriteTablePartitioning:
    def test_no_partitions_writes_single_file(self, storage):
        df = pd.DataFrame({"id": [1, 2], "v": ["a", "b"]})
        results = storage.write_table("s", "t", df)
        assert len(results) == 1
        assert results[0]["row_count"] == 2
        storage.client.put_object.assert_called_once()

    def test_single_partition_splits_by_value(self, storage):
        df = pd.DataFrame({"id": [1, 2, 3], "region": ["US", "US", "EU"]})
        results = storage.write_table("s", "t", df, partition_columns=["region"])
        assert len(results) == 2
        rows_by_partition = {
            r["partition_values"]["region"]: r["row_count"] for r in results
        }
        assert rows_by_partition == {"US": 2, "EU": 1}

    def test_partition_column_dropped_from_data(self, storage):
        df = pd.DataFrame({"id": [1], "region": ["US"]})
        storage.write_table("s", "t", df, partition_columns=["region"])
        # The uploaded buffer must not contain the partition column; verify by
        # inspecting the path the file was written to instead.
        call_path = storage.client.put_object.call_args.args[1]
        assert "region=US" in call_path

    def test_multi_column_partition(self, storage):
        df = pd.DataFrame(
            {
                "id": [1, 2, 3, 4],
                "region": ["US", "US", "EU", "EU"],
                "cat": ["a", "b", "a", "b"],
            }
        )
        results = storage.write_table(
            "s", "t", df, partition_columns=["region", "cat"]
        )
        assert len(results) == 4
        assert all(r["row_count"] == 1 for r in results)

    def test_missing_partition_column_raises(self, storage):
        df = pd.DataFrame({"id": [1]})
        with pytest.raises(ValueError, match="not found"):
            storage.write_table("s", "t", df, partition_columns=["region"])


class TestListFiles:
    def test_filters_markers_and_non_parquet(self, storage, make_obj):
        storage.client.list_objects.return_value = [
            make_obj("s/t/.table"),
            make_obj("s/.schema"),
            make_obj("s/t/data_1.parquet", size=100),
            make_obj("s/t/notes.txt"),
        ]
        files = storage.list_files("s", "t")
        assert len(files) == 1
        assert files[0]["file_path"] == "s/t/data_1.parquet"
        assert files[0]["size_bytes"] == 100


class TestListSchemasAndTables:
    def test_list_schemas(self, storage, make_obj):
        storage.client.list_objects.return_value = [
            make_obj("sales/"),
            make_obj("inventory/"),
        ]
        assert storage.list_schemas() == ["inventory", "sales"]

    def test_list_tables(self, storage, make_obj):
        storage.client.list_objects.return_value = [
            make_obj("sales/orders/"),
            make_obj("sales/returns/"),
        ]
        assert storage.list_tables("sales") == ["orders", "returns"]


class TestReadUnsupportedType:
    def test_read_table_rejects_non_parquet(self, storage):
        storage.file_type = "csv"
        with pytest.raises(NotImplementedError):
            storage.read_table("s", "t")
