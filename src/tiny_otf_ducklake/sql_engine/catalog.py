import pandas as pd

from tiny_otf_ducklake.metadata.metadata import BaseMetadataManager
from tiny_otf_ducklake.storage.storage import BaseStorage
from tiny_otf_ducklake.config.models import Column, ScanSpec

class CatalogManager:
    """Manages the catalog of schemas, tables, and columns in DuckLake."""

    def __init__(self, 
                 metadata: BaseMetadataManager,
                 storage: BaseStorage):
        self.metadata: BaseMetadataManager = metadata
        self.storage: BaseStorage = storage

    def create_schema(self, schema_name: str):
        """Create a new schema in the catalog.

        Metadata is written inside a transaction and storage is created
        within it, so if either side fails nothing is persisted and the two
        stay aligned.
        """
        with self.metadata.transaction():
            self.metadata.create_schema(schema_name)
            self.storage.create_schema(schema_name)

    def create_table(self, schema_name: str, table_name: str, columns: list[Column]):
        """Create a new table in the catalog.

        Metadata and storage are created together under a single metadata
        transaction; a failure on either side rolls back the metadata and
        leaves storage unchanged.
        """
        with self.metadata.transaction():
            self.metadata.create_table(schema_name, table_name, columns)
            self.storage.create_table(schema_name, table_name)

    def insert_data(self, schema_name: str, table_name: str, data: pd.DataFrame):
        """Insert data into a table.

        The data file(s) must be written to storage first to obtain their
        paths, so metadata registration runs inside a transaction and any
        failure compensates by deleting the freshly written files, keeping
        storage and metadata aligned.
        """
        # TODO implement partitioning logic here
        results = self.storage.write_table(schema_name, table_name, data)

        try:
            with self.metadata.transaction():
                # if not partitions:
                result = results[0]
                snapshot_id = self.metadata.create_snapshot("append")
                self.metadata.register_data_file(schema_name,
                                                 table_name,
                                                 result.get("file_path"),
                                                 result.get("row_count"),
                                                 result.get("file_size_bytes"),
                                                 snapshot_id=snapshot_id)
        except Exception:
            # Metadata failed: remove the files we just wrote so storage does
            # not drift ahead of the metadata catalog.
            for written in results:
                self.storage.delete_file(written.get("file_path"))
            raise

    def select_data(self, spec: ScanSpec) -> pd.DataFrame:
        """Select data from a table."""
        return self.storage.read_table(
        spec.schema_name,
        spec.table_name,
        columns=spec.columns,
        filters=spec.filters,
        limit=spec.limit,
        )