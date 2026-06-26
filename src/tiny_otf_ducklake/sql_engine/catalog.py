import pandas as pd

from tiny_otf_ducklake.metadata.metadata import BaseMetadataManager
from tiny_otf_ducklake.data.storage import BaseStorage
from tiny_otf_ducklake.config.models import Column
from tiny_otf_ducklake.config.ducklake_logging import log

class CatalogManager:
    """Manages the catalog of schemas, tables, and columns in DuckLake."""

    def __init__(self, 
                 metadata: BaseMetadataManager,
                 storage: BaseStorage):
        self.metadata: BaseMetadataManager = metadata
        self.storage: BaseStorage = storage

    def create_schema(self, schema_name: str):
        """Create a new schema in the catalog."""
        self.storage.create_schema(schema_name)
        self.metadata.create_schema(schema_name)

    def create_table(self, schema_name: str, table_name: str, columns: list[Column]):
        """Create a new table in the catalog."""
        self.storage.create_table(schema_name, table_name)
        self.metadata.create_table(schema_name, table_name, columns)

    def insert_data(self, schema_name: str, table_name: str, data: pd.DataFrame):
        """Insert data into a table."""
        # TODO implement partitioning logic here
        results = self.storage.write_table(schema_name, table_name, data)

        # if not partitions:
        result = results[0]

        self.metadata.register_data_file(schema_name, 
                                         table_name, 
                                         result.get("file_path"), 
                                         result.get("row_count"),
                                         result.get("file_size_bytes"))

    def select_data(self, schema_name: str, table_name: str, columns: list = None, limit: int = None) -> pd.DataFrame:
        """Select data from a table."""
        return self.storage.read_table(schema_name, table_name, columns, limit)