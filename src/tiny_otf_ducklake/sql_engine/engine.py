
from typing import Protocol
import sqlglot
from sqlglot import exp
import pandas as pd

from tiny_otf_ducklake.data.storage import (
    BaseStorage,
    StorageBackend,
    MinioObjectStorage,
)
from tiny_otf_ducklake.metadata.metadata import (
    BaseMetadataManager,
    MetadataBackend,
    DuckDbMetadataManager,
)
from tiny_otf_ducklake.sql_engine.catalog import CatalogManager
from tiny_otf_ducklake.config.ducklake_logging import log
from tiny_otf_ducklake.config.models import Column

class EngineProtocol(Protocol):
    def execute(self, query: str):
        ...


class TinyDuckEngine:
    def __init__(self,
                storage_backend: str,
                storage_url: str,
                storage_username: str,
                storage_password: str,
                storage_bucket_name: str,
                storage_is_secure: bool,
                storage_file_type: str,
                metadata_backend: str,
                metadata_database: str,
                ):

        self.storage_backend = storage_backend
        self.storage_url = storage_url
        self.storage_username = storage_username
        self.storage_password = storage_password
        self.storage_bucket_name = storage_bucket_name
        self.storage_is_secure = storage_is_secure
        self.storage_file_type = storage_file_type
        self.metadata_backend = metadata_backend
        self.metadata_database = metadata_database
        self.catalog = self._init_catalog()

    def _init_storage(self) -> BaseStorage:

        backend = StorageBackend(self.storage_backend)

        if backend is StorageBackend.MINIO:
            return MinioObjectStorage(
                url=self.storage_url,
                username=self.storage_username,
                password=self.storage_password,
                bucket_name=self.storage_bucket_name,
                is_secure=self.storage_is_secure,
                file_type=self.storage_file_type
            )

        raise NotImplementedError(f"Storage backend '{backend}' is not supported yet.")

    def _init_metadata(self) -> BaseMetadataManager:

        backend = MetadataBackend(self.metadata_backend)

        if backend is MetadataBackend.DUCKDB:
            return DuckDbMetadataManager(database=self.metadata_database)

        raise NotImplementedError(f"Metadata backend '{backend}' is not supported yet.")

    def _init_catalog(self) -> CatalogManager:

        metadata = self._init_metadata()
        metadata.init_metadata_objects()
        storage = self._init_storage()
        self.metadata = metadata
        self.storage = storage
        return CatalogManager(metadata, storage)


    def close(self) -> None:
        """Release engine resources (closes the metadata connection)."""
        self.metadata.close()

    def __enter__(self) -> "TinyDuckEngine":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


    def execute(self, query: str):
        # Parse the SQL query using sqlglot
        parsed_query = sqlglot.parse_one(query)
        
        # For demonstration, we will just print the parsed query
        log.info("Parsed query type", type = type(parsed_query))

        handlers = {
            exp.Create: self._handle_create,
            exp.Insert: self._handle_insert,
            exp.Select: self._handle_select,
        }

        handler = handlers.get(type(parsed_query))
        if not handler:
            raise NotImplementedError(f"Query type '{type(parsed_query)}' is not supported yet.")

        return handler(parsed_query)

    def _handle_create(self, parsed_query):
        # Handle CREATE TABLE or CREATE SCHEMA queries

        first_level = parsed_query.this

        match parsed_query.args.get("kind"):

            case "SCHEMA":
                log.info("Handling CREATE SCHEMA query", schema = schema_name)
                schema_name = first_level.db
                self.catalog.create_schema(schema_name)

            case "TABLE":
                table = first_level.this
                schema_name = table.db
                table_name = table.name
                expr = first_level.find_all(exp.ColumnDef)
                columns = [
                    Column(name=col_def.name, type=col_def.kind.sql().upper())
                    for col_def in expr
                ]

                log.info("Handling CREATE TABLE query", table = table_name, schema = schema_name, columns=columns)

                self.catalog.create_table(schema_name, table_name, columns)

            case _:
                raise NotImplementedError(f"Kind '{parsed_query.args.get("kind")}' is not supported yet.")

    def _handle_insert(self, parsed_query):

        log.info("Handling INSERT query", query=parsed_query.sql())

        data = parsed_query.expression.expressions
        schema = parsed_query.this
        table = schema.this
        schema_name = table.db
        table_name = table.name

        col_metadata = schema.expressions

        column_names = [col.name for col in col_metadata]
        rows = [
            [cell.to_py() for cell in row.expressions]
            for row in data
        ]
        data_df = pd.DataFrame(rows, columns=column_names)


        self.catalog.insert_data(schema_name, table_name, data_df)

    def _handle_select(self, parsed_query) -> pd.DataFrame:
        log.info("Handling SELECT query", query=parsed_query.sql())
        projections = parsed_query.expressions
        table = parsed_query.find(exp.Table)
        table_name = table.name
        schema_name = table.db

        if any(isinstance(proj, exp.Star) for proj in projections):
            return self.catalog.select_data(schema_name, table_name)

    
