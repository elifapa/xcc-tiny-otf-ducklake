
import os
import json
from contextlib import contextmanager
from enum import Enum
from datetime import datetime
from typing import Iterator, Optional, Protocol, runtime_checkable
import duckdb

from tiny_otf_ducklake.config.ducklake_logging import log
from tiny_otf_ducklake.config.models import Column


class MetadataBackend(str, Enum):
    """Supported metadata database dialects.

    The catalog layer uses this enum to pick a concrete
    :class:`BaseMetadataManager` implementation, so swapping DuckDB for
    Postgres is a one-line change at the call site.
    """

    DUCKDB = "duckdb"
    POSTGRES = "postgres"


@runtime_checkable
class BaseMetadataManager(Protocol):
    """Protocol describing the metadata catalog interface.

    Any backend (DuckDB, Postgres, ...) implementing these methods can be used
    interchangeably by the catalog layer.
    """

    def init_metadata_objects(self) -> None:
        """Create the metadata tables if they do not exist."""
        ...

    def transaction(self) -> "Iterator[None]":
        """Group metadata writes into a single atomic unit of work.

        Yields inside an open transaction; commits on success and rolls back
        if the wrapped block raises, so a partial failure leaves no changes.
        """
        ...

    def create_schema(self, schema_name: str) -> int:
        """Register a schema and return its id."""
        ...

    def create_table(
        self,
        schema_name: str,
        table_name: str,
        columns: list[dict],
        partition_columns: Optional[list[str]] = None,
    ) -> int:
        """Register a table together with its columns and return its id."""
        ...

    def get_schema(self, schema_name: str) -> Optional[dict]:
        ...

    def get_table(self, schema_name: str, table_name: str) -> Optional[dict]:
        ...

    def list_schemas(self) -> list[dict]:
        ...

    def list_tables(self, schema_name: str) -> list[dict]:
        ...

    def get_columns(self, schema_name: str, table_name: str) -> list[dict]:
        ...

    def register_data_file(
        self,
        schema_name: str,
        table_name: str,
        file_path: str,
        row_count: int,
        file_size_bytes: int,
        partition_values: Optional[dict] = None,
        snapshot_id: Optional[int] = None,
    ) -> int:
        """Record a written data file for a table and return its id."""
        ...

    def list_data_files(
        self,
        schema_name: str,
        table_name: str,
        as_of_ts: Optional[datetime] = None,
    ) -> list[dict]:
        """List data files for a table, optionally as of a point in time."""
        ...

    def create_snapshot(self, operation: str) -> int:
        """Create a new snapshot for time-travel and return its id."""
        ...


class DuckDbMetadataManager:
    """Manages metadata for schemas, tables, columns, and data files using DuckDB."""

    backend: MetadataBackend = MetadataBackend.DUCKDB

    #: Default on-disk location for the metadata database when none is provided.
    CATALOG_NAME: str = os.getenv("CATALOG_NAME", "ducklake")
    DEFAULT_DB_PATH: str = f"metadata/{CATALOG_NAME}.db"

    def __init__(self, database: Optional[str] = None) -> None:
        """Create a metadata manager backed by a persistent DuckDB file."""
        self.database = database or os.getenv("METADATA_DB_PATH", self.DEFAULT_DB_PATH)

        # Ensure the parent directory exists for file-based databases so the
        # metadata is persisted across runs (skip for the special in-memory DB).
        if self.database != ":memory:":
            parent = os.path.dirname(self.database)
            if parent:
                os.makedirs(parent, exist_ok=True)

        self.connection = duckdb.connect(self.database)
        log.info("Connected to metadata database", database=self.database)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Run a block of metadata writes inside a single DuckDB transaction.

        Commits when the block completes successfully and rolls back on any
        exception, guaranteeing the metadata is either fully written or left
        untouched.
        """
        self.connection.execute("BEGIN TRANSACTION")
        try:
            yield
        except Exception:
            self.connection.execute("ROLLBACK")
            log.warning("Metadata transaction rolled back", database=self.database)
            raise
        else:
            self.connection.execute("COMMIT")


    def init_metadata_objects(self) -> None:
        """Create the metadata tables and sequences if they do not exist.
        Creates 5 tables:
        - ducklake_schema: stores schema information
        - ducklake_table: stores table information
        - ducklake_column: stores column information
        - ducklake_snapshot: stores snapshot information
        - ducklake_data_file:  the manifest of physical Parquet files. Each row points to one file in object storage, with stats and the partition it belongs to
        """
        self.connection.execute(
            """
            CREATE SEQUENCE IF NOT EXISTS seq_schema_id START 1;
            CREATE SEQUENCE IF NOT EXISTS seq_table_id START 1;
            CREATE SEQUENCE IF NOT EXISTS seq_column_id START 1;
            CREATE SEQUENCE IF NOT EXISTS seq_data_file_id START 1;
            CREATE SEQUENCE IF NOT EXISTS seq_snapshot_id START 1;
            """
        )

        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS ducklake_schema (
                schema_id   BIGINT PRIMARY KEY DEFAULT nextval('seq_schema_id'),
                schema_name VARCHAR NOT NULL UNIQUE,
                created_at  TIMESTAMP NOT NULL
            );

            CREATE TABLE IF NOT EXISTS ducklake_table (
                table_id          BIGINT PRIMARY KEY DEFAULT nextval('seq_table_id'),
                schema_id         BIGINT NOT NULL REFERENCES ducklake_schema(schema_id),
                table_name        VARCHAR NOT NULL,
                partition_columns VARCHAR,
                created_at        TIMESTAMP NOT NULL,
                UNIQUE (schema_id, table_name)
            );

            CREATE TABLE IF NOT EXISTS ducklake_column (
                column_id    BIGINT PRIMARY KEY DEFAULT nextval('seq_column_id'),
                table_id     BIGINT NOT NULL REFERENCES ducklake_table(table_id),
                column_name  VARCHAR NOT NULL,
                column_type  VARCHAR NOT NULL,
                column_order INTEGER NOT NULL,
                is_partition BOOLEAN NOT NULL DEFAULT FALSE,
                UNIQUE (table_id, column_name)
            );

            CREATE TABLE IF NOT EXISTS ducklake_snapshot (
                snapshot_id BIGINT PRIMARY KEY DEFAULT nextval('seq_snapshot_id'),
                operation   VARCHAR NOT NULL,
                created_at  TIMESTAMP NOT NULL
            );

            CREATE TABLE IF NOT EXISTS ducklake_data_file (
                file_id          BIGINT PRIMARY KEY DEFAULT nextval('seq_data_file_id'),
                table_id         BIGINT NOT NULL REFERENCES ducklake_table(table_id),
                file_path        VARCHAR NOT NULL,
                row_count        BIGINT NOT NULL,
                file_size_bytes  BIGINT NOT NULL,
                partition_values VARCHAR,
                snapshot_id      BIGINT REFERENCES ducklake_snapshot(snapshot_id),
                created_at       TIMESTAMP NOT NULL
            );
            """
        )
        log.info("Metadata tables initialised", database=self.database)

    # ------------------------------------------------------------------
    # schema operations
    # ------------------------------------------------------------------
    def create_schema(self, schema_name: str) -> int:
        """Register a schema and return its id (idempotent)."""
        existing = self.get_schema(schema_name)
        if existing is not None:
            log.warning("Schema already exists in metadata", schema_name=schema_name)
            return existing["schema_id"]

        row = self.connection.execute(
            "INSERT INTO ducklake_schema (schema_name, created_at) "
            "VALUES (?, ?) RETURNING schema_id",
            [schema_name, datetime.now()],
        ).fetchone()

        schema_id = row[0]
        log.info("Schema registered in metadata", schema_name=schema_name, schema_id=schema_id)
        return schema_id

    def get_schema(self, schema_name: str) -> Optional[dict]:
        row = self.connection.execute(
            "SELECT schema_id, schema_name, created_at "
            "FROM ducklake_schema WHERE schema_name = ?",
            [schema_name],
        ).fetchone()
        if row is None:
            return None
        return {"schema_id": row[0], "schema_name": row[1], "created_at": row[2]}

    def list_schemas(self) -> list[dict]:
        rows = self.connection.execute(
            "SELECT schema_id, schema_name, created_at "
            "FROM ducklake_schema ORDER BY schema_name"
        ).fetchall()
        return [
            {"schema_id": r[0], "schema_name": r[1], "created_at": r[2]} for r in rows
        ]

    # ------------------------------------------------------------------
    # table operations
    # ------------------------------------------------------------------
    def create_table(
        self,
        schema_name: str,
        table_name: str,
        columns: list[Column],
        partition_columns: Optional[list[str]] = None,
    ) -> int:
        """Register a table together with its columns and return its id.

        Args:
            schema_name: Name of an existing schema.
            table_name: Name of the table to create.
            columns: Ordered list of column definitions, each a dict with at
                least ``name`` and ``type`` keys.
            partition_columns: Optional list of column names used for
                partitioning.

        Returns:
            The id of the registered table.
        """
        schema = self.get_schema(schema_name)
        if schema is None:
            raise ValueError(f"Schema '{schema_name}' does not exist")

        existing = self.get_table(schema_name, table_name)
        if existing is not None:
            log.warning(
                "Table already exists in metadata",
                schema_name=schema_name,
                table_name=table_name,
            )
            return existing["table_id"]

        partition_columns = partition_columns or []

        row = self.connection.execute(
            "INSERT INTO ducklake_table "
            "(schema_id, table_name, partition_columns, created_at) "
            "VALUES (?, ?, ?, ?) RETURNING table_id",
            [
                schema["schema_id"],
                table_name,
                json.dumps(partition_columns),
                datetime.now(),
            ],
        ).fetchone()
        table_id = row[0]

        for order, column in enumerate(columns):
            self.connection.execute(
                "INSERT INTO ducklake_column "
                "(table_id, column_name, column_type, column_order, is_partition) "
                "VALUES (?, ?, ?, ?, ?)",
                [
                    table_id,
                    column.name,
                    column.type,
                    order,
                    column.name in partition_columns,
                ],
            )

        log.info(
            "Table registered in metadata",
            schema_name=schema_name,
            table_name=table_name,
            table_id=table_id,
            columns=len(columns),
            partition_columns=partition_columns,
        )
        return table_id

    def get_table(self, schema_name: str, table_name: str) -> Optional[dict]:
        row = self.connection.execute(
            """
            SELECT t.table_id, t.schema_id, t.table_name,
                   t.partition_columns, t.created_at
            FROM ducklake_table t
            JOIN ducklake_schema s ON s.schema_id = t.schema_id
            WHERE s.schema_name = ? AND t.table_name = ?
            """,
            [schema_name, table_name],
        ).fetchone()
        if row is None:
            return None
        return {
            "table_id": row[0],
            "schema_id": row[1],
            "table_name": row[2],
            "partition_columns": json.loads(row[3]) if row[3] else [],
            "created_at": row[4],
        }

    def list_tables(self, schema_name: str) -> list[dict]:
        rows = self.connection.execute(
            """
            SELECT t.table_id, t.schema_id, t.table_name,
                   t.partition_columns, t.created_at
            FROM ducklake_table t
            JOIN ducklake_schema s ON s.schema_id = t.schema_id
            WHERE s.schema_name = ?
            ORDER BY t.table_name
            """,
            [schema_name],
        ).fetchall()
        return [
            {
                "table_id": r[0],
                "schema_id": r[1],
                "table_name": r[2],
                "partition_columns": json.loads(r[3]) if r[3] else [],
                "created_at": r[4],
            }
            for r in rows
        ]

    def get_columns(self, schema_name: str, table_name: str) -> list[dict]:
        rows = self.connection.execute(
            """
            SELECT c.column_name, c.column_type, c.column_order, c.is_partition
            FROM ducklake_column c
            JOIN ducklake_table t ON t.table_id = c.table_id
            JOIN ducklake_schema s ON s.schema_id = t.schema_id
            WHERE s.schema_name = ? AND t.table_name = ?
            ORDER BY c.column_order
            """,
            [schema_name, table_name],
        ).fetchall()
        return [
            {
                "name": r[0],
                "type": r[1],
                "order": r[2],
                "is_partition": r[3],
            }
            for r in rows
        ]

    # ------------------------------------------------------------------
    # snapshot + data file operations
    # ------------------------------------------------------------------
    def create_snapshot(self, operation: str) -> int:
        """
            Create a new snapshot for time-travel and return its id.
            operation: append, overwrite, delete
        """
        row = self.connection.execute(
            "INSERT INTO ducklake_snapshot (operation, created_at) "
            "VALUES (?, ?) RETURNING snapshot_id",
            [operation, datetime.now()],
        ).fetchone()
        snapshot_id = row[0]
        log.info("Snapshot created", snapshot_id=snapshot_id, operation=operation)
        return snapshot_id

    def register_data_file(
        self,
        schema_name: str,
        table_name: str,
        file_path: str,
        row_count: int,
        file_size_bytes: int,
        partition_values: Optional[dict] = None,
        snapshot_id: Optional[int] = None,
    ) -> int:
        """Record a written data file for a table and return its id."""
        table = self.get_table(schema_name, table_name)
        if table is None:
            raise ValueError(f"Table '{schema_name}.{table_name}' does not exist")

        row = self.connection.execute(
            "INSERT INTO ducklake_data_file "
            "(table_id, file_path, row_count, file_size_bytes, "
            "partition_values, snapshot_id, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING file_id",
            [
                table["table_id"],
                file_path,
                row_count,
                file_size_bytes,
                json.dumps(partition_values) if partition_values else None,
                snapshot_id,
                datetime.now(),
            ],
        ).fetchone()
        file_id = row[0]

        log.info(
            "Data file registered in metadata",
            schema_name=schema_name,
            table_name=table_name,
            file_path=file_path,
            row_count=row_count,
            file_id=file_id,
        )
        return file_id

    def list_data_files(
        self,
        schema_name: str,
        table_name: str,
        as_of_ts: Optional[datetime] = None,
    ) -> list[dict]:
        """List data files for a table, optionally as of a point in time."""
        table = self.get_table(schema_name, table_name)
        if table is None:
            raise ValueError(f"Table '{schema_name}.{table_name}' does not exist")

        query = (
            "SELECT file_id, file_path, row_count, file_size_bytes, "
            "partition_values, snapshot_id, created_at "
            "FROM ducklake_data_file WHERE table_id = ?"
        )
        params: list = [table["table_id"]]

        if as_of_ts is not None:
            query += " AND created_at <= ?"
            params.append(as_of_ts)

        query += " ORDER BY created_at"

        rows = self.connection.execute(query, params).fetchall()
        return [
            {
                "file_id": r[0],
                "file_path": r[1],
                "row_count": r[2],
                "file_size_bytes": r[3],
                "partition_values": json.loads(r[4]) if r[4] else None,
                "snapshot_id": r[5],
                "created_at": r[6],
            }
            for r in rows
        ]

    def close(self) -> None:
        """Close the underlying database connection."""
        self.connection.close()
        log.info("Metadata database connection closed", database=self.database)

    def __enter__(self) -> "DuckDbMetadataManager":
        return self

    def __exit__(self, *exc) -> None:
        self.close()