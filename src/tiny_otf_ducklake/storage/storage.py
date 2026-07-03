from enum import Enum
import os
import io
from typing import Protocol, Optional, runtime_checkable
from datetime import datetime

from tiny_otf_ducklake.config.ducklake_logging import log
from tiny_otf_ducklake.config.models import ColumnPredicate

from minio import Minio
import pyarrow.parquet as pq
import pyarrow.fs as fs
import pyarrow as pa
import pandas as pd

class StorageBackend(str, Enum):
    """Supported storage backends."""

    MINIO = "minio"

@runtime_checkable
class BaseStorage(Protocol):
    """Base protocol for read/write operations"""
    def create_schema(self, schema_name: str) -> bool: ...
    def create_table(self, schema_name: str, table_name: str) -> bool: ...
    def write_table(
        self,
        schema_name: str,
        table_name: str,
        dataframe: pd.DataFrame,
        partition_columns: Optional[list[str]] = None
    ) -> list[dict]: ...
    def read_table(
        self,
        schema_name: str,
        table_name: str,
        columns: Optional[list[str]] = None,
        partition_filter: Optional[dict] = None,
        limit: Optional[int] = None,
        time_travel_timestamp: Optional[datetime] = None
    ) -> pd.DataFrame: ...
    def list_files(
        self,
        schema_name: str,
        table_name: str,
        partition_filter: Optional[dict] = None
    ) -> list[dict]: ...
    def delete_file(self, file_path: str) -> None: ...
    
    
class MinioObjectStorage():

    backend: StorageBackend = StorageBackend.MINIO

    def __init__(self,
                 url: str = os.getenv("MINIO_ENDPOINT"),
                 username: str = os.getenv('MINIO_ROOT_USER'),
                 password: str = os.getenv('MINIO_ROOT_PASSWORD'),
                 bucket_name: str = os.getenv('CATALOG_NAME'),
                 is_secure:bool = False,
                 file_type: str = "parquet"
                ):
        self.client = Minio(url, 
                     access_key=username, 
                     secret_key=password,
                     secure=is_secure
                    )
        self.bucket_name = bucket_name
        self.username = username
        self.password = password
        self.url = url
        self.file_type = file_type
        self.create_bucket()

    @property
    def filesystem(self) -> fs.S3FileSystem:
        return fs.S3FileSystem(
                endpoint_override=self.url,
                access_key=self.username,
                secret_key=self.password,
                scheme='http'
                )
    
    def create_bucket(self) -> None:
        found = self.client.bucket_exists(self.bucket_name)
        if not found:
            self.client.make_bucket(self.bucket_name)
            log.info("Created bucket in Minio", bucket_name=self.bucket_name)
        else:
            log.warning("Bucket already exists in Minio", bucket_name=self.bucket_name)
    
    def _build_path(self, schema_name: str, table_name: Optional[str] = None, 
                    partition_values: Optional[dict] = None) -> str:
        """
        Build hierarchical path for MinIO storage.
        
        Args:
            schema_name: Schema name
            table_name: Optional table name
            partition_values: Optional dict of partition column -> value
            
        Returns:
            Path string like 'schema/table/partition_col=value'
        """
        path_parts = [schema_name]
        
        if table_name:
            path_parts.append(table_name)
        
        if partition_values:
            for col, val in sorted(partition_values.items()):
                path_parts.append(f"{col}={val}")
        
        return "/".join(path_parts)
    
    def _generate_filename(self, prefix: str = "data") -> str:
        """
        Generate timestamped filename for Parquet files.
        
        Args:
            prefix: Prefix for the filename
            
        Returns:
            Filename like 'data_20260612_160000_001.parquet'
        """
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")[:19]  # YYYYMMDD_HHMMSS_MMM
        return f"{prefix}_{timestamp}.parquet"
    
    def create_schema(self, schema_name: str) -> bool:
        # MinIO doesn't have explicit folders, but we can create a marker object
        # Or just log that the schema is "created" - actual folder appears on first file write
        folder_path = f"{schema_name}/"
        
        # Create an empty .schema marker file to establish the folder
        marker_content = io.BytesIO(b"")
        self.client.put_object(
            self.bucket_name, 
            f"{folder_path}.schema",
            marker_content,
            length=0
        )
        
        log.info("Schema folder created", schema_name=schema_name, bucket=self.bucket_name)
        return True
    
    def create_table(self, schema_name: str, table_name: str) -> bool:
        table_path = self._build_path(schema_name, table_name)
        
        # Create a .table marker file to establish the folder
        marker_content = io.BytesIO(b"")
        self.client.put_object(
            self.bucket_name,
            f"{table_path}/.table",
            marker_content,
            length=0
        )
        
        log.info("Table folder created", 
                schema_name=schema_name, 
                table_name=table_name,
                path=table_path)
        return True
    
    def write_table(
        self,
        schema_name: str,
        table_name: str,
        dataframe: pd.DataFrame,
        partition_columns: Optional[list[str]] = None
    ) -> list[dict]:
        """
        Write DataFrame as Parquet file(s) to MinIO with automatic partitioning support.
        
        If partition_columns is provided, the DataFrame will be automatically split by
        unique combinations of partition values and written to separate files in 
        appropriate partition folders.
        
        Args:
            schema_name: Schema name
            table_name: Table name
            dataframe: Data to write
            partition_columns: Optional list of column names to partition by
            
        Returns:
            List of dicts with file_path, row_count, file_size_bytes, and partition_values
        """
        if not partition_columns:
            # No partitioning - write entire dataframe to single file
            return [self._write_partition(schema_name, table_name, dataframe, None)]
        
        # Validate partition columns exist in dataframe
        missing_cols = [col for col in partition_columns if col not in dataframe.columns]
        if missing_cols:
            raise ValueError(f"Partition columns {missing_cols} not found in DataFrame")
        
        # Group by partition columns and write each group separately
        results = []
        grouped = dataframe.groupby(partition_columns, dropna=False)
        
        for partition_vals, group_df in grouped:
            # pandas >= 2.2 always yields the group key as a tuple, even for a
            # single grouping column. Normalize to a tuple so zip works uniformly.
            if not isinstance(partition_vals, tuple):
                partition_vals = (partition_vals,)
            partition_dict = dict(zip(partition_columns, partition_vals))
            
            # Remove partition columns from data (they're in the path)
            data_df = group_df.drop(columns=partition_columns)
            
            result = self._write_partition(schema_name, table_name, data_df, partition_dict)
            results.append(result)
        
        total_rows = sum(r['row_count'] for r in results)
        log.info("Table data written with partitioning",
                schema_name=schema_name,
                table_name=table_name,
                total_rows=total_rows,
                partitions=len(results),
                partition_columns=partition_columns)
        
        return results
    
    def _write_partition(
        self,
        schema_name: str,
        table_name: str,
        dataframe: pd.DataFrame,
        partition_values: Optional[dict]
    ) -> dict:
        """
        Write a single partition (or non-partitioned data) to MinIO.
        
        Args:
            schema_name: Schema name
            table_name: Table name
            dataframe: Data to write
            partition_values: Dict of partition column -> value, or None
            
        Returns:
            Dict with file_path, row_count, file_size_bytes, and partition_values
        """
        # Build path with partitions
        folder_path = self._build_path(schema_name, table_name, partition_values)
        
        # Generate timestamped filename
        filename = self._generate_filename("data")
        full_path = f"{folder_path}/{filename}"
        
        # Convert DataFrame to Parquet in memory
        buffer = io.BytesIO()
        table = pa.Table.from_pandas(dataframe)
        pq.write_table(table, buffer)
        
        # Get file size
        file_size = buffer.tell()
        buffer.seek(0)
        
        # Upload to MinIO
        self.client.put_object(
            self.bucket_name,
            full_path,
            buffer,
            length=file_size
        )
        
        row_count = len(dataframe)
        
        log.info("Partition written",
                file_path=full_path,
                row_count=row_count,
                file_size_bytes=file_size,
                partition_values=partition_values)
        
        return {
            "file_path": full_path,
            "row_count": row_count,
            "file_size_bytes": file_size,
            "partition_values": partition_values
        }

    def delete_file(self, file_path: str) -> None:
        """Remove a single object from MinIO.

        Used to compensate a storage write when the corresponding metadata
        update fails, keeping storage and metadata aligned.
        """
        self.client.remove_object(self.bucket_name, file_path)
        log.info("Object removed from storage", file_path=file_path, bucket=self.bucket_name)
    
    def read_table(
        self,
        schema_name: str,
        table_name: str,
        columns: Optional[list[str]] = None,
        partition_filter: Optional[dict] = None,
        limit: Optional[int] = None,
        time_travel_timestamp: Optional[datetime] = None,
        filters: Optional[list[ColumnPredicate]] = None
    ) -> pd.DataFrame:
        """
        Read table data from MinIO with partition filtering and time-travel support.
        
        Args:
            schema_name: Schema name
            table_name: Table name
            columns: Optional list of columns to read
            partition_filter: Optional dict to filter partitions
            limit: Optional row limit
            time_travel_timestamp: Optional timestamp for time-travel query
            
        Returns:
            DataFrame with the table data
        """
        # Build base path
        if partition_filter:
            folder_path = self._build_path(schema_name, table_name, partition_filter)
        else:
            folder_path = self._build_path(schema_name, table_name)
        
        # Construct full path for PyArrow
        full_path = f"{self.bucket_name}/{folder_path}"
        
        s3_fs = self.filesystem
        
        if self.file_type == "parquet":
            filters = [(p.column, p.operator.value, p.value) for p in filters] if filters else None
            dataset = pq.ParquetDataset(full_path, filesystem=s3_fs, filters = filters)
        else:
            raise NotImplementedError(f"File type {self.file_type} is not supported yet.")
        
        if columns:
            table = dataset.read(columns=columns)
        else:
            table = dataset.read()
        
        # Apply limit
        if limit is not None:
            table = table.slice(0, limit)
        
        df = table.to_pandas()
        
        log.info("Table data read",
                schema_name=schema_name,
                table_name=table_name,
                rows=len(df),
                partition_filter=partition_filter,
                filters = filters,
                limit = limit)
        
        return df
    
    def list_files(
        self,
        schema_name: str,
        table_name: str,
        partition_filter: Optional[dict] = None
    ) -> list[dict]:
        """
        List all Parquet files for a table (useful for time-travel).
        
        Args:
            schema_name: Schema name
            table_name: Table name
            partition_filter: Optional dict to filter partitions
            
        Returns:
            List of dicts with file metadata (path, size, last_modified)
        """
        # Build path
        if partition_filter:
            prefix = self._build_path(schema_name, table_name, partition_filter)
        else:
            prefix = self._build_path(schema_name, table_name)
        
        # Ensure prefix ends with /
        if not prefix.endswith("/"):
            prefix += "/"
        
        # List objects with prefix
        objects = self.client.list_objects(
            self.bucket_name,
            prefix=prefix,
            recursive=True
        )
        
        files = []
        for obj in objects:
            # Skip marker files
            if obj.object_name.endswith(('.schema', '.table')):
                continue
            
            # Only include .parquet files
            if obj.object_name.endswith('.parquet'):
                files.append({
                    "file_path": obj.object_name,
                    "size_bytes": obj.size,
                    "last_modified": obj.last_modified,
                    "etag": obj.etag
                })
        
        log.info("Files listed",
                schema_name=schema_name,
                table_name=table_name,
                file_count=len(files),
                partition_filter=partition_filter)
        
        return files
    
    def list_schemas(self) -> list[str]:
        """
        List all schemas (top-level folders) in the bucket.
        
        Returns:
            List of schema names
        """
        objects = self.client.list_objects(self.bucket_name, recursive=False)
        
        schemas = set()
        for obj in objects:
            # Extract first part of path
            parts = obj.object_name.split('/')
            if parts[0]:
                schemas.add(parts[0])
        
        return sorted(list(schemas))
    
    def list_tables(self, schema_name: str) -> list[str]:
        """
        List all tables in a schema.
        
        Args:
            schema_name: Schema name
            
        Returns:
            List of table names
        """
        prefix = f"{schema_name}/"
        objects = self.client.list_objects(self.bucket_name, prefix=prefix, recursive=False)
        
        tables = set()
        for obj in objects:
            # Extract table name (second part of path)
            parts = obj.object_name.split('/')
            if len(parts) >= 2 and parts[1]:
                tables.add(parts[1])
        
        return sorted(list(tables))