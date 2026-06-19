"""
Test script for MinIO storage layer functionality.
Tests schema/table creation, partitioned writes, and reads with time-travel.
"""
import os
import sys
import time
import pandas as pd
from datetime import datetime

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from tiny_otf_ducklake.data.storage import MinioObjectStorage

def print_section(title):
    print(f"\n{'='*60}")
    print(f"  {title}")
    print(f"{'='*60}\n")

def test_storage_layer():
    """Test all storage layer functionality."""
    
    # Initialize storage
    print_section("Initializing MinIO Storage")
    storage = MinioObjectStorage(
        url=os.getenv("MINIO_ENDPOINT", "localhost:9002"),
        username=os.getenv('MINIO_ROOT_USER', 'minioadmin'),
        password=os.getenv('MINIO_ROOT_PASSWORD', 'minioadmin'),
        bucket_name=os.getenv('CATALOG_NAME', 'ducklake'),
        is_secure=False,
        file_type="parquet"
    )
    
    # Ensure bucket exists
    storage.create_bucket()
    print("✓ Storage initialized")
    
    # Test 1: Create schema
    print_section("Test 1: Create Schema")
    schema_name = "test_schema"
    storage.create_schema(schema_name)
    print(f"✓ Created schema: {schema_name}")
    
    # Test 2: Create table
    print_section("Test 2: Create Table")
    table_name = "sales"
    storage.create_table(schema_name, table_name)
    print(f"✓ Created table: {schema_name}.{table_name}")
    
    # Test 3: Write data without partitions
    print_section("Test 3: Write Non-Partitioned Data")
    df1 = pd.DataFrame({
        'id': [1, 2, 3],
        'product': ['laptop', 'mouse', 'keyboard'],
        'price': [999.99, 29.99, 79.99],
        'date': ['2026-06-01', '2026-06-01', '2026-06-02']
    })
    
    result1 = storage.write_table(schema_name, table_name, df1)
    print(f"✓ Wrote {result1['row_count']} rows")
    print(f"  File: {result1['file_path']}")
    print(f"  Size: {result1['file_size_bytes']} bytes")
    
    # Wait a moment to ensure different timestamps
    time.sleep(1)
    
    # Test 4: Write more data (time-travel test)
    print_section("Test 4: Write Additional Data (Time-Travel)")
    df2 = pd.DataFrame({
        'id': [4, 5],
        'product': ['monitor', 'webcam'],
        'price': [299.99, 89.99],
        'date': ['2026-06-02', '2026-06-03']
    })
    
    result2 = storage.write_table(schema_name, table_name, df2)
    print(f"✓ Wrote {result2['row_count']} rows")
    print(f"  File: {result2['file_path']}")
    
    # Test 5: Create partitioned table
    print_section("Test 5: Create Partitioned Table")
    partition_table = "sales_partitioned"
    storage.create_table(schema_name, partition_table)
    print(f"✓ Created table: {schema_name}.{partition_table}")
    
    # Test 6: Write partitioned data (AUTO-PARTITIONING)
    print_section("Test 6: Write Data with Auto-Partitioning")
    
    # Single DataFrame with multiple partition values
    df_multi_partition = pd.DataFrame({
        'id': [101, 102, 103, 201, 202, 203],
        'product': ['laptop', 'mouse', 'keyboard', 'monitor', 'webcam', 'speaker'],
        'price': [999.99, 29.99, 79.99, 299.99, 89.99, 49.99],
        'region': ['US', 'US', 'US', 'EU', 'EU', 'EU'],
        'year': [2026, 2026, 2026, 2026, 2026, 2026]
    })
    
    # Write with auto-partitioning on 'region' column
    results = storage.write_table(
        schema_name, 
        partition_table, 
        df_multi_partition,
        partition_columns=['region']
    )
    
    print(f"✓ Auto-partitioned write created {len(results)} files:")
    for r in results:
        print(f"  - {r['file_path']}: {r['row_count']} rows, partition={r['partition_values']}")
    
    # Test 6b: Multi-column partitioning
    print_section("Test 6b: Multi-Column Auto-Partitioning")
    
    partition_table_multi = "sales_multi_partition"
    storage.create_table(schema_name, partition_table_multi)
    
    df_multi = pd.DataFrame({
        'id': [1, 2, 3, 4, 5, 6],
        'product': ['laptop', 'mouse', 'keyboard', 'monitor', 'webcam', 'speaker'],
        'price': [999.99, 29.99, 79.99, 299.99, 89.99, 49.99],
        'region': ['US', 'US', 'EU', 'EU', 'APAC', 'APAC'],
        'category': ['electronics', 'accessories', 'accessories', 'electronics', 'electronics', 'accessories']
    })
    
    results_multi = storage.write_table(
        schema_name,
        partition_table_multi,
        df_multi,
        partition_columns=['region', 'category']
    )
    
    print(f"✓ Multi-column partitioning created {len(results_multi)} files:")
    for r in results_multi:
        print(f"  - {r['file_path']}: {r['row_count']} rows")
        print(f"    Partitions: {r['partition_values']}")
    
    # Test 7: List files
    print_section("Test 7: List Files")
    files = storage.list_files(schema_name, table_name)
    print(f"✓ Found {len(files)} files for {schema_name}.{table_name}")
    for f in files:
        print(f"  - {f['file_path']} ({f['size_bytes']} bytes, {f['last_modified']})")
    
    files_partitioned = storage.list_files(schema_name, partition_table)
    print(f"\n✓ Found {len(files_partitioned)} files for {schema_name}.{partition_table}")
    for f in files_partitioned:
        print(f"  - {f['file_path']} ({f['size_bytes']} bytes)")
    
    # Test 8: Read table (all files, time-travel)
    print_section("Test 8: Read Table (All Files)")
    df_read = storage.read_table(schema_name, table_name)
    print(f"✓ Read {len(df_read)} rows from {schema_name}.{table_name}")
    print(df_read)
    
    # Test 9: Read with partition filter
    print_section("Test 9: Read with Partition Filter")
    df_us = storage.read_table(
        schema_name, 
        partition_table,
        partition_filter={'region': 'US'}
    )
    print(f"✓ Read {len(df_us)} rows from partition region=US")
    print(df_us)
    
    df_eu = storage.read_table(
        schema_name,
        partition_table,
        partition_filter={'region': 'EU'}
    )
    print(f"✓ Read {len(df_eu)} rows from partition region=EU")
    print(df_eu)
    
    # Read all partitions
    df_all_parts = storage.read_table(schema_name, partition_table)
    print(f"\n✓ Read all partitions: {len(df_all_parts)} rows total")
    print(df_all_parts)
    
    # Test 10: Read with column selection
    print_section("Test 10: Read with Column Selection")
    df_cols = storage.read_table(
        schema_name,
        table_name,
        columns=['product', 'price']
    )
    print(f"✓ Read {len(df_cols)} rows with selected columns")
    print(df_cols)
    
    # Test 11: Read with limit
    print_section("Test 11: Read with Limit")
    df_limit = storage.read_table(
        schema_name,
        table_name,
        limit=3
    )
    print(f"✓ Read {len(df_limit)} rows (limit=3)")
    print(df_limit)
    
    # Test 12: List schemas and tables
    print_section("Test 12: List Schemas and Tables")
    schemas = storage.list_schemas()
    print(f"✓ Schemas: {schemas}")
    
    tables = storage.list_tables(schema_name)
    print(f"✓ Tables in {schema_name}: {tables}")
    
    print_section("All Tests Completed Successfully! ✓")

if __name__ == "__main__":
    try:
        test_storage_layer()
    except Exception as e:
        print(f"\n❌ Test failed with error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
