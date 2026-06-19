"""
Example demonstrating auto-partitioning in write_table().

The write_table() method now supports two modes:
1. Non-partitioned: Write entire DataFrame to a single file
2. Auto-partitioned: Automatically split DataFrame by partition columns
"""

import pandas as pd
from tiny_otf_ducklake.data.storage import MinioObjectStorage
print("Initializing MinIO Storage")
storage = MinioObjectStorage(
    url=os.getenv("MINIO_ENDPOINT", "localhost:9002"),
    username=os.getenv('MINIO_ROOT_USER', 'minioadmin'),
    password=os.getenv('MINIO_ROOT_PASSWORD', 'minioadmin'),
    bucket_name=os.getenv('CATALOG_NAME', 'ducklake'),
    is_secure=False,
    file_type="parquet"
)
# Example DataFrame with mixed partition values
df = pd.DataFrame({
    'id': [1, 2, 3, 4, 5, 6],
    'product': ['laptop', 'mouse', 'keyboard', 'monitor', 'webcam', 'speaker'],
    'price': [999.99, 29.99, 79.99, 299.99, 89.99, 49.99],
    'region': ['US', 'US', 'EU', 'EU', 'APAC', 'APAC'],
    'category': ['electronics', 'accessories', 'accessories', 'electronics', 'electronics', 'accessories']
})

# ============================================================
# OPTION 1: Non-partitioned write
# ============================================================
# Results in: bucket/schema/table/data_timestamp.parquet
# All 6 rows in one file

results = storage.write_table(
    schema_name='sales_db',
    table_name='products',
    dataframe=df
)
# Returns: [{"file_path": "...", "row_count": 6, ...}]

# ============================================================
# OPTION 2: Single-column partitioning
# ============================================================
# Results in:
#   bucket/schema/table/region=US/data_timestamp.parquet (2 rows)
#   bucket/schema/table/region=EU/data_timestamp.parquet (2 rows)
#   bucket/schema/table/region=APAC/data_timestamp.parquet (2 rows)

results = storage.write_table(
    schema_name='sales_db',
    table_name='products',
    dataframe=df,
    partition_columns=['region']  # Automatically groups by region
)
# Returns: [
#   {"file_path": "...region=APAC/...", "row_count": 2, "partition_values": {"region": "APAC"}},
#   {"file_path": "...region=EU/...", "row_count": 2, "partition_values": {"region": "EU"}},
#   {"file_path": "...region=US/...", "row_count": 2, "partition_values": {"region": "US"}}
# ]

# ============================================================
# OPTION 3: Multi-column partitioning
# ============================================================
# Results in:
#   bucket/schema/table/region=US/category=accessories/data_timestamp.parquet (1 row)
#   bucket/schema/table/region=US/category=electronics/data_timestamp.parquet (1 row)
#   bucket/schema/table/region=EU/category=accessories/data_timestamp.parquet (1 row)
#   bucket/schema/table/region=EU/category=electronics/data_timestamp.parquet (1 row)
#   bucket/schema/table/region=APAC/category=accessories/data_timestamp.parquet (1 row)
#   bucket/schema/table/region=APAC/category=electronics/data_timestamp.parquet (1 row)

results = storage.write_table(
    schema_name='sales_db',
    table_name='products',
    dataframe=df,
    partition_columns=['region', 'category']  # Automatically groups by both
)
# Returns: 6 file results, one for each unique combination

# ============================================================
# KEY BENEFITS:
# ============================================================
# 1. No manual DataFrame splitting required
# 2. Partition columns are automatically removed from file data (stored in path)
# 3. Supports any number of partition columns
# 4. Each unique combination gets its own file
# 5. Enables partition pruning when reading (faster queries)
