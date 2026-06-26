import os
import typer
from tiny_otf_ducklake.sql_engine.engine import TinyDuckEngine


def build_engine() -> TinyDuckEngine:
    """Build a TinyDuckEngine from environment configuration."""
    return TinyDuckEngine(
        storage_backend="minio",
        storage_url=os.getenv("MINIO_ENDPOINT"),
        storage_username=os.getenv('MINIO_ROOT_USER'),
        storage_password=os.getenv('MINIO_ROOT_PASSWORD'),
        storage_bucket_name=os.getenv('CATALOG_NAME'),
        storage_is_secure=False,
        storage_file_type="parquet",
        metadata_backend="duckdb",
        metadata_database="metadata/metadata.db"
    )

app = typer.Typer()

@app.command()
def hello(name: str):
    print(f"Hello {name}")


@app.command()
def execute(query: str):
    with build_engine() as engine:
        result = engine.execute(query)
        if result is not None:
            print(result)
