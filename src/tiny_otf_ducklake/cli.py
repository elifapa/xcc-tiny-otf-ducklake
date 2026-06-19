import os
import typer
from tiny_otf_ducklake.data.storage import MinioObjectStorage
from tiny_otf_ducklake.sql_engine.engine import TinyDuckEngine

storage = MinioObjectStorage(
    url=os.getenv("MINIO_ENDPOINT"),
    username=os.getenv('MINIO_ROOT_USER'),
    password=os.getenv('MINIO_ROOT_PASSWORD'),
    bucket_name=os.getenv('CATALOG_NAME'),
    is_secure=False,
    file_type="parquet"
)   

engine = TinyDuckEngine(storage=storage)

app = typer.Typer()

@app.command()
def hello(name: str):
    print(f"Hello {name}")


@app.command()
def execute(query: str):
    engine.execute(query)
    
