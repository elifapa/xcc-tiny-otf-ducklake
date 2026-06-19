
import os
from datetime import datetime
from typing import Optional
import duckdb
import json

from tiny_otf_ducklake.config.logging import log


class MetadataManager:
    """Manages metadata for schemas, tables, columns, and data files using DuckDB."""
    ...