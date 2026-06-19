
from typing import Protocol
import sqlglot

from tiny_otf_ducklake.data.storage import BaseStorage

class EngineProtocol(Protocol):
    def execute(self, query: str):
        ...


class TinyDuckEngine:
    def __init__(self, storage: BaseStorage):
        self.storage = storage

    def execute(self, query: str):
        # Parse the SQL query using sqlglot
        parsed_query = sqlglot.parse_one(query)
        
        # For demonstration, we will just print the parsed query
        print("Parsed Query:", parsed_query)

        # Here you would implement the logic to convert the parsed query into operations
        # on your storage engine and execute it. For now, we will just call a placeholder.
        result = self.storage.read(folder_path="path/to/data", columns=None, limit=None)
        return result