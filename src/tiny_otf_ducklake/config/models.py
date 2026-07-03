from pydantic import BaseModel, Field
from typing import Optional
from enum import Enum

class Operator(str, Enum):
    EQ = "="
    GT = ">"
    GTE = ">="
    LT = "<"
    LTE = "<="
    NEQ = "!="

class Column(BaseModel):
    name: str
    type: str


class ColumnPredicate(BaseModel):
    """A single WHERE condition, e.g. region = 'US' or id > 10."""
    column: str
    operator: Operator          # '=', '>', '>=', '<', '<=', '!=', 'IN', ...
    value: object


class ScanSpec(BaseModel):
    """Everything needed to read a table. Add fields here as features grow."""
    schema_name: str
    table_name: str
    columns: Optional[list[str]] = None        # None => all columns
    filters: list[ColumnPredicate] = Field(default_factory=list)
    limit: Optional[int] = None
    # future, no signature churn:
    # order_by: list[tuple[str, str]] = ...
    # as_of_timestamp: Optional[datetime] = None
    # as_of_snapshot_id: Optional[int] = None

