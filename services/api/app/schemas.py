from pydantic import BaseModel
from datetime import datetime
from typing import Optional, List

class Transaction(BaseModel):
    id: int
    transaction_id: str
    store_id: Optional[str]
    amount: float
    status: Optional[str]
    transaction_date: datetime
    ingested_at: datetime

class TransactionPage(BaseModel):
    items: List[Transaction]
    next_cursor: Optional[int]
    has_more: bool

class IngestionLog(BaseModel):
    id: int
    file_name: str
    file_size: int
    status: str
    rows_ingested: int
    rows_rejected: int
    error_message: Optional[str]
    started_at: datetime
    completed_at: Optional[datetime]