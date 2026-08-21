from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from typing import Optional
from datetime import datetime

from .db import get_db_cursor
from .schemas import TransactionPage, IngestionLog

app = FastAPI(title="Transaction Viewer API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # tighten to specific origin(s) in production
    allow_methods=["GET"],
    allow_headers=["*"],
)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/transactions", response_model=TransactionPage)
def list_transactions(
    cursor: Optional[int] = Query(None, description="id of last row from previous page"),
    limit: int = Query(50, ge=1, le=200),
    store_id: Optional[str] = None,
    status: Optional[str] = None,
    date_from: Optional[datetime] = None,
    date_to: Optional[datetime] = None,
    search: Optional[str] = Query(None, description="matches transaction_id"),
):
    conditions = []
    params = []

    if cursor is not None:
        conditions.append("id < %s")
        params.append(cursor)
    if store_id:
        conditions.append("store_id = %s")
        params.append(store_id)
    if status:
        conditions.append("status = %s")
        params.append(status.upper())
    if date_from:
        conditions.append("transaction_date >= %s")
        params.append(date_from)
    if date_to:
        conditions.append("transaction_date <= %s")
        params.append(date_to)
    if search:
        conditions.append("transaction_id ILIKE %s")
        params.append(f"%{search}%")

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""

    query = f"""
        SELECT id, transaction_id, store_id, amount, status, transaction_date, ingested_at
        FROM transactions
        {where_clause}
        ORDER BY id DESC
        LIMIT %s
    """
    params.append(limit + 1)  # fetch one extra to know if there's a next page

    with get_db_cursor() as cur:
        cur.execute(query, params)
        rows = cur.fetchall()

    has_more = len(rows) > limit
    items = rows[:limit]
    next_cursor = items[-1]["id"] if has_more and items else None

    return {"items": items, "next_cursor": next_cursor, "has_more": has_more}


@app.get("/api/stores")
def list_stores():
    with get_db_cursor() as cur:
        cur.execute("SELECT DISTINCT store_id FROM transactions ORDER BY store_id")
        return [r["store_id"] for r in cur.fetchall()]


@app.get("/api/ingestion-logs", response_model=list[IngestionLog])
def list_ingestion_logs(limit: int = Query(20, ge=1, le=100)):
    with get_db_cursor() as cur:
        cur.execute(
            """
            SELECT id, file_name, file_size, status, rows_ingested, rows_rejected,
                   error_message, started_at, completed_at
            FROM file_ingestion_log
            ORDER BY started_at DESC
            LIMIT %s
            """,
            (limit,),
        )
        return cur.fetchall()


@app.get("/api/stats")
def stats():
    with get_db_cursor() as cur:
        cur.execute("SELECT COUNT(*) AS total FROM transactions")
        total = cur.fetchone()["total"]
        cur.execute(
            "SELECT status, COUNT(*) AS count FROM transactions GROUP BY status"
        )
        by_status = cur.fetchall()
    return {"total_transactions": total, "by_status": by_status}