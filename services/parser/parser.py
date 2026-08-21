import os
import json
import time
import hashlib
import logging
from datetime import datetime
from io import BytesIO

import paramiko
import psycopg2
from psycopg2.extras import execute_values
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from openpyxl import load_workbook
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="[parser] %(asctime)s %(message)s")
log = logging.getLogger(__name__)

SFTP_HOST = os.getenv("SFTP_HOST", "sftp")
SFTP_PORT = int(os.getenv("SFTP_PORT", "22"))
SFTP_USER = os.getenv("SFTP_USER")
SFTP_PASSWORD = os.getenv("SFTP_PASSWORD")

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = "file-ingestion-events"
KAFKA_GROUP_ID = "parser-worker-group"

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
    "dbname": os.getenv("POSTGRES_DB"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

REQUIRED_COLUMNS = ["transaction_id", "store_id", "amount", "status", "transaction_date"]
BATCH_SIZE = 500
MAX_RETRIES = 10


def get_consumer_with_retry():
    attempt = 0
    while attempt < MAX_RETRIES:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=[KAFKA_BROKER],
                group_id=KAFKA_GROUP_ID,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
            log.info("Connected to Kafka broker.")
            return consumer
        except NoBrokersAvailable:
            wait = min(2 ** attempt, 30)
            attempt += 1
            log.warning(f"Kafka not reachable (attempt {attempt}/{MAX_RETRIES}), retrying in {wait}s...")
            time.sleep(wait)
    raise RuntimeError("Could not connect to Kafka after max retries")


def download_file(remote_path: str) -> bytes:
    transport = paramiko.Transport((SFTP_HOST, SFTP_PORT))
    transport.connect(username=SFTP_USER, password=SFTP_PASSWORD)
    sftp = paramiko.SFTPClient.from_transport(transport)

    buf = BytesIO()
    sftp.getfo(remote_path, buf)

    sftp.close()
    transport.close()
    buf.seek(0)
    return buf.read()


def compute_hash(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def get_db_connection():
    return psycopg2.connect(**DB_CONFIG)


def already_processed(conn, file_hash: str):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, status FROM file_ingestion_log WHERE file_hash = %s", (file_hash,)
        )
        return cur.fetchone()


def start_ingestion_log(conn, file_name, file_size, file_hash):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO file_ingestion_log (file_name, file_size, file_hash, status)
            VALUES (%s, %s, %s, 'PROCESSING')
            RETURNING id
            """,
            (file_name, file_size, file_hash),
        )
        log_id = cur.fetchone()[0]
    conn.commit()
    return log_id


def finish_ingestion_log(conn, log_id, status, rows_ingested, rows_rejected, error_message=None):
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE file_ingestion_log
            SET status = %s, rows_ingested = %s, rows_rejected = %s,
                error_message = %s, completed_at = now()
            WHERE id = %s
            """,
            (status, rows_ingested, rows_rejected, error_message, log_id),
        )
    conn.commit()


def parse_rows(file_bytes: bytes):
    wb = load_workbook(BytesIO(file_bytes), read_only=True, data_only=True)
    ws = wb.active

    rows_iter = ws.iter_rows(values_only=True)
    header = [str(h).strip().lower() if h else "" for h in next(rows_iter)]

    missing = [c for c in REQUIRED_COLUMNS if c not in header]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    col_idx = {col: header.index(col) for col in REQUIRED_COLUMNS}

    valid_rows, rejected_count = [], 0

    for raw_row in rows_iter:
        try:
            txn_id = str(raw_row[col_idx["transaction_id"]]).strip()
            store_id = str(raw_row[col_idx["store_id"]]).strip()
            amount = float(raw_row[col_idx["amount"]])
            status = str(raw_row[col_idx["status"]]).strip().upper()
            txn_date_raw = raw_row[col_idx["transaction_date"]]

            txn_date = (
                txn_date_raw if isinstance(txn_date_raw, datetime)
                else datetime.strptime(str(txn_date_raw), "%Y-%m-%d %H:%M:%S")
            )

            if not txn_id or amount < 0:
                raise ValueError("invalid transaction_id or negative amount")

            valid_rows.append((txn_id, store_id, amount, status, txn_date))
        except Exception as e:
            rejected_count += 1
            log.warning(f"Rejected row: {raw_row} — {e}")

    return valid_rows, rejected_count


def insert_rows(conn, rows, log_id):
    if not rows:
        return
    with conn.cursor() as cur:
        for i in range(0, len(rows), BATCH_SIZE):
            batch = rows[i:i + BATCH_SIZE]
            batch_with_log = [(*r, log_id) for r in batch]
            execute_values(
                cur,
                """
                INSERT INTO transactions
                    (transaction_id, store_id, amount, status, transaction_date, source_file_id)
                VALUES %s
                ON CONFLICT (transaction_id) DO NOTHING
                """,
                batch_with_log,
            )
    conn.commit()


def process_event(event: dict):
    file_name = event["fileName"]
    remote_path = event["remotePath"]
    log.info(f"Processing {file_name}...")

    file_bytes = download_file(remote_path)
    file_hash = compute_hash(file_bytes)

    conn = get_db_connection()
    try:
        existing = already_processed(conn, file_hash)
        if existing:
            log.info(f"Skipping {file_name} — already processed (status={existing[1]})")
            return

        log_id = start_ingestion_log(conn, file_name, len(file_bytes), file_hash)

        try:
            rows, rejected = parse_rows(file_bytes)
            insert_rows(conn, rows, log_id)
            finish_ingestion_log(conn, log_id, "SUCCESS", len(rows), rejected)
            log.info(f"Done: {file_name} — {len(rows)} inserted, {rejected} rejected")
        except Exception as e:
            finish_ingestion_log(conn, log_id, "FAILED", 0, 0, error_message=str(e))
            log.error(f"Failed processing {file_name}: {e}")
    finally:
        conn.close()


def main():
    consumer = get_consumer_with_retry()
    log.info("Listening for file-ingestion-events...")

    for message in consumer:
        try:
            process_event(message.value)
        except Exception as e:
            log.error(f"Unhandled error processing message: {e}")


if __name__ == "__main__":
    main()