from openpyxl import Workbook
from datetime import datetime, timedelta
import paramiko
import random
from dotenv import load_dotenv
import logging
import os

load_dotenv()

SFTP_HOST = os.getenv('SFTP_HOST', "localhost")
SFTP_PORT = 2222
SFTP_USER = os.getenv("SFTP_USER")
SFTP_PASSWORD = os.getenv("SFTP_PASSWORD")

local_filename = "sample_transactions_20260821.xlsx"
remote_path = f"upload/{local_filename}"

logging.basicConfig(level=logging.INFO, format="[uploader] %(asctime)s %(message)s")
log = logging.getLogger(__name__)

wb = Workbook()
ws = wb.active
ws.title = "transactions"
ws.append(["transaction_id", "store_id", "amount", "status", "transaction_date"])
base = datetime(2026, 8, 1)
for i in range(1, 201):
    ws.append([
        f"TXN{i:06d}",
        random.choice(["STORE01", "STORE02", "STORE03"]),
        round(random.uniform(10, 5000), 2),
        random.choice(["PAID", "PENDING", "FAILED"]),
        (base + timedelta(minutes=i*15)).strftime("%Y-%m-%d %H:%M:%S")
    ])

wb.save(local_filename)
log.info(f"Created {local_filename}")

try:
    transport = paramiko.Transport((SFTP_HOST, SFTP_PORT))
    transport.connect(username=SFTP_USER, password=SFTP_PASSWORD)
    sftp = paramiko.SFTPClient.from_transport(transport)
    log.info(f"Connected to SFTP...")
    sftp.put(local_filename, remote_path)
    log.info(f"Uploaded to {remote_path}")
finally:
    sftp.close()
    transport.close()


