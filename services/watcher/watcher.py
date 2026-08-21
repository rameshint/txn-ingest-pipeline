import os
import time
import json
import logging
from datetime import datetime

import paramiko
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="[watcher] %(asctime)s %(message)s")
log = logging.getLogger(__name__)

SFTP_HOST = os.getenv("SFTP_HOST", "sftp")
SFTP_PORT = int(os.getenv("SFTP_PORT", "22"))
SFTP_USER = os.getenv("SFTP_USER")
SFTP_PASSWORD = os.getenv("SFTP_PASSWORD")
REMOTE_DIR = "/upload"

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = "file-ingestion-events"
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "10"))
print(SFTP_HOST, SFTP_PORT, SFTP_USER, SFTP_PASSWORD)
print(KAFKA_BROKER, KAFKA_TOPIC)

# In-memory dedup cache for this process's lifetime.
# Real idempotency lives in Postgres (file_ingestion_log) once the parser exists.
seen = set()


def get_producer():
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )


def connect_sftp():
    transport = paramiko.Transport((SFTP_HOST, SFTP_PORT))
    transport.connect(username=SFTP_USER, password=SFTP_PASSWORD)
    sftp = paramiko.SFTPClient.from_transport(transport)
    return sftp, transport


def poll_once(sftp, producer):
    entries = sftp.listdir_attr(REMOTE_DIR)
    xlsx_files = [e for e in entries if e.filename.endswith(".xlsx")]

    for entry in xlsx_files:
        key = f"{entry.filename}:{entry.st_size}:{entry.st_mtime}"
        if key in seen:
            continue
        seen.add(key)

        event = {
            "fileName": entry.filename,
            "remotePath": f"{REMOTE_DIR}/{entry.filename}",
            "size": entry.st_size,
            "modifiedAt": datetime.utcfromtimestamp(entry.st_mtime).isoformat(),
            "detectedAt": datetime.utcnow().isoformat(),
        }

        producer.send(KAFKA_TOPIC, key=entry.filename, value=event)
        producer.flush()
        log.info(f"Queued event for {entry.filename}")


def main():
    log.info("Starting poll loop...")
    producer = get_producer()

    while True:
        try:
            sftp, transport = connect_sftp()
            poll_once(sftp, producer)
            sftp.close()
            transport.close()
        except Exception as e:
            log.error(f"Poll error: {e}")

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()