# SFTP Transaction Viewer

A full-stack pipeline that ingests transaction data from `.xlsx` files dropped on an SFTP server, processes them asynchronously via Kafka, stores them in PostgreSQL, and exposes them through a FastAPI backend and a React web UI.

## Architecture

```
[SFTP Server] → [File Watcher] → [Kafka] → [Parser/ETL Worker] → [PostgreSQL] → [FastAPI] → [React UI]
```

| Stage | Responsibility |
|---|---|
| **SFTP Server** | Landing zone for uploaded `.xlsx` transaction files |
| **File Watcher** | Polls SFTP for new files, publishes file-ready events to Kafka |
| **Kafka** | Decouples file detection from processing; enables retries and horizontal scaling |
| **Parser/ETL Worker** | Consumes events, downloads and parses `.xlsx`, validates rows, batch-inserts into Postgres |
| **PostgreSQL** | Stores normalized transactions and an ingestion audit log |
| **FastAPI Backend** | REST API with cursor-based pagination, filtering, and search |
| **React Frontend** | Web UI for browsing, filtering, and paginating transaction data |

## Tech Stack

- **Infra**: Docker, Docker Compose, Kafka (KRaft mode, no Zookeeper), PostgreSQL 16
- **File Watcher / Parser**: Python, `paramiko`, `kafka-python-ng`, `openpyxl`, `psycopg2`
- **Backend API**: FastAPI, `psycopg2`, Pydantic
- **Frontend**: React, Vite, Tailwind CSS

## Prerequisites

- Docker Engine + Docker Compose v2 (tested on WSL2 / Ubuntu 24.04)
- Ports free on host: `3000`, `5436`, `8000`, `8081`, `9092`, `9094`, `2222`

## Project Structure

```
txn-viewer/
├── docker-compose.yml
├── db-init/
│   └── 001_schema.sql          # Postgres schema (auto-run on first startup)
├── sftp-data/
│   └── upload/                 # SFTP landing folder (bind-mounted)
├── services/
│   ├── watcher/                # Python: polls SFTP, publishes to Kafka
│   ├── parser/                 # Python: consumes Kafka, parses xlsx, writes to Postgres
│   ├── api/                    # FastAPI backend
│   └── frontend/                # React + Vite + Tailwind UI
└── .env                        # Root-level secrets (Postgres/SFTP credentials)
```

## Getting Started

1. **Clone and configure environment variables**
   ```bash
   git clone <repo-url>
   cd txn-viewer
   cp .env.example .env
   ```
   Repeat `cp .env.example .env` inside each `services/*` folder that has one.

2. **Build and start everything**
   ```bash
   docker compose up -d --build
   docker compose ps
   ```
   All services should show as `running`/`healthy`.

3. **Upload a sample transaction file**
   ```bash
   sftp -P 2222 uploader@localhost
   sftp> put sample_transactions.xlsx upload/
   sftp> exit
   ```

4. **Open the app**
   - Frontend UI: [http://localhost:3000](http://localhost:3000)
   - API docs (Swagger): [http://localhost:8000/docs](http://localhost:8000/docs)
   - Kafka UI: [http://localhost:8081](http://localhost:8081)

## Expected xlsx Format

The parser expects a header row with these columns (case-insensitive):

| Column | Type |
|---|---|
| `transaction_id` | string, unique |
| `store_id` | string |
| `amount` | number |
| `status` | string (e.g. `PAID`, `PENDING`, `FAILED`) |
| `transaction_date` | datetime (`YYYY-MM-DD HH:MM:SS`) |

## Key Design Decisions

- **Queue-based decoupling** — the watcher only detects and announces files; the parser processes them independently, so a parser crash doesn't lose events and can retry.
- **Content-hash idempotency** — each file's SHA-256 hash is recorded in `file_ingestion_log` with a `UNIQUE` constraint, preventing duplicate ingestion even if the same file is re-announced or re-uploaded.
- **Per-row validation** — malformed rows are rejected and logged individually rather than failing the whole file.
- **Streaming xlsx parsing** — `openpyxl` is used in `read_only` mode to avoid loading large files fully into memory.
- **Cursor-based pagination** — both the API and UI paginate using the last-seen row `id` rather than `OFFSET`, avoiding performance degradation on large datasets.

## Useful Commands

```bash
# View logs for a specific service
docker compose logs -f <service-name>   # watcher | parser | api | frontend | postgres | kafka

# Check ingestion history
docker exec -it txn-postgres psql -U txnadmin -d transactions -c "SELECT * FROM file_ingestion_log ORDER BY started_at DESC;"

# Check transaction count
docker exec -it txn-postgres psql -U txnadmin -d transactions -c "SELECT COUNT(*) FROM transactions;"

# Tear down (keep data)
docker compose down

# Tear down and wipe all data
docker compose down -v
```

## Known Local-Dev Notes

- Project files should live on the native Linux filesystem in WSL (e.g. `~/projects/txn-viewer`), not under `/mnt/c/...`, for acceptable Docker bind-mount performance.
- The SFTP container's `upload/` folder must be owned by UID/GID `1001:1001` on the host to match the container's SFTP user — fix with `sudo chown -R 1001:1001 sftp-data/upload` if uploads fail with permission errors.
- Postgres's `db-init/` scripts only run against a fresh volume — if you change the schema, you'll need `docker compose down -v` (or drop just the `pg_data` volume) to re-trigger initialization.

## Roadmap / Possible Extensions

- Authentication (JWT/OAuth) on the API
- Async export endpoint (CSV/xlsx download of filtered results)
- Archival/cold-storage policy for old transactions
- Prometheus/Grafana monitoring for ingestion lag and failure rates
- Migrate Postgres to a partitioned/sharded setup for production-scale volume