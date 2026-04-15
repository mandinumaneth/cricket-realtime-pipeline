# Cricket Real-Time Pipeline Runbook

Lightweight operational guide for starting, checking, and stopping the IPL real-time streaming pipeline.

## What Runs

- `docker/docker-compose.yml` starts Zookeeper, Kafka, RabbitMQ, and PostgreSQL.
- `src/poller.py` fetches live or mock ball-by-ball data and publishes to Kafka topic `ipl-balls`.
- `src/consumer.py` validates events, writes good rows to PostgreSQL, and routes bad events to RabbitMQ queue `ipl-failed`.
- `src/retry_worker.py` drains `ipl-failed` into `balls.failed_log`.
- `src/parquet_archiver.py` archives new deliveries into `data/parquet/ipl/`.
- `src/dashboard.py` provides the Streamlit UI and controls the live polling gate.

## Prerequisites

- Docker Desktop is running.
- A Python virtual environment exists at `.venv`.
- `.env` is present and filled in. For live polling, `RAPIDAPI_KEY` and `RAPIDAPI_HOST=cricbuzz-cricket.p.rapidapi.com` must be set.
- If you want to archive a specific match, set `ACTIVE_MATCH_ID` or pass `--match-id` to the archiver.

## Start Sequence

Run these from the repository root.

```powershell
python -m venv .venv
& .venv/Scripts/Activate.ps1
pip install -r requirements.txt
copy .env.example .env
```

Start infrastructure:

```powershell
docker compose -f docker/docker-compose.yml up -d
```

Optional API smoke test:

```powershell
python scripts/test_api.py
```

Start the application processes in separate terminals:

```powershell
python src/consumer.py
python src/retry_worker.py
python src/poller.py --all-live --ipl-only
streamlit run src/dashboard.py
```

Use `python src/poller.py --mock` when you want offline data generation without calling the API.

## Normal Operating Checks

- Kafka topic: `ipl-balls`
- RabbitMQ queue: `ipl-failed`
- PostgreSQL database: `ipl_db`
- Main tables: `balls.matches`, `balls.deliveries`, `balls.failed_log`
- Dashboard URL: `http://localhost:8501`
- RabbitMQ UI: `http://localhost:15672`

Quick health check:

```powershell
docker compose -f docker/docker-compose.yml ps
```

If the dashboard control panel is enabled, the poller follows `data/control/poller_control.json` before making live API calls. The default schedule gate is based on Sri Lanka time (`Asia/Colombo`).

## Data Flow

1. Poller fetches a live ball event.
2. Poller publishes the event to Kafka.
3. Consumer validates the payload and inserts it into PostgreSQL.
4. Invalid or failed events are sent to RabbitMQ.
5. Retry worker persists failed events in `balls.failed_log`.
6. Parquet archiver writes snapshots to `data/parquet/ipl/match_id=<id>/date=<date>/`.

## Stop Sequence

1. Stop the four application terminals with `Ctrl + C`.
2. Bring down containers when you are finished:

```powershell
docker compose -f docker/docker-compose.yml down
```

If a Python process is left behind, terminate the matching `src/poller.py`, `src/consumer.py`, `src/retry_worker.py`, or `streamlit run src/dashboard.py` process from Task Manager or PowerShell.

## Common Issues

- `429 Too Many Requests`: RapidAPI quota is exhausted. Wait for reset or use `--mock`.
- Dashboard shows no new data: confirm the consumer, retry worker, and poller are still running, and check that API polling is enabled in the dashboard control panel.
- Consumer exits quickly: confirm Docker services are healthy and the database port is `5433`.
- No parquet output: ensure `ACTIVE_MATCH_ID` is set or pass `--match-id` to `src/parquet_archiver.py`.

## Useful Commands

```powershell
python src/parquet_archiver.py --match-id <MATCH_ID>
```

```sql
SELECT COUNT(*) FROM balls.deliveries;
SELECT COUNT(*) FROM balls.failed_log;
```

## Related Docs

- [README.md](README.md)
- [Run project in VS Code](readme_docs/11_run_project_in_vscode.md)
- [End-to-end flow](readme_docs/01_end_to_end_flow.md)
- [Docker orchestration runtime](readme_docs/09_docker_orchestration_runtime.md)
