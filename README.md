# IPL Real-Time Streaming Pipeline

Real-time IPL ball-by-ball ingestion and analytics pipeline using Cricbuzz API, Kafka, RabbitMQ, PostgreSQL, Parquet, and Streamlit.

## Architecture

```text
┌─────────────────────────────────────────────────────────────────────┐
│                    DOCKER COMPOSE NETWORK                          │
│                                                                     │
│  ┌──────────┐    ┌───────────────┐    ┌──────────────────────────┐  │
│  │Zookeeper │◄───│  KAFKA BROKER  │    │  RABBITMQ                │  │
│  │port:2181 │    │  port:9092     │    │  AMQP:5672  UI:15672     │  │
│  └──────────┘    └───────▲────────┘    └─────────────▲────────────┘  │
│                          │                             │               │
│  ┌───────────────────────┴──────────┐   ┌─────────────┴──────────┐   │
│  │  POLLER + PRODUCER (poller.py)   │   │  RETRY WORKER          │   │
│  │  Calls Cricbuzz API only when    │   │  (retry_worker.py)     │   │
│  │  dashboard control allows it     │   │                        │   │
│  │  (start/stop + LK schedule gate) │   │                        │   │
│  │  Diffs response to find new balls│   │  Reads failed events   │   │
│  │  Publishes to topic: ipl-balls   │   │  from queue: ipl-failed│   │
│  └───────────────────────────────────┘   └─────────────────────────┘   │
│                                                                     │
│  ┌───────────────────────────────────────────────────────────────┐   │
│  │                  CONSUMER (consumer.py)                       │   │
│  │  Kafka -> validate -> PostgreSQL / RabbitMQ                  │   │
│  │  Triggers parquet archiver every N valid events              │   │
│  └────────────────────────────┬──────────────────────────────────┘   │
│                               │                                       │
│                    ┌──────────▼──────────┐                            │
│                    │    POSTGRESQL       │                            │
│                    │    port: 5433       │                            │
│                    │    schema: balls    │                            │
│                    │    deliveries       │                            │
│                    │    matches          │                            │
│                    │    failed_log       │                            │
│                    └─────────────────────┘                            │
│                                                                     │
│  data/parquet/ipl/match_id=<id>/date=<date>/*.parquet              │
└─────────────────────────────────────────────────────────────────────┘

STREAMLIT DASHBOARD (dashboard.py)
Reads PostgreSQL every 5s for score, worm chart, ball feed, player stats, and pipeline health.
```

## Tech Stack

| Tool            |         Version | Role                                 |
| --------------- | --------------: | ------------------------------------ |
| Python          |           3.11+ | Runtime                              |
| Apache Kafka    |    Docker image | Event streaming backbone             |
| RabbitMQ        | 3.13-management | Dead letter queue for invalid events |
| PostgreSQL      |              16 | Operational store                    |
| Zookeeper       |         bundled | Kafka metadata coordination          |
| streamlit       |          1.41.1 | Live dashboard                       |
| kafka-python-ng |           2.2.3 | Kafka producer/consumer client       |
| pika            |           1.3.2 | RabbitMQ AMQP client                 |
| psycopg2-binary |          2.9.10 | PostgreSQL driver                    |
| pandas          |           2.2.3 | Data processing                      |
| pyarrow         |          18.1.0 | Parquet read/write                   |
| altair          |           5.5.0 | Run worm charting                    |
| requests        |          2.32.3 | Cricbuzz API calls                   |
| python-dotenv   |           1.0.1 | Environment config loading           |

## Documentation Guides

Detailed tool, technique, database, and flow documentation is available in `readme_docs/`:

- [Docs navigation](readme_docs/00_docs_navigation.md)
- [End-to-end flow](readme_docs/01_end_to_end_flow.md)
- [Poller and API ingestion](readme_docs/02_api_ingestion_poller.md)
- [Kafka streaming layer](readme_docs/03_kafka_streaming_layer.md)
- [Consumer validation and storage](readme_docs/04_consumer_validation_storage.md)
- [RabbitMQ dead-letter and retry worker](readme_docs/05_rabbitmq_dlq_retry.md)
- [PostgreSQL database design](readme_docs/06_postgresql_database_design.md)
- [Parquet archival process](readme_docs/07_parquet_archival.md)
- [Dashboard and observability](readme_docs/08_dashboard_observability.md)
- [Docker orchestration runtime](readme_docs/09_docker_orchestration_runtime.md)
- [Data engineering techniques](readme_docs/10_data_engineering_techniques.md)

## Project Structure

```text
.
├── .env.example
├── .gitignore
├── README.md
├── readme_docs/
│   ├── 00_docs_navigation.md
│   ├── 01_end_to_end_flow.md
│   ├── 02_api_ingestion_poller.md
│   ├── 03_kafka_streaming_layer.md
│   ├── 04_consumer_validation_storage.md
│   ├── 05_rabbitmq_dlq_retry.md
│   ├── 06_postgresql_database_design.md
│   ├── 07_parquet_archival.md
│   ├── 08_dashboard_observability.md
│   ├── 09_docker_orchestration_runtime.md
│   └── 10_data_engineering_techniques.md
├── requirements.txt
├── docker/
│   └── docker-compose.yml
├── sql/
│   └── init.sql
├── src/
│   ├── poller.py
│   ├── consumer.py
│   ├── retry_worker.py
│   ├── parquet_archiver.py
│   └── dashboard.py
├── scripts/
│   └── test_api.py
└── data/
    └── parquet/
        └── ipl/
```

## Setup

1. Install Docker Desktop and ensure it is running.
2. Create and activate a virtual environment.
3. Install Python dependencies.
4. Create `.env` from `.env.example` and fill secrets.
5. Start containers.

```powershell
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt
copy .env.example .env
cd docker
docker compose up -d
cd ..
```

## Run Pipeline (5 terminals)

### Terminal 1: Verify API key and live match IDs

```powershell
python scripts/test_api.py
```

Set `ACTIVE_MATCH_ID` in `.env` from output.

### Terminal 2: Consumer

```powershell
.\.venv\Scripts\activate
python src/consumer.py
```

### Terminal 3: Poller / Producer

Live mode:

```powershell
python src/poller.py
```

Live mode (all currently live matches):

```powershell
python src/poller.py --all-live
```

Live mode (all currently live IPL matches only):

```powershell
python src/poller.py --all-live --ipl-only
```

Mock mode (offline, no API key required):

```powershell
python src/poller.py --mock
```

Dashboard supports selecting any ingested match from a dropdown, shows a live match snapshot,
supports IPL-only filtering, displays Sri Lanka time (Asia/Colombo), and includes data-engineering KPIs
(freshness lag, throughput, and DLQ failure ratio).

Use the dashboard control panel to manage API usage:

- Click Start API Polling to allow live RapidAPI requests.
- Click Stop API Polling to pause all live API requests.
- Keep schedule gate enabled to start polling after a daily LK time (default 19:00).

### Terminal 4: Retry Worker

```powershell
python src/retry_worker.py
```

### Terminal 5: Dashboard

```powershell
streamlit run src/dashboard.py
```

## Run Parquet Archiver Manually

```powershell
python src/parquet_archiver.py --match-id <MATCH_ID>
```

Expected output includes compression details per batch.

## Verification SQL

```sql
SELECT COUNT(*) FROM balls.deliveries;

SELECT batsman,
       SUM(runs_scored)                           AS runs,
       COUNT(*)                                   AS balls,
       SUM(CASE WHEN runs_scored = 4 THEN 1 END) AS fours,
       SUM(CASE WHEN runs_scored = 6 THEN 1 END) AS sixes,
       ROUND(SUM(runs_scored) * 100.0 / COUNT(*), 1) AS strike_rate
FROM balls.deliveries
WHERE match_id = '12345' AND inning = 1
GROUP BY batsman
ORDER BY runs DESC;

SELECT error_reason, COUNT(*)
FROM balls.failed_log
GROUP BY error_reason;
```

## Screenshots To Add

Add these screenshots to this README before sharing publicly:

1. Streamlit dashboard with live data.
2. RabbitMQ queue page at http://localhost:15672.
3. Parquet compression logs from archiver.
4. SQL query result showing batting card.

## Notes

- `.env` is ignored by git and must never be committed.
- Poller live mode uses RapidAPI endpoint quota limits; use mock mode for development.
- Poller obeys `data/control/poller_control.json` (written by dashboard controls) before calling any live API.
- The retry queue is durable and failed events are persisted into `balls.failed_log`.
