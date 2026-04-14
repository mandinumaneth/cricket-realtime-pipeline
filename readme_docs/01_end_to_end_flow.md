# End-to-End Pipeline Flow

## Purpose

This document explains how data moves through the full cricket real-time pipeline, from API ingestion to analytics and dashboard output.

## High-Level Flow

1. Poller reads live commentary events from Cricbuzz RapidAPI.
2. Poller compares incoming events against local seen state and keeps only new balls.
3. Poller publishes valid event payloads to Kafka topic `ipl-balls`.
4. Consumer reads Kafka events, validates schema and value ranges, then writes to PostgreSQL.
5. Invalid events are pushed to RabbitMQ dead-letter queue.
6. Retry worker consumes dead-letter messages and stores them in `balls.failed_log`.
7. Parquet archiver exports PostgreSQL deliveries into partitioned Parquet files.
8. Streamlit dashboard reads PostgreSQL and presents scores, charts, KPIs, and pipeline health.

## Runtime Control Flow

The pipeline now includes API quota-safe controls:

1. Dashboard writes poller control state to `data/control/poller_control.json`.
2. Poller reads this file each cycle before calling live APIs.
3. Poller skips API calls when:

- polling is stopped, or
- polling is enabled but current Sri Lanka time is before scheduled start time.

4. Poller resumes immediately when controls allow polling.

## Data Domains

- Operational match metadata: `balls.matches`
- Ball-by-ball fact stream: `balls.deliveries`
- Failed event audit trail: `balls.failed_log`
- Analytical file store: `data/parquet/ipl/match_id=<id>/date=<yyyy-mm-dd>/`

## Event Lifecycle Details

### Ingestion

- Source: RapidAPI Cricbuzz endpoints.
- Format: JSON payloads with commentary and match metadata.
- Dedup key: inning + over_number + ball_number.

### Transport

- Kafka stores event stream with producer acknowledgments.
- Consumer group enables scalable stream processing.

### Validation and Persistence

- Value checks: over range, ball range, runs range, required text fields.
- Idempotent insert: unique constraint on match + inning + over + ball.

### Recovery and Audit

- Invalid records are not dropped.
- They are routed to RabbitMQ and persisted into failed log table with reason.

### Analytics and Presentation

- Dashboard calculates run rates, throughput, freshness lag, and failure ratio.
- Data can also be consumed from Parquet for offline analytics.

## End-to-End Process Checklist

1. Start Docker services for Kafka, RabbitMQ, PostgreSQL.
2. Start consumer.
3. Start poller (live or mock).
4. Optionally start retry worker.
5. Start dashboard.
6. Use dashboard controls to start or stop live API polling.

## Why This Flow Is Data-Engineering Oriented

- Streaming ingestion and event-driven design.
- Explicit data quality gate before persistence.
- Dead-letter handling for reliability and traceability.
- Dual storage strategy: OLTP + analytical files.
- Operational observability with live pipeline metrics.
