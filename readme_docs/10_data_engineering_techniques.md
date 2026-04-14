# Data Engineering Techniques Used

## Purpose

This document summarizes the core data-engineering patterns and techniques implemented in this project.

## 1. Stream Ingestion Pattern

- External API polling transformed into event stream.
- Producer-consumer architecture with Kafka decouples source from sink.

## 2. Idempotent Processing

- Deduplication at poller using seen state key.
- Unique constraint at DB layer guarantees replay-safe inserts.

## 3. Data Quality Gate

- Consumer validates schema and business ranges before persistence.
- Invalid events are isolated, not discarded.

## 4. Dead-Letter and Error Audit Pattern

- RabbitMQ stores failed records from main path.
- Retry worker persists failed records with reason into audit table.

## 5. Hybrid Storage Strategy

- PostgreSQL serves low-latency operational queries.
- Parquet stores compressed analytical snapshots for historical analysis.

## 6. Incremental Batch Archival

- Archiver uses last processed id state.
- Writes only newly arrived rows, reducing redundant IO.

## 7. Operational Observability

- Dashboard computes freshness lag, throughput, and failure ratio.
- Pipeline health panel exposes component-level indicators.

## 8. Quota-Aware Ingestion Control

- Control plane in dashboard to start or stop API polling.
- Time-window scheduling in Sri Lanka timezone to reduce unnecessary API usage.

## 9. Multi-Match and Domain Filtering

- Support for all live matches ingestion.
- IPL-only filter option for targeted processing.

## 10. Resilience and Recovery

- Retry loops and reconnect handling in long-running workers.
- Graceful degradation to mock mode when external API is unavailable.

## Suggested Extensions

1. Add schema registry style versioning for event contracts.
2. Add data quality trend dashboard over time.
3. Add historical backfill pipeline into data lake layer.
4. Add unit and integration test suite for each pipeline stage.
