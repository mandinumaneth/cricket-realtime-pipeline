# Kafka Streaming Layer

## Tool

- Broker: Apache Kafka (Docker)
- Client library: `kafka-python-ng`
- Topic: `ipl-balls`

## Purpose

Kafka acts as the real-time event backbone between ingestion and processing. It decouples API polling from downstream storage and analytics logic.

## Flow

1. Poller publishes each new ball event to Kafka.
2. Consumer subscribes to topic `ipl-balls`.
3. Consumer processes events in near real-time.
4. Offsets are committed by consumer group for continuity.

## Producer Process

- Serialize events as JSON bytes.
- Publish with `acks=all` for stronger delivery guarantees.
- Retry transient failures.
- Flush and close cleanly on shutdown.

## Consumer Process

- Read event batches via polling.
- Deserialize JSON into Python objects.
- Validate and route each message.
- Continue processing even if some messages fail validation.

## Why Kafka Here

- Loose coupling between API and database writes.
- Better resilience to temporary downstream slowdowns.
- Supports future scaling with multiple consumers.
- Maintains ordered partitions for event streams.

## Operational Notes

- Kafka is started via Docker Compose.
- Topic auto-creation is enabled for local development.
- Broker advertised listeners include localhost and internal Docker network.

## Failure Scenarios and Behavior

- Producer publish timeout: event log warning, loop continues.
- Consumer selector instability: consumer recreates connection.
- Broker startup delays: producer and consumer retry naturally as processes restart.

## Data Contract Assumption

Each Kafka message should contain these core fields:

- match_id
- inning
- over_number
- ball_number
- batsman
- bowler
- runs_scored
- is_wicket
- is_wide
- is_no_ball
- commentary
- polled_at

Validation of these happens in consumer, not broker.
