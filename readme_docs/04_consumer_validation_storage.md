# Consumer Validation and Storage

## Tool

- Main script: `src/consumer.py`
- Dependencies: Kafka consumer, PostgreSQL driver, RabbitMQ client

## Purpose

The consumer is the data quality gate and persistence engine. It validates incoming Kafka events, writes trusted records to PostgreSQL, and routes invalid messages to RabbitMQ.

## Input

- Stream of JSON messages from Kafka topic `ipl-balls`

## Output

- Valid rows in `balls.deliveries`
- Invalid rows forwarded to RabbitMQ queue `ipl-failed`
- Periodic parquet archiver trigger after configurable batch count

## Validation Rules

- `match_id` must exist
- `over_number` in [0, 19]
- `ball_number` in [1, 9]
- `runs_scored` in [0, 6]
- `batsman` and `bowler` required

## Storage Process

1. Poll Kafka for records.
2. Normalize data types and parse timestamps.
3. Validate fields.
4. If invalid:

- publish message and reason to RabbitMQ
- continue processing next message

5. If valid:

- perform insert into `balls.deliveries`
- rely on unique key to avoid duplicates
- commit transaction

## Idempotency Strategy

`balls.deliveries` has unique constraint on:

- match_id
- inning
- over_number
- ball_number

Consumer uses `ON CONFLICT DO NOTHING` to ensure replay-safe writes.

## Parquet Trigger

After every N valid events (`PARQUET_BATCH_SIZE`):

- call archiver for current match id
- export new rows to partitioned Parquet

## Error Handling

- DB insert error -> rollback -> route to RabbitMQ with error reason.
- Consumer-level exceptions are handled without crashing the entire pipeline whenever possible.

## Data-Engineering Value

- Strong data quality boundary.
- Explicit invalid-data routing.
- Transactional persistence with idempotent behavior.
- Online processing plus offline archival integration.
