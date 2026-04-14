# RabbitMQ Dead-Letter and Retry Worker

## Tools

- Broker: RabbitMQ (management image)
- Queue: `ipl-failed`
- Worker script: `src/retry_worker.py`

## Purpose

RabbitMQ is used as dead-letter transport for invalid or failed-to-store events. This ensures that problematic records are captured and audited instead of being silently lost.

## Flow

1. Consumer finds invalid event or DB insert failure.
2. Consumer publishes payload + reason to `ipl-failed` queue.
3. Retry worker consumes one message at a time.
4. Retry worker writes failed payload and reason to `balls.failed_log`.
5. Message is acknowledged only after successful DB write.

## Process Details

### Producer Side (consumer)

- Builds dead-letter payload with:
- raw message
- error reason
- failure timestamp
- Publishes with persistent delivery mode.

### Worker Side (retry_worker)

- Uses durable queue declaration.
- Uses `prefetch_count=1` for safe, controlled consumption.
- On successful insert: `basic_ack`.
- On failure: `basic_nack` with requeue true.

## Database Sink

Failed records are stored in:

- table: `balls.failed_log`
- columns: `raw_message`, `error_reason`, `failed_at`

## Operational Benefits

- Complete audit trail for bad records.
- Supports debugging and quality improvement loops.
- Prevents data loss while maintaining main pipeline throughput.

## Reliability Techniques

- Durable queue configuration.
- Explicit ack/nack handling.
- Reconnect loop in worker for resilience.
- Heartbeat and blocked-timeout settings to avoid stale channels.
