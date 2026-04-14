# PostgreSQL Database Design

## Purpose

PostgreSQL is the operational data store for match metadata, validated deliveries, and failed-event logs.

## Schema

- Namespace: `balls`
- Core tables:
- `matches`
- `deliveries`
- `failed_log`

## Table: balls.matches

### Purpose

Stores one row per match for metadata and status.

### Important Columns

- `match_id` (unique business key)
- `team1`, `team2`
- `venue`
- `match_date`
- `status`

### Usage

Updated by poller metadata upsert so dashboard can show human-readable match context.

## Table: balls.deliveries

### Purpose

Fact table for ball-by-ball events.

### Important Columns

- `match_id`
- `inning`
- `over_number`
- `ball_number`
- `batsman`, `bowler`
- `runs_scored`
- `is_wicket`, `wicket_type`
- `is_wide`, `is_no_ball`
- `commentary`
- `polled_at`, `processed_at`

### Constraints

- Unique key: (`match_id`, `inning`, `over_number`, `ball_number`)
- Check constraints for valid run, over, and ball ranges

### Indexing

Indexes support:

- match filtering
- batsman and bowler analysis
- time-based queries

## Table: balls.failed_log

### Purpose

Stores events that failed validation or persistence in the main path.

### Columns

- `raw_message`
- `error_reason`
- `failed_at`

## Database Flow

1. Poller upserts `matches` metadata.
2. Consumer inserts validated events into `deliveries`.
3. Retry worker inserts failed events into `failed_log`.
4. Dashboard queries all three areas for analytics and health signals.

## Query Patterns

- Score aggregation by inning
- Batting and bowling cards
- Recent ball feed sorted by `processed_at`
- Throughput and freshness metrics
- Failure reason breakdown from `failed_log`

## Data-Engineering Notes

- OLTP table design supports near real-time updates.
- Strong constraints improve data quality at persistence boundary.
- Combined with Parquet exports, this creates a hybrid serving model:
- PostgreSQL for live operations
- Parquet for historical analytics
