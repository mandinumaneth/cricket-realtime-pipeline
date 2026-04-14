# Parquet Archiver and Analytical Storage

## Tool

- Script: `src/parquet_archiver.py`
- Format: Apache Parquet with Snappy compression

## Purpose

The Parquet archiver creates analytical snapshots from PostgreSQL deliveries for efficient historical processing and portfolio-ready data lake style storage.

## Input

- Source table: `balls.deliveries`
- Match id target from argument or environment
- Archive state from `data/parquet/archive_state.json`

## Output

Partitioned Parquet files:

- `data/parquet/ipl/match_id=<id>/date=<yyyy-mm-dd>/batch_<n>.parquet`

## Process

1. Load last archived id for match.
2. Query only new deliveries with id greater than last archived id.
3. Split data into configured batch sizes.
4. Partition by processed date.
5. Write parquet using Snappy compression.
6. Update archive state with new max id and batch number.

## Trigger Modes

- Automatic trigger from consumer every N valid events.
- Manual trigger via command:
- `python src/parquet_archiver.py --match-id <MATCH_ID>`

## Why Parquet

- Columnar format for faster analytical scans.
- Compression reduces storage footprint.
- Easy integration with Spark, DuckDB, Pandas, and cloud data tools.

## Recovery Behavior

- Incremental state tracking prevents duplicate exports.
- If no new data exists, archiver exits without writing files.

## Data-Engineering Benefits

- Enables separation of operational and analytical workloads.
- Supports long-term historical analysis independent of OLTP DB.
- Mimics common medallion/lakehouse ingestion patterns at project scale.
