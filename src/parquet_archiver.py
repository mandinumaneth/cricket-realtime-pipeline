import argparse
import json
import math
import os
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

import pandas as pd
import psycopg2
from dotenv import load_dotenv

load_dotenv(override=True)

ARCHIVE_STATE_FILE = Path("data/parquet/archive_state.json")


def _load_archive_state() -> Dict[str, Any]:
    if not ARCHIVE_STATE_FILE.exists():
        return {"matches": {}}

    try:
        return json.loads(ARCHIVE_STATE_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"matches": {}}


def _save_archive_state(state: Dict[str, Any]) -> None:
    ARCHIVE_STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    ARCHIVE_STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")


def _get_connection() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        dbname=os.getenv("POSTGRES_DB", "ipl_db"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )


def archive_match_to_parquet(
    match_id: Optional[str] = None,
    batch_size: Optional[int] = None,
    output_dir: Optional[str] = None,
) -> int:
    active_match_id = (match_id or os.getenv("ACTIVE_MATCH_ID", "")).strip()
    if not active_match_id:
        raise RuntimeError("match_id is required (pass --match-id or set ACTIVE_MATCH_ID)")

    parquet_batch_size = batch_size or int(os.getenv("PARQUET_BATCH_SIZE", "50"))
    parquet_output = Path(output_dir or os.getenv("PARQUET_OUTPUT_DIR", "data/parquet/ipl"))

    state = _load_archive_state()
    match_state = state.setdefault("matches", {}).setdefault(active_match_id, {"last_id": 0, "batch_no": 0})

    last_id = int(match_state.get("last_id", 0))
    batch_no = int(match_state.get("batch_no", 0))

    conn = _get_connection()
    try:
        query = """
            SELECT
                id,
                match_id,
                inning,
                over_number,
                ball_number,
                batsman,
                bowler,
                runs_scored,
                is_wicket,
                wicket_type,
                is_wide,
                is_no_ball,
                commentary,
                polled_at,
                processed_at
            FROM balls.deliveries
            WHERE match_id = %s AND id > %s
            ORDER BY id ASC
        """
        df = pd.read_sql_query(query, conn, params=[active_match_id, last_id])
    finally:
        conn.close()

    if df.empty:
        print(f"No new rows to archive for match {active_match_id} (last_id={last_id}).")
        return 0

    df["processed_at"] = pd.to_datetime(df["processed_at"], errors="coerce")

    total_rows = len(df)
    total_batches = math.ceil(total_rows / parquet_batch_size)
    print(f"Reading {total_rows} rows from PostgreSQL for match {active_match_id}...")

    written_files = 0
    for index in range(0, total_rows, parquet_batch_size):
        batch_df = df.iloc[index : index + parquet_batch_size].copy()
        batch_no += 1

        if batch_df["processed_at"].isna().all():
            batch_df["processed_at"] = datetime.utcnow()

        batch_df["partition_date"] = batch_df["processed_at"].dt.strftime("%Y-%m-%d").fillna(
            datetime.utcnow().strftime("%Y-%m-%d")
        )

        for date_value, date_df in batch_df.groupby("partition_date"):
            partition_dir = parquet_output / f"match_id={active_match_id}" / f"date={date_value}"
            partition_dir.mkdir(parents=True, exist_ok=True)

            file_path = partition_dir / f"batch_{batch_no:03d}.parquet"
            output_df = date_df.drop(columns=["partition_date"])
            output_df.to_parquet(file_path, index=False, compression="snappy")

            original_bytes = int(output_df.memory_usage(deep=True).sum())
            parquet_bytes = file_path.stat().st_size
            compression_pct = 0.0
            if original_bytes > 0:
                compression_pct = (1 - (parquet_bytes / original_bytes)) * 100

            written_files += 1
            print(
                f"Batch {batch_no}/{total_batches}: {len(output_df)} rows | "
                f"{parquet_bytes / (1024 * 1024):.3f} MB Parquet "
                f"(was {original_bytes / (1024 * 1024):.3f} MB in memory) "
                f"- {compression_pct:.1f}% compression"
            )

    match_state["last_id"] = int(df["id"].max())
    match_state["batch_no"] = batch_no
    _save_archive_state(state)

    print(f"Files written under: {parquet_output / f'match_id={active_match_id}'}")
    return written_files


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Archive IPL deliveries from PostgreSQL into Parquet")
    parser.add_argument("--match-id", help="Match ID to archive (defaults to ACTIVE_MATCH_ID)")
    parser.add_argument("--batch-size", type=int, help="Batch size for Parquet writes")
    parser.add_argument("--output-dir", help="Parquet output directory")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    try:
        archive_match_to_parquet(
            match_id=args.match_id,
            batch_size=args.batch_size,
            output_dir=args.output_dir,
        )
    except Exception as exc:
        print(f"Parquet archiver failed: {exc}")


if __name__ == "__main__":
    main()
