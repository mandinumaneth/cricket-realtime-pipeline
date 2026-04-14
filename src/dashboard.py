import json
import os
import time
import warnings
from datetime import datetime, time as dt_time, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import altair as alt
import pandas as pd
import psycopg2
import requests
import streamlit as st
from dotenv import load_dotenv

load_dotenv(override=True)

LIVE_MATCHES_URL = "https://cricbuzz-cricket.p.rapidapi.com/matches/v1/live"
SRI_LANKA_TZ = ZoneInfo("Asia/Colombo")
SNAPSHOT_CACHE_SECONDS = int(os.getenv("LIVE_MATCHES_SNAPSHOT_CACHE_SECONDS", "180"))
GENERIC_TEAMS = {"Team 1", "Team 2", "Unknown", "Unknown Team"}
CONTROL_FILE = Path("data/control/poller_control.json")
DEFAULT_SERIES_FILTER_KEYWORDS = os.getenv(
    "LIVE_SERIES_FILTER_KEYWORDS",
    "IPL,Indian Premier League",
)

warnings.filterwarnings(
    "ignore",
    message="pandas only supports SQLAlchemy connectable",
    category=UserWarning,
)

st.set_page_config(page_title="Cricket Real-Time Dashboard", layout="wide")

st.markdown(
    """
    <style>
      .live-pill {
        display: inline-flex;
        align-items: center;
        border-radius: 999px;
        background: #ffe6e6;
        color: #9c1a1a;
        padding: 6px 12px;
        font-weight: 600;
      }
      .status-pill {
        display: inline-flex;
        align-items: center;
        border-radius: 999px;
        background: #e8f0ff;
        color: #16408b;
        padding: 6px 12px;
        font-weight: 600;
      }
      .live-dot {
        width: 10px;
        height: 10px;
        border-radius: 50%;
        background: #ff2f2f;
        margin-right: 8px;
        animation: pulse-dot 1.2s infinite;
      }
      @keyframes pulse-dot {
        0% { transform: scale(1); opacity: 1; }
        50% { transform: scale(1.35); opacity: 0.35; }
        100% { transform: scale(1); opacity: 1; }
      }
    </style>
    """,
    unsafe_allow_html=True,
)


def get_connection() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        dbname=os.getenv("POSTGRES_DB", "ipl_db"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )


def _safe_team_name(team_obj: Dict[str, Any]) -> str:
    return str(
        team_obj.get("teamSName")
        or team_obj.get("teamName")
        or team_obj.get("name")
        or "Unknown Team"
    ).strip()


def _parse_epoch_to_datetime(value: Any) -> Optional[datetime]:
    try:
        if value is None:
            return None
        raw = int(value)
        if raw > 10_000_000_000:
            raw //= 1000
        return datetime.fromtimestamp(raw, tz=timezone.utc)
    except (TypeError, ValueError, OSError):
        return None


def _to_sri_lanka_str(value: Optional[datetime], with_seconds: bool = False) -> str:
    if value is None:
        return "N/A"

    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)

    local_dt = value.astimezone(SRI_LANKA_TZ)
    if with_seconds:
        return local_dt.strftime("%Y-%m-%d %H:%M:%S")
    return local_dt.strftime("%Y-%m-%d %H:%M")


def _is_truthy(value: str, default: bool = False) -> bool:
    if value is None:
        return default
    return str(value).strip().lower() in {"1", "true", "yes", "y", "on"}


def _parse_csv_keywords(value: str) -> List[str]:
    items: List[str] = []
    for token in str(value or "").split(","):
        cleaned = token.strip()
        if cleaned:
            items.append(cleaned)
    return items


def _parse_hhmm(value: str, default_hour: int = 19, default_minute: int = 0) -> Tuple[int, int]:
    try:
        parts = str(value or "").strip().split(":")
        if len(parts) != 2:
            return default_hour, default_minute
        hour = max(0, min(23, int(parts[0])))
        minute = max(0, min(59, int(parts[1])))
        return hour, minute
    except (TypeError, ValueError):
        return default_hour, default_minute


def _utc_iso_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def default_poller_control_state() -> Dict[str, Any]:
    start_hour, start_minute = _parse_hhmm(os.getenv("LIVE_POLL_START_TIME_LK", "19:00"))
    return {
        "api_polling_enabled": _is_truthy(os.getenv("LIVE_POLL_DEFAULT_ENABLED", "false"), default=False),
        "use_schedule": _is_truthy(os.getenv("LIVE_POLL_REQUIRE_START_TIME", "true"), default=True),
        "start_hour_lk": start_hour,
        "start_minute_lk": start_minute,
        "last_updated": _utc_iso_now(),
    }


def load_poller_control_state() -> Dict[str, Any]:
    defaults = default_poller_control_state()
    if not CONTROL_FILE.exists():
        save_poller_control_state(defaults)
        return defaults

    try:
        payload = json.loads(CONTROL_FILE.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            return defaults
    except (OSError, json.JSONDecodeError):
        return defaults

    state = {
        "api_polling_enabled": bool(payload.get("api_polling_enabled", defaults["api_polling_enabled"])),
        "use_schedule": bool(payload.get("use_schedule", defaults["use_schedule"])),
        "start_hour_lk": int(payload.get("start_hour_lk", defaults["start_hour_lk"])),
        "start_minute_lk": int(payload.get("start_minute_lk", defaults["start_minute_lk"])),
        "last_updated": str(payload.get("last_updated") or defaults["last_updated"]),
    }
    state["start_hour_lk"] = max(0, min(23, state["start_hour_lk"]))
    state["start_minute_lk"] = max(0, min(59, state["start_minute_lk"]))
    return state


def save_poller_control_state(state: Dict[str, Any]) -> None:
    CONTROL_FILE.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "api_polling_enabled": bool(state.get("api_polling_enabled", False)),
        "use_schedule": bool(state.get("use_schedule", True)),
        "start_hour_lk": int(state.get("start_hour_lk", 19)),
        "start_minute_lk": int(state.get("start_minute_lk", 0)),
        "last_updated": str(state.get("last_updated") or _utc_iso_now()),
    }
    payload["start_hour_lk"] = max(0, min(23, payload["start_hour_lk"]))
    payload["start_minute_lk"] = max(0, min(59, payload["start_minute_lk"]))
    CONTROL_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def is_schedule_window_open(control_state: Dict[str, Any], now_lk: Optional[datetime] = None) -> bool:
    if now_lk is None:
        now_lk = datetime.now(timezone.utc).astimezone(SRI_LANKA_TZ)

    if not bool(control_state.get("use_schedule", True)):
        return True

    start_at = dt_time(
        hour=int(control_state.get("start_hour_lk", 19)),
        minute=int(control_state.get("start_minute_lk", 0)),
    )
    return now_lk.time() >= start_at


def get_next_schedule_start_lk(control_state: Dict[str, Any], now_lk: Optional[datetime] = None) -> datetime:
    if now_lk is None:
        now_lk = datetime.now(timezone.utc).astimezone(SRI_LANKA_TZ)

    scheduled_today = now_lk.replace(
        hour=int(control_state.get("start_hour_lk", 19)),
        minute=int(control_state.get("start_minute_lk", 0)),
        second=0,
        microsecond=0,
    )

    if now_lk <= scheduled_today:
        return scheduled_today
    return scheduled_today + pd.Timedelta(days=1)


def filter_live_matches_by_series(snapshot_df: pd.DataFrame, keywords: List[str]) -> pd.DataFrame:
    if snapshot_df.empty or not keywords:
        return snapshot_df

    lowered_keywords = [keyword.lower() for keyword in keywords]
    mask = snapshot_df["series"].fillna("").str.lower().apply(
        lambda series_name: any(keyword in series_name for keyword in lowered_keywords)
    )
    return snapshot_df[mask].copy()


def fetch_live_matches_snapshot() -> pd.DataFrame:
    rapidapi_key = os.getenv("RAPIDAPI_KEY", "").strip()
    rapidapi_host = os.getenv("RAPIDAPI_HOST", "cricbuzz-cricket.p.rapidapi.com").strip()
    if not rapidapi_key:
        return pd.DataFrame()

    cache_key = "live_matches_snapshot_cache"
    cache_ts_key = "live_matches_snapshot_cache_ts"
    now = time.time()

    cached_df = st.session_state.get(cache_key)
    cached_ts = st.session_state.get(cache_ts_key, 0.0)
    if isinstance(cached_df, pd.DataFrame) and (now - cached_ts) < SNAPSHOT_CACHE_SECONDS:
        return cached_df

    headers = {
        "x-rapidapi-key": rapidapi_key,
        "x-rapidapi-host": rapidapi_host,
    }

    rows: List[Dict[str, Any]] = []

    try:
        response = requests.get(LIVE_MATCHES_URL, headers=headers, timeout=25)
        response.raise_for_status()
        payload = response.json()

        for type_bucket in payload.get("typeMatches", []):
            for series_entry in type_bucket.get("seriesMatches", []):
                wrapper = series_entry.get("seriesAdWrapper")
                if not isinstance(wrapper, dict):
                    continue

                series_name = str(wrapper.get("seriesName") or "Unknown Series")
                for match_blob in wrapper.get("matches", []):
                    info = match_blob.get("matchInfo") or {}
                    match_id = str(info.get("matchId") or "").strip()
                    if not match_id:
                        continue

                    team1 = _safe_team_name(info.get("team1") or {})
                    team2 = _safe_team_name(info.get("team2") or {})
                    venue_info = info.get("venueInfo") or {}
                    venue = str(
                        venue_info.get("ground")
                        or venue_info.get("name")
                        or venue_info.get("city")
                        or "Unknown Venue"
                    ).strip()

                    status = str(
                        info.get("stateTitle")
                        or info.get("status")
                        or info.get("state")
                        or "Unknown"
                    ).strip()

                    start_dt_utc = _parse_epoch_to_datetime(
                        info.get("matchStartTimestamp") or info.get("startDate")
                    )

                    rows.append(
                        {
                            "match_id": match_id,
                            "team1": team1,
                            "team2": team2,
                            "teams": f"{team1} vs {team2}",
                            "venue": venue,
                            "status": status,
                            "series": series_name,
                            "start_dt_utc": start_dt_utc,
                            "start_time_lk": _to_sri_lanka_str(start_dt_utc),
                        }
                    )
    except Exception:
        return pd.DataFrame()

    snapshot_df = pd.DataFrame(rows)
    st.session_state[cache_key] = snapshot_df
    st.session_state[cache_ts_key] = now
    return snapshot_df


def get_db_match_catalog(conn: psycopg2.extensions.connection) -> pd.DataFrame:
    query = """
        WITH ids AS (
            SELECT match_id FROM balls.matches
            UNION
            SELECT match_id FROM balls.deliveries
        ), delivery_stats AS (
            SELECT
                match_id,
                COUNT(*) AS deliveries,
                MAX(processed_at) AS last_processed_at
            FROM balls.deliveries
            GROUP BY match_id
        )
        SELECT
            ids.match_id,
            m.team1,
            m.team2,
            m.venue,
            m.status,
            m.match_date,
            COALESCE(ds.deliveries, 0) AS deliveries,
            ds.last_processed_at
        FROM ids
        LEFT JOIN balls.matches m ON m.match_id = ids.match_id
        LEFT JOIN delivery_stats ds ON ds.match_id = ids.match_id
    """
    return pd.read_sql_query(query, conn)


def merge_match_catalog(db_df: pd.DataFrame, live_df: pd.DataFrame) -> pd.DataFrame:
    live_by_id: Dict[str, Dict[str, Any]] = {}
    if not live_df.empty:
        for _, row in live_df.iterrows():
            live_by_id[str(row["match_id"])] = row.to_dict()

    db_by_id: Dict[str, Dict[str, Any]] = {}
    if not db_df.empty:
        for _, row in db_df.iterrows():
            db_by_id[str(row["match_id"])] = row.to_dict()

    all_ids = sorted(set(db_by_id.keys()) | set(live_by_id.keys()))
    merged: List[Dict[str, Any]] = []

    for match_id in all_ids:
        db_row = db_by_id.get(match_id, {})
        live_row = live_by_id.get(match_id, {})

        db_team1 = str(db_row.get("team1") or "").strip()
        db_team2 = str(db_row.get("team2") or "").strip()

        team1 = db_team1
        team2 = db_team2

        if not team1 or team1 in GENERIC_TEAMS:
            team1 = str(live_row.get("team1") or "").strip()
        if not team2 or team2 in GENERIC_TEAMS:
            team2 = str(live_row.get("team2") or "").strip()

        team1 = team1 or "Unknown Team"
        team2 = team2 or "Unknown Team"

        venue = str(db_row.get("venue") or "").strip() or str(live_row.get("venue") or "Unknown Venue")
        status = str(live_row.get("status") or db_row.get("status") or "Unknown").strip()
        series = str(live_row.get("series") or "-")

        start_dt_utc: Optional[datetime] = live_row.get("start_dt_utc")
        if start_dt_utc is None and db_row.get("match_date") is not None:
            try:
                match_date = pd.to_datetime(db_row.get("match_date"), errors="coerce")
                if pd.notna(match_date):
                    start_dt_utc = datetime(
                        match_date.year,
                        match_date.month,
                        match_date.day,
                        tzinfo=timezone.utc,
                    )
            except Exception:
                start_dt_utc = None

        deliveries = int(db_row.get("deliveries") or 0)
        last_processed_at = db_row.get("last_processed_at")
        if pd.notna(last_processed_at):
            last_processed_at = pd.to_datetime(last_processed_at, utc=True, errors="coerce")
        else:
            last_processed_at = None

        merged.append(
            {
                "match_id": match_id,
                "team1": team1,
                "team2": team2,
                "teams": f"{team1} vs {team2}",
                "status": status,
                "venue": venue,
                "series": series,
                "start_dt_utc": start_dt_utc,
                "start_time_lk": _to_sri_lanka_str(start_dt_utc),
                "deliveries": deliveries,
                "last_processed_at": last_processed_at,
            }
        )

    merged_df = pd.DataFrame(merged)
    if merged_df.empty:
        return merged_df

    merged_df = merged_df.sort_values(
        by=["deliveries", "status", "match_id"],
        ascending=[False, True, True],
    )
    return merged_df.reset_index(drop=True)


def get_current_innings(conn: psycopg2.extensions.connection, match_id: str) -> int:
    query = """
        SELECT COALESCE(MAX(inning), 1) AS inning
        FROM balls.deliveries
        WHERE match_id = %s
    """
    df = pd.read_sql_query(query, conn, params=[match_id])
    return int(df.iloc[0]["inning"]) if not df.empty else 1


def get_score_summary(conn: psycopg2.extensions.connection, match_id: str, inning: int) -> Tuple[int, int, int]:
    query = """
        SELECT
            COALESCE(SUM(runs_scored), 0) AS runs,
            COALESCE(SUM(CASE WHEN is_wicket THEN 1 ELSE 0 END), 0) AS wickets,
            COALESCE(SUM(CASE WHEN NOT is_wide AND NOT is_no_ball THEN 1 ELSE 0 END), 0) AS legal_balls
        FROM balls.deliveries
        WHERE match_id = %s AND inning = %s
    """
    df = pd.read_sql_query(query, conn, params=[match_id, inning])
    if df.empty:
        return 0, 0, 0

    row = df.iloc[0]
    return int(row["runs"]), int(row["wickets"]), int(row["legal_balls"])


def get_innings_scoreboard(conn: psycopg2.extensions.connection, match_id: str) -> pd.DataFrame:
    query = """
        SELECT
            inning,
            COALESCE(SUM(runs_scored), 0) AS runs,
            COALESCE(SUM(CASE WHEN is_wicket THEN 1 ELSE 0 END), 0) AS wickets,
            COALESCE(SUM(CASE WHEN NOT is_wide AND NOT is_no_ball THEN 1 ELSE 0 END), 0) AS legal_balls
        FROM balls.deliveries
        WHERE match_id = %s
        GROUP BY inning
        ORDER BY inning
    """
    df = pd.read_sql_query(query, conn, params=[match_id])
    if df.empty:
        return df

    df["overs"] = df["legal_balls"].apply(lambda balls: f"{int(balls) // 6}.{int(balls) % 6}")
    df["run_rate"] = df.apply(
        lambda row: round((row["runs"] * 6.0 / row["legal_balls"]) if row["legal_balls"] else 0.0, 2),
        axis=1,
    )
    df["score"] = df.apply(lambda row: f"{int(row['runs'])}/{int(row['wickets'])}", axis=1)
    return df


def estimate_projected_total(current_runs: int, legal_balls: int) -> int:
    if legal_balls <= 0:
        return 0
    if legal_balls >= 120:
        return current_runs

    current_run_rate = current_runs * 6.0 / legal_balls
    remaining_overs = (120 - legal_balls) / 6.0
    projection = current_runs + (current_run_rate * remaining_overs)
    return int(round(projection))


def get_total_rows(conn: psycopg2.extensions.connection, match_id: str) -> Tuple[int, int]:
    deliveries_q = "SELECT COUNT(*) AS cnt FROM balls.deliveries WHERE match_id = %s"
    failed_q = "SELECT COUNT(*) AS cnt FROM balls.failed_log"

    deliveries = pd.read_sql_query(deliveries_q, conn, params=[match_id])
    failed = pd.read_sql_query(failed_q, conn)

    return int(deliveries.iloc[0]["cnt"]), int(failed.iloc[0]["cnt"])


def get_worm_chart_data(conn: psycopg2.extensions.connection, match_id: str, inning: int) -> pd.DataFrame:
    query = """
        SELECT over_number, SUM(runs_scored) AS runs_in_over
        FROM balls.deliveries
        WHERE match_id = %s AND inning = %s
        GROUP BY over_number
        ORDER BY over_number
    """
    df = pd.read_sql_query(query, conn, params=[match_id, inning])
    if df.empty:
        return df

    df["cumulative_runs"] = df["runs_in_over"].cumsum()
    return df


def get_recent_deliveries(conn: psycopg2.extensions.connection, match_id: str) -> pd.DataFrame:
    query = """
        SELECT
            over_number,
            ball_number,
            batsman,
            bowler,
            runs_scored,
            is_wicket,
            commentary,
            is_wide,
            is_no_ball,
            processed_at
        FROM balls.deliveries
        WHERE match_id = %s
        ORDER BY processed_at DESC
        LIMIT 15
    """
    df = pd.read_sql_query(query, conn, params=[match_id])
    if not df.empty:
        df["processed_at"] = pd.to_datetime(df["processed_at"], utc=True, errors="coerce")
    return df


def get_batsmen_card(conn: psycopg2.extensions.connection, match_id: str, inning: int) -> pd.DataFrame:
    query = """
        SELECT
            batsman,
            SUM(runs_scored) AS runs,
            SUM(CASE WHEN NOT is_wide AND NOT is_no_ball THEN 1 ELSE 0 END) AS balls,
            SUM(CASE WHEN runs_scored = 4 THEN 1 ELSE 0 END) AS fours,
            SUM(CASE WHEN runs_scored = 6 THEN 1 ELSE 0 END) AS sixes
        FROM balls.deliveries
        WHERE match_id = %s AND inning = %s
        GROUP BY batsman
        ORDER BY runs DESC, balls ASC
    """
    df = pd.read_sql_query(query, conn, params=[match_id, inning])
    if df.empty:
        return df

    df["strike_rate"] = df.apply(
        lambda row: round((row["runs"] * 100.0 / row["balls"]) if row["balls"] else 0.0, 1),
        axis=1,
    )
    return df


def get_bowler_card(conn: psycopg2.extensions.connection, match_id: str, inning: int) -> pd.DataFrame:
    query = """
        SELECT
            bowler,
            SUM(runs_scored) AS runs_conceded,
            SUM(CASE WHEN is_wicket THEN 1 ELSE 0 END) AS wickets,
            SUM(CASE WHEN NOT is_wide AND NOT is_no_ball THEN 1 ELSE 0 END) AS legal_balls
        FROM balls.deliveries
        WHERE match_id = %s AND inning = %s
        GROUP BY bowler
        ORDER BY wickets DESC, runs_conceded ASC
    """
    df = pd.read_sql_query(query, conn, params=[match_id, inning])
    if df.empty:
        return df

    df["overs"] = df["legal_balls"].apply(lambda balls: f"{balls // 6}.{balls % 6}")
    df["economy"] = df.apply(
        lambda row: round((row["runs_conceded"] * 6.0 / row["legal_balls"]) if row["legal_balls"] else 0.0, 2),
        axis=1,
    )
    return df[["bowler", "overs", "runs_conceded", "wickets", "economy"]]


def get_pipeline_health(
    conn: psycopg2.extensions.connection,
    match_id: str,
    parquet_output_dir: Path,
) -> pd.DataFrame:
    kafka_q = """
        SELECT MAX(polled_at) AS last_event_time
        FROM balls.deliveries
        WHERE match_id = %s
    """
    consumer_q = """
        SELECT COUNT(*) AS events_last_min
        FROM balls.deliveries
        WHERE match_id = %s AND processed_at >= NOW() - INTERVAL '1 minute'
    """
    pg_q = "SELECT COUNT(*) AS rows_count FROM balls.deliveries WHERE match_id = %s"
    failed_q = "SELECT COUNT(*) AS failed_count FROM balls.failed_log"

    kafka_df = pd.read_sql_query(kafka_q, conn, params=[match_id])
    consumer_df = pd.read_sql_query(consumer_q, conn, params=[match_id])
    pg_df = pd.read_sql_query(pg_q, conn, params=[match_id])
    failed_df = pd.read_sql_query(failed_q, conn)

    match_partition = parquet_output_dir / f"match_id={match_id}"
    parquet_files: List[Path] = list(match_partition.rglob("*.parquet")) if match_partition.exists() else []
    parquet_size_kb = round(sum(file.stat().st_size for file in parquet_files) / 1024, 2)

    last_event = kafka_df.iloc[0]["last_event_time"] if not kafka_df.empty else None
    if pd.notna(last_event):
        last_event = pd.to_datetime(last_event, utc=True, errors="coerce")
        last_event_text = _to_sri_lanka_str(last_event.to_pydatetime(), with_seconds=True)
    else:
        last_event_text = "No events yet"

    rows = [
        {"Component": "Kafka", "Status": "OK", "Detail": f"Last event (LK): {last_event_text}"},
        {
            "Component": "Consumer",
            "Status": "OK",
            "Detail": f"Events/min: {int(consumer_df.iloc[0]['events_last_min'])}",
        },
        {
            "Component": "PostgreSQL",
            "Status": "OK",
            "Detail": f"Row count: {int(pg_df.iloc[0]['rows_count'])}",
        },
        {
            "Component": "RabbitMQ",
            "Status": "OK",
            "Detail": f"Failed count: {int(failed_df.iloc[0]['failed_count'])}",
        },
        {
            "Component": "Parquet",
            "Status": "OK",
            "Detail": f"Files: {len(parquet_files)} | Size: {parquet_size_kb} KB",
        },
    ]

    return pd.DataFrame(rows)


def get_data_engineering_metrics(conn: psycopg2.extensions.connection, match_id: str) -> Dict[str, float]:
    freshness_q = """
        SELECT COUNT(*) AS total_rows, MAX(processed_at) AS last_processed
        FROM balls.deliveries
        WHERE match_id = %s
    """
    throughput_q = """
        SELECT COUNT(*) AS events_5m
        FROM balls.deliveries
        WHERE match_id = %s AND processed_at >= NOW() - INTERVAL '5 minute'
    """
    failed_q = "SELECT COUNT(*) AS failed_total FROM balls.failed_log"

    freshness_df = pd.read_sql_query(freshness_q, conn, params=[match_id])
    throughput_df = pd.read_sql_query(throughput_q, conn, params=[match_id])
    failed_df = pd.read_sql_query(failed_q, conn)

    total_rows = int(freshness_df.iloc[0]["total_rows"])
    events_5m = int(throughput_df.iloc[0]["events_5m"])
    failed_total = int(failed_df.iloc[0]["failed_total"])

    last_processed = freshness_df.iloc[0]["last_processed"]
    freshness_seconds = 0.0
    if pd.notna(last_processed):
        last_processed_dt = pd.to_datetime(last_processed, utc=True, errors="coerce")
        if pd.notna(last_processed_dt):
            freshness_seconds = (
                datetime.now(timezone.utc) - last_processed_dt.to_pydatetime()
            ).total_seconds()

    total_processed = total_rows + failed_total
    failure_ratio = (failed_total * 100.0 / total_processed) if total_processed else 0.0
    throughput_per_min = events_5m / 5.0

    return {
        "freshness_seconds": round(freshness_seconds, 1),
        "events_5m": events_5m,
        "throughput_per_min": round(throughput_per_min, 2),
        "failure_ratio_pct": round(failure_ratio, 2),
    }


def get_failed_reason_breakdown(conn: psycopg2.extensions.connection) -> pd.DataFrame:
    query = """
        SELECT error_reason, COUNT(*) AS failure_count
        FROM balls.failed_log
        GROUP BY error_reason
        ORDER BY failure_count DESC
        LIMIT 10
    """
    return pd.read_sql_query(query, conn)


def style_feed_rows(row: pd.Series) -> List[str]:
    if row.get("wicket") == "W":
        return ["background-color: #ffe7e7"] * len(row)
    runs = row.get("runs")
    commentary = str(row.get("commentary") or "").lower()
    if "wide" in commentary or "no-ball" in commentary or "no ball" in commentary:
        return ["background-color: #fff6db"] * len(row)
    if runs == 4:
        return ["background-color: #e8f8ff"] * len(row)
    if runs == 6:
        return ["background-color: #e8ffe8"] * len(row)
    return [""] * len(row)


def render_dashboard() -> None:
    refresh_seconds = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))
    parquet_output_dir = Path(os.getenv("PARQUET_OUTPUT_DIR", "data/parquet/ipl"))
    default_ipl_only = _is_truthy(os.getenv("DASHBOARD_IPL_ONLY", "true"), default=True)
    series_keywords = _parse_csv_keywords(DEFAULT_SERIES_FILTER_KEYWORDS)

    now_epoch = time.time()
    previous_epoch = st.session_state.get("last_refresh_epoch", now_epoch)
    elapsed_seconds = int(now_epoch - previous_epoch)
    st.session_state["last_refresh_epoch"] = now_epoch

    try:
        conn = get_connection()
    except Exception as exc:
        st.error(f"PostgreSQL connection failed: {exc}")
        st.info("No data yet. Start Docker services and pipeline workers, then refresh.")
        time.sleep(refresh_seconds)
        st.rerun()
        return

    try:
        db_catalog = get_db_match_catalog(conn)
        control_state = load_poller_control_state()
        now_lk = datetime.now(timezone.utc).astimezone(SRI_LANKA_TZ)
        schedule_open = is_schedule_window_open(control_state, now_lk)
        api_polling_enabled = bool(control_state.get("api_polling_enabled", False))
        api_snapshot_allowed = api_polling_enabled and schedule_open

        live_snapshot = fetch_live_matches_snapshot() if api_snapshot_allowed else pd.DataFrame()
        ipl_only_mode = st.toggle(
            "IPL-only mode",
            value=default_ipl_only,
            help="When enabled, live match list and selector prefer only IPL series matches.",
        )

        filtered_live_snapshot = live_snapshot
        if ipl_only_mode:
            filtered_live_snapshot = filter_live_matches_by_series(live_snapshot, series_keywords)

        match_catalog = merge_match_catalog(db_catalog, live_snapshot)

        st.title("Cricket Real-Time Dashboard")
        st.caption("All times are shown in Sri Lanka time (Asia/Colombo)")

        with st.expander("API Polling Control (Quota Safe)", expanded=True):
            start_time_label = (
                f"{int(control_state.get('start_hour_lk', 19)):02d}:"
                f"{int(control_state.get('start_minute_lk', 0)):02d}"
            )

            status_cols = st.columns(3)
            status_cols[0].metric("API Polling", "Enabled" if api_polling_enabled else "Stopped")
            if bool(control_state.get("use_schedule", True)):
                status_cols[1].metric("Schedule Gate", "Open" if schedule_open else "Waiting")
            else:
                status_cols[1].metric("Schedule Gate", "Off")
            status_cols[2].metric("Daily Start (LK)", start_time_label)

            if api_snapshot_allowed:
                st.success("Live API requests are currently enabled.")
            elif not api_polling_enabled:
                st.warning("Live API polling is stopped. Click Start when you want to spend API requests.")
            else:
                next_start = get_next_schedule_start_lk(control_state, now_lk)
                st.warning(
                    "Polling is enabled but waiting for schedule window. "
                    f"Next start (LK): {next_start.strftime('%Y-%m-%d %H:%M')}"
                )

            start_col, stop_col = st.columns(2)
            if start_col.button("Start API Polling", use_container_width=True, key="poll_control_start"):
                control_state["api_polling_enabled"] = True
                control_state["last_updated"] = _utc_iso_now()
                save_poller_control_state(control_state)
                st.success("API polling enabled.")
                st.rerun()

            if stop_col.button("Stop API Polling", use_container_width=True, key="poll_control_stop"):
                control_state["api_polling_enabled"] = False
                control_state["last_updated"] = _utc_iso_now()
                save_poller_control_state(control_state)
                st.success("API polling stopped. No live requests will be made.")
                st.rerun()

            schedule_enabled = st.checkbox(
                "Only poll after start time (LK)",
                value=bool(control_state.get("use_schedule", True)),
                key="poll_control_schedule_enabled",
            )
            schedule_time = st.time_input(
                "Daily start time (Sri Lanka)",
                value=dt_time(
                    hour=int(control_state.get("start_hour_lk", 19)),
                    minute=int(control_state.get("start_minute_lk", 0)),
                ),
                step=60,
                key="poll_control_schedule_time",
            )

            if st.button("Save schedule settings", use_container_width=True, key="poll_control_save_schedule"):
                control_state["use_schedule"] = bool(schedule_enabled)
                control_state["start_hour_lk"] = int(schedule_time.hour)
                control_state["start_minute_lk"] = int(schedule_time.minute)
                control_state["last_updated"] = _utc_iso_now()
                save_poller_control_state(control_state)
                st.success("Schedule settings saved.")
                st.rerun()

            st.caption(f"Last updated (UTC): {control_state.get('last_updated', 'N/A')}")

        if not api_snapshot_allowed:
            st.info(
                "Live API snapshot is paused by control settings. "
                "Dashboard still shows matches that are already ingested into PostgreSQL."
            )
        elif live_snapshot.empty:
            st.info("No live match list available right now (or API quota reached). You can still inspect ingested match data below.")
        elif ipl_only_mode and filtered_live_snapshot.empty:
            st.info("No IPL matches are live right now. Showing tracked matches from your pipeline data.")
        else:
            st.subheader("Live Match List")
            st.dataframe(
                filtered_live_snapshot[["match_id", "teams", "status", "start_time_lk", "venue", "series"]],
                use_container_width=True,
                hide_index=True,
            )

        if ipl_only_mode and not filtered_live_snapshot.empty:
            allowed_ids = set(filtered_live_snapshot["match_id"].astype(str).tolist())
            scoped_catalog = match_catalog[match_catalog["match_id"].astype(str).isin(allowed_ids)]
            if not scoped_catalog.empty:
                match_catalog = scoped_catalog.reset_index(drop=True)

        if match_catalog.empty:
            st.info("No tracked matches yet. Start poller or mock mode to begin ingestion.")
            time.sleep(refresh_seconds)
            st.rerun()
            return

        st.subheader("Tracked Matches")
        st.dataframe(
            match_catalog[["match_id", "teams", "status", "start_time_lk", "venue", "series", "deliveries"]],
            use_container_width=True,
            hide_index=True,
        )

        match_options = match_catalog["match_id"].astype(str).tolist()
        label_map: Dict[str, str] = {}
        for _, row in match_catalog.iterrows():
            label_map[str(row["match_id"])] = (
                f"{row['match_id']} | {row['teams']} | {row['status']} | "
                f"Series: {row['series']} | Start (LK): {row['start_time_lk']} | Events: {int(row['deliveries'])}"
            )

        preferred_match = os.getenv("ACTIVE_MATCH_ID", "").strip()
        default_index = 0
        if preferred_match in match_options:
            default_index = match_options.index(preferred_match)

        selected_match_id = st.selectbox(
            "Select Match",
            options=match_options,
            index=default_index,
            format_func=lambda match_id: label_map.get(match_id, match_id),
        )

        selected_meta = match_catalog[match_catalog["match_id"].astype(str) == selected_match_id].iloc[0]
        inning = get_current_innings(conn, selected_match_id)

        team1_name = str(selected_meta.get("team1") or "Team 1")
        team2_name = str(selected_meta.get("team2") or "Team 2")
        batting_team = team1_name if (inning % 2) == 1 else team2_name

        title_col, status_col, refresh_col = st.columns([5, 2, 2])
        with title_col:
            st.subheader(str(selected_meta["teams"]))
            st.caption(
                f"Match ID: {selected_match_id} | Start (LK): {selected_meta['start_time_lk']} | "
                f"Venue: {selected_meta['venue']} | Series: {selected_meta['series']}"
            )

        status_text = str(selected_meta["status"]).lower()
        with status_col:
            if "progress" in status_text or "live" in status_text:
                st.markdown('<div class="live-pill"><span class="live-dot"></span>LIVE</div>', unsafe_allow_html=True)
            else:
                st.markdown(f'<div class="status-pill">{selected_meta["status"]}</div>', unsafe_allow_html=True)
            st.caption(f"Current innings: {inning}")

        with refresh_col:
            now_lk = datetime.now(timezone.utc).astimezone(SRI_LANKA_TZ)
            st.metric("Last refreshed", f"{elapsed_seconds} sec ago")
            st.caption(now_lk.strftime("LK %Y-%m-%d %H:%M:%S"))

        runs, wickets, legal_balls = get_score_summary(conn, selected_match_id, inning)
        innings_board_df = get_innings_scoreboard(conn, selected_match_id)
        deliveries_count, failed_count = get_total_rows(conn, selected_match_id)

        overs_bowled = legal_balls / 6 if legal_balls else 0
        run_rate = round((runs / overs_bowled) if overs_bowled else 0.0, 2)
        overs_text = f"{legal_balls // 6}.{legal_balls % 6}"
        projected_total = estimate_projected_total(runs, legal_balls)

        metric_cols = st.columns(5)
        metric_cols[0].metric(f"{batting_team} Score", f"{runs}/{wickets}")
        metric_cols[1].metric("Overs", overs_text)
        metric_cols[2].metric("Run Rate", f"{run_rate}")
        metric_cols[3].metric("Projected Total (20 Ov)", f"{projected_total}")
        metric_cols[4].metric("Events Processed", f"{deliveries_count}")

        st.subheader("Team-wise Scoreboard")
        if innings_board_df.empty:
            st.info("No innings score data yet for this match.")
        else:
            innings_board_df = innings_board_df.copy()
            innings_board_df["batting_team"] = innings_board_df["inning"].apply(
                lambda inning_no: team1_name if (int(inning_no) % 2) == 1 else team2_name
            )
            innings_board_df["inning_label"] = innings_board_df["inning"].apply(lambda value: f"Innings {int(value)}")
            st.dataframe(
                innings_board_df[["inning_label", "batting_team", "score", "overs", "run_rate"]].rename(
                    columns={
                        "inning_label": "Innings",
                        "batting_team": "Batting Team",
                        "score": "Score",
                        "overs": "Overs",
                        "run_rate": "Run Rate",
                    }
                ),
                use_container_width=True,
                hide_index=True,
            )

        st.subheader("Data Engineering Metrics")
        de_metrics = get_data_engineering_metrics(conn, selected_match_id)
        de_cols = st.columns(4)
        de_cols[0].metric("Freshness Lag", f"{de_metrics['freshness_seconds']} sec")
        de_cols[1].metric("Events (Last 5 Min)", f"{de_metrics['events_5m']}")
        de_cols[2].metric("Throughput", f"{de_metrics['throughput_per_min']} evt/min")
        de_cols[3].metric("DLQ Failure Ratio", f"{de_metrics['failure_ratio_pct']}%")
        st.caption(f"Total DLQ records: {failed_count}")

        with st.expander("Why this project is valuable for data engineering", expanded=False):
            st.markdown(
                "- Demonstrates end-to-end streaming ingestion from external API to Kafka.\n"
                "- Shows resilience design using DLQ and retry worker for bad events.\n"
                "- Tracks freshness, throughput, and failure ratio to monitor pipeline SLOs.\n"
                "- Stores operational data in PostgreSQL and analytics snapshots in Parquet.\n"
                "- Supports quota-aware controls and scheduling, which mirrors production cost governance."
            )

        failed_reason_df = get_failed_reason_breakdown(conn)
        if not failed_reason_df.empty:
            st.caption("Top failed-event reasons")
            st.dataframe(failed_reason_df, use_container_width=True, hide_index=True)

        st.subheader("Run Worm Chart")
        worm_df = get_worm_chart_data(conn, selected_match_id, inning)
        if worm_df.empty:
            st.info("No run worm data yet for this match.")
        else:
            worm_chart = (
                alt.Chart(worm_df)
                .mark_line(point=True)
                .encode(
                    x=alt.X("over_number:Q", title="Over Number"),
                    y=alt.Y("cumulative_runs:Q", title="Cumulative Runs"),
                    tooltip=["over_number", "runs_in_over", "cumulative_runs"],
                )
                .properties(height=320)
            )
            st.altair_chart(worm_chart, use_container_width=True)

        st.subheader("Ball-by-Ball Feed")
        feed_df = get_recent_deliveries(conn, selected_match_id)
        if feed_df.empty:
            st.info("No deliveries yet for this match.")
        else:
            feed_df["time_lk"] = feed_df["processed_at"].apply(
                lambda value: _to_sri_lanka_str(value.to_pydatetime(), with_seconds=True)
                if pd.notna(value)
                else "N/A"
            )

            display_df = pd.DataFrame(
                {
                    "time_lk": feed_df["time_lk"],
                    "over.ball": feed_df.apply(lambda row: f"{row['over_number']}.{row['ball_number']}", axis=1),
                    "batsman": feed_df["batsman"],
                    "bowler": feed_df["bowler"],
                    "runs": feed_df["runs_scored"],
                    "wicket": feed_df["is_wicket"].apply(lambda value: "W" if value else ""),
                    "commentary": feed_df["commentary"],
                }
            )

            st.dataframe(
                display_df.style.apply(style_feed_rows, axis=1),
                use_container_width=True,
                hide_index=True,
            )

        batsman_col, bowler_col = st.columns(2)
        with batsman_col:
            st.subheader("Batsmen")
            batsmen_df = get_batsmen_card(conn, selected_match_id, inning)
            if batsmen_df.empty:
                st.info("No batsmen stats yet.")
            else:
                st.dataframe(
                    batsmen_df.rename(
                        columns={
                            "batsman": "Batsman",
                            "runs": "Runs",
                            "balls": "Balls",
                            "fours": "4s",
                            "sixes": "6s",
                            "strike_rate": "Strike Rate",
                        }
                    ),
                    use_container_width=True,
                    hide_index=True,
                )

        with bowler_col:
            st.subheader("Bowlers")
            bowler_df = get_bowler_card(conn, selected_match_id, inning)
            if bowler_df.empty:
                st.info("No bowler stats yet.")
            else:
                st.dataframe(
                    bowler_df.rename(
                        columns={
                            "bowler": "Bowler",
                            "overs": "Overs",
                            "runs_conceded": "Runs",
                            "wickets": "Wkts",
                            "economy": "Economy",
                        }
                    ),
                    use_container_width=True,
                    hide_index=True,
                )

        st.subheader("Pipeline Health")
        health_df = get_pipeline_health(conn, selected_match_id, parquet_output_dir)
        st.table(health_df)

        st.caption(f"Auto-refreshing every {refresh_seconds} seconds")
        time.sleep(refresh_seconds)
        st.rerun()
    finally:
        conn.close()


render_dashboard()
