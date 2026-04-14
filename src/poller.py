import argparse
import json
import os
import random
import time
from dataclasses import dataclass
from datetime import datetime, time as dt_time, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from zoneinfo import ZoneInfo

import psycopg2
import requests
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv(override=True)

LIVE_MATCHES_URL = "https://cricbuzz-cricket.p.rapidapi.com/matches/v1/live"
COMMENTARY_URL_TEMPLATE = "https://cricbuzz-cricket.p.rapidapi.com/mcenter/v1/{match_id}/comm"
SCORECARD_URL_TEMPLATE = "https://cricbuzz-cricket.p.rapidapi.com/mcenter/v1/{match_id}/hscard"
STATE_DIR = Path("data/state")
CONTROL_FILE = Path("data/control/poller_control.json")
SRI_LANKA_TZ = ZoneInfo("Asia/Colombo")


@dataclass
class MockMatchState:
    match_id: str
    inning: int
    over_number: int
    legal_balls: int
    ball_in_over: int
    wickets: int
    striker_idx: int
    non_striker_idx: int
    next_batter_idx: int
    bowler_idx: int


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _to_int(value: Any, default: Optional[int] = None) -> Optional[int]:
    if value is None:
        return default
    if isinstance(value, bool):
        return int(value)
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _to_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"true", "1", "yes", "y", "wicket", "out"}
    return False


def _extract_name(value: Any) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        return (
            str(
                value.get("name")
                or value.get("batName")
                or value.get("bowlerName")
                or value.get("fullName")
                or value.get("nickName")
                or value.get("teamName")
                or value.get("teamSName")
                or ""
            )
            .strip()
        )
    return ""


def _event_key(event: Dict[str, Any]) -> str:
    return f"{event['inning']}|{event['over_number']}|{event['ball_number']}"


def _state_file_for_match(match_id: str) -> Path:
    safe_match_id = "".join(ch if ch.isalnum() or ch in {"-", "_"} else "_" for ch in str(match_id))
    return STATE_DIR / f"{safe_match_id}.json"


def load_seen_state(match_id: str) -> Set[str]:
    state_file = _state_file_for_match(match_id)
    if not state_file.exists():
        return set()

    try:
        data = json.loads(state_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return set()

    seen_keys = data.get("seen_keys") or []
    return {str(item) for item in seen_keys}


def save_seen_state(match_id: str, seen_keys: Set[str]) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    state_file = _state_file_for_match(match_id)

    # Keep the state bounded for long-running matches.
    ordered = sorted(seen_keys)
    if len(ordered) > 25000:
        ordered = ordered[-25000:]

    payload = {
        "match_id": match_id,
        "seen_keys": ordered,
        "updated_at": utc_now_iso(),
    }
    state_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def create_kafka_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=5,
    )


def fetch_json(url: str, headers: Dict[str, str]) -> Dict[str, Any]:
    response = requests.get(url, headers=headers, timeout=25)
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise ValueError("Expected JSON object response from API")
    return payload


def parse_match_ids(raw_values: List[str]) -> List[str]:
    parsed: List[str] = []
    for raw in raw_values:
        for token in str(raw or "").split(","):
            match_id = token.strip()
            if match_id:
                parsed.append(match_id)

    deduped: List[str] = []
    seen: Set[str] = set()
    for item in parsed:
        if item not in seen:
            deduped.append(item)
            seen.add(item)
    return deduped


def parse_csv_keywords(raw_value: str) -> List[str]:
    items: List[str] = []
    for token in str(raw_value or "").split(","):
        cleaned = token.strip()
        if cleaned:
            items.append(cleaned)
    return items


def parse_hhmm(value: str, default_hour: int = 19, default_minute: int = 0) -> Tuple[int, int]:
    try:
        parts = str(value or "").strip().split(":")
        if len(parts) != 2:
            return default_hour, default_minute
        hour = max(0, min(23, int(parts[0])))
        minute = max(0, min(59, int(parts[1])))
        return hour, minute
    except (TypeError, ValueError):
        return default_hour, default_minute


def default_poller_control_state() -> Dict[str, Any]:
    start_hour, start_minute = parse_hhmm(os.getenv("LIVE_POLL_START_TIME_LK", "19:00"))
    return {
        "api_polling_enabled": _to_bool(os.getenv("LIVE_POLL_DEFAULT_ENABLED", "false")),
        "use_schedule": _to_bool(os.getenv("LIVE_POLL_REQUIRE_START_TIME", "true")),
        "start_hour_lk": start_hour,
        "start_minute_lk": start_minute,
        "last_updated": utc_now_iso(),
    }


def load_poller_control_state() -> Dict[str, Any]:
    defaults = default_poller_control_state()
    if not CONTROL_FILE.exists():
        CONTROL_FILE.parent.mkdir(parents=True, exist_ok=True)
        CONTROL_FILE.write_text(json.dumps(defaults, indent=2), encoding="utf-8")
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


def is_schedule_window_open(control_state: Dict[str, Any], now_utc: Optional[datetime] = None) -> bool:
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)

    if not bool(control_state.get("use_schedule", True)):
        return True

    start_at = dt_time(
        hour=int(control_state.get("start_hour_lk", 19)),
        minute=int(control_state.get("start_minute_lk", 0)),
    )
    now_lk = now_utc.astimezone(SRI_LANKA_TZ)
    return now_lk.time() >= start_at


def get_live_poll_block_reason(control_state: Dict[str, Any], now_utc: Optional[datetime] = None) -> Optional[str]:
    if not bool(control_state.get("api_polling_enabled", False)):
        return "disabled by dashboard control"

    if not is_schedule_window_open(control_state, now_utc):
        start_label = (
            f"{int(control_state.get('start_hour_lk', 19)):02d}:"
            f"{int(control_state.get('start_minute_lk', 0)):02d} LK"
        )
        return f"waiting for schedule start time ({start_label})"

    return None


def filter_catalog_by_series_keywords(
    catalog: Dict[str, Dict[str, Any]],
    keywords: List[str],
) -> Dict[str, Dict[str, Any]]:
    if not keywords:
        return catalog

    lowered_keywords = [keyword.lower() for keyword in keywords]
    filtered: Dict[str, Dict[str, Any]] = {}

    for match_id, metadata in catalog.items():
        series = str(metadata.get("series") or "").lower()
        if any(keyword in series for keyword in lowered_keywords):
            filtered[match_id] = metadata

    return filtered


def fetch_live_match_catalog(headers: Dict[str, str]) -> Dict[str, Dict[str, Any]]:
    payload = fetch_json(LIVE_MATCHES_URL, headers)
    catalog: Dict[str, Dict[str, Any]] = {}

    for type_bucket in payload.get("typeMatches", []):
        for series_entry in type_bucket.get("seriesMatches", []):
            wrapper = series_entry.get("seriesAdWrapper")
            if not isinstance(wrapper, dict):
                continue

            series_name = str(wrapper.get("seriesName") or "")
            for match_blob in wrapper.get("matches", []):
                info = match_blob.get("matchInfo") or {}
                match_id = str(info.get("matchId") or "").strip()
                if not match_id:
                    continue

                team1 = _extract_name(info.get("team1") or {}) or "Team 1"
                team2 = _extract_name(info.get("team2") or {}) or "Team 2"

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

                match_date = None
                timestamp_value = _to_int(info.get("matchStartTimestamp") or info.get("startDate"))
                if timestamp_value:
                    if timestamp_value > 10_000_000_000:
                        timestamp_value //= 1000
                    match_date = datetime.fromtimestamp(timestamp_value, tz=timezone.utc).date().isoformat()

                catalog[match_id] = {
                    "match_id": match_id,
                    "team1": team1,
                    "team2": team2,
                    "venue": venue,
                    "match_date": match_date,
                    "status": status,
                    "series": series_name,
                }

    return catalog


def fetch_live_match_ids(headers: Dict[str, str]) -> List[str]:
    return sorted(fetch_live_match_catalog(headers).keys())


def _build_event_from_node(
    node: Dict[str, Any],
    match_id: str,
    polled_at: str,
    inning_hint: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    over_number = _to_int(
        node.get("overNumber")
        or node.get("over_num")
        or node.get("over")
        or node.get("oNo")
        or node.get("o_num")
    )
    ball_number = _to_int(
        node.get("ballNbr")
        or node.get("ballNumber")
        or node.get("ball")
        or node.get("bNo")
        or node.get("b_num")
    )

    if over_number is None or ball_number is None:
        return None

    inning = _to_int(node.get("inningsId") or node.get("inning") or inning_hint, 1)
    if inning is None or inning <= 0:
        inning = 1

    batsman = (
        _extract_name(node.get("batName"))
        or _extract_name(node.get("batsman"))
        or _extract_name(node.get("batsmanStriker"))
        or _extract_name(node.get("striker"))
        or "Unknown"
    )
    bowler = (
        _extract_name(node.get("bowlerName"))
        or _extract_name(node.get("bowler"))
        or _extract_name(node.get("bowlerStriker"))
        or "Unknown"
    )

    runs_scored = _to_int(node.get("runs") or node.get("runsScored") or node.get("run"), 0)
    if runs_scored is None:
        runs_scored = 0

    commentary = (
        str(node.get("commText") or node.get("commentary") or node.get("text") or "").strip()
    )

    wicket_type = str(node.get("wicketType") or node.get("wktType") or "").strip() or None

    event_marker = str(node.get("event") or "").strip().lower()
    extra_type = str(node.get("extraType") or "").strip().lower()
    commentary_lc = commentary.lower()

    is_wicket = _to_bool(node.get("isWicket")) or event_marker in {"wicket", "out"}
    is_wide = _to_bool(node.get("isWide")) or extra_type == "wide" or " wide" in commentary_lc
    is_no_ball = _to_bool(node.get("isNoBall")) or extra_type in {"noball", "no ball"} or "no ball" in commentary_lc

    event = {
        "match_id": str(match_id),
        "inning": int(inning),
        "over_number": int(over_number),
        "ball_number": int(ball_number),
        "batsman": batsman,
        "bowler": bowler,
        "runs_scored": max(0, min(int(runs_scored), 6)),
        "is_wicket": bool(is_wicket),
        "wicket_type": wicket_type,
        "is_wide": bool(is_wide),
        "is_no_ball": bool(is_no_ball),
        "commentary": commentary,
        "polled_at": polled_at,
    }

    return event


def _traverse_for_events(
    node: Any,
    match_id: str,
    polled_at: str,
    out: List[Dict[str, Any]],
    inning_hint: Optional[int] = None,
) -> None:
    if isinstance(node, dict):
        current_inning = _to_int(node.get("inningsId") or node.get("inning"), inning_hint)
        maybe_event = _build_event_from_node(node, match_id, polled_at, current_inning)
        if maybe_event:
            out.append(maybe_event)

        for value in node.values():
            _traverse_for_events(value, match_id, polled_at, out, current_inning)
    elif isinstance(node, list):
        for item in node:
            _traverse_for_events(item, match_id, polled_at, out, inning_hint)


def extract_events(payload: Dict[str, Any], match_id: str, polled_at: str) -> List[Dict[str, Any]]:
    extracted: List[Dict[str, Any]] = []

    commentary_list = payload.get("commentaryList")
    if isinstance(commentary_list, list):
        for item in commentary_list:
            if not isinstance(item, dict):
                continue
            event = _build_event_from_node(item, match_id, polled_at)
            if event:
                extracted.append(event)

    if not extracted:
        _traverse_for_events(payload, match_id, polled_at, extracted)

    dedup: Dict[Tuple[int, int, int], Dict[str, Any]] = {}
    for event in extracted:
        key = (event["inning"], event["over_number"], event["ball_number"])
        dedup[key] = event

    events = list(dedup.values())
    events.sort(key=lambda event: (event["inning"], event["over_number"], event["ball_number"]))
    return events


def fetch_match_metadata(match_id: str, headers: Dict[str, str]) -> Optional[Dict[str, Any]]:
    try:
        payload = fetch_json(SCORECARD_URL_TEMPLATE.format(match_id=match_id), headers)
    except Exception:
        return None

    header = payload.get("matchHeader") or {}
    team1_obj = header.get("team1") or {}
    team2_obj = header.get("team2") or {}

    team1 = _extract_name(team1_obj) or str(header.get("team1Name") or "Team 1")
    team2 = _extract_name(team2_obj) or str(header.get("team2Name") or "Team 2")

    venue_info = header.get("venueInfo") or {}
    venue = (
        str(venue_info.get("ground") or venue_info.get("name") or venue_info.get("city") or "Unknown Venue")
        .strip()
    )

    status = str(header.get("state") or header.get("status") or "live").strip()

    match_date = None
    timestamp_value = _to_int(header.get("matchStartTimestamp") or header.get("startDate"))
    if timestamp_value:
        if timestamp_value > 10_000_000_000:
            timestamp_value //= 1000
        match_date = datetime.fromtimestamp(timestamp_value, tz=timezone.utc).date().isoformat()

    return {
        "match_id": match_id,
        "team1": team1,
        "team2": team2,
        "venue": venue,
        "match_date": match_date,
        "status": status,
    }


def upsert_match_metadata(metadata: Dict[str, Any]) -> None:
    conn = None
    cursor = None

    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5433")),
            dbname=os.getenv("POSTGRES_DB", "ipl_db"),
            user=os.getenv("POSTGRES_USER", "admin"),
            password=os.getenv("POSTGRES_PASSWORD", "admin123"),
        )
        cursor = conn.cursor()
        cursor.execute(
            """
            INSERT INTO balls.matches (match_id, team1, team2, venue, match_date, status)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (match_id)
            DO UPDATE SET
                team1 = EXCLUDED.team1,
                team2 = EXCLUDED.team2,
                venue = EXCLUDED.venue,
                match_date = EXCLUDED.match_date,
                status = EXCLUDED.status
            """,
            (
                metadata.get("match_id"),
                metadata.get("team1"),
                metadata.get("team2"),
                metadata.get("venue"),
                metadata.get("match_date"),
                metadata.get("status"),
            ),
        )
        conn.commit()
    except Exception as exc:
        print(f"[WARN] Could not upsert match metadata: {exc}")
    finally:
        if cursor is not None:
            cursor.close()
        if conn is not None:
            conn.close()


def publish_event(producer: KafkaProducer, topic: str, event: Dict[str, Any]) -> bool:
    try:
        producer.send(topic, value=event).get(timeout=10)
        return True
    except Exception as exc:
        print(
            f"[WARN] Kafka publish failed for match={event.get('match_id')} "
            f"over={event.get('over_number')}.{event.get('ball_number')}: {exc}"
        )
        return False


def run_live_mode(all_live: bool = False, cli_match_ids: Optional[List[str]] = None) -> None:
    rapidapi_key = os.getenv("RAPIDAPI_KEY", "").strip()
    rapidapi_host = os.getenv("RAPIDAPI_HOST", "cricbuzz-cricket.p.rapidapi.com").strip()
    env_single_match = os.getenv("ACTIVE_MATCH_ID", "").strip()
    env_multi_matches = os.getenv("ACTIVE_MATCH_IDS", "").strip()

    if not rapidapi_key:
        raise RuntimeError("RAPIDAPI_KEY is missing. Set it in your .env file.")

    poll_interval = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))
    paused_check_seconds = int(os.getenv("POLL_CONTROL_CHECK_SECONDS", "10"))
    topic = os.getenv("KAFKA_TOPIC", "ipl-balls")
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    live_matches_refresh_seconds = int(os.getenv("LIVE_MATCHES_REFRESH_SECONDS", "900"))
    scorecard_refresh_cycles = int(os.getenv("SCORECARD_METADATA_REFRESH_CYCLES", "30"))
    poll_ipl_only_env = os.getenv("POLL_IPL_ONLY", "false").strip().lower() in {
        "1",
        "true",
        "yes",
        "y",
    }
    series_filter_keywords = parse_csv_keywords(
        os.getenv("LIVE_SERIES_FILTER_KEYWORDS", "IPL,Indian Premier League")
    )
    poll_all_from_env = os.getenv("POLL_ALL_LIVE_MATCHES", "false").strip().lower() in {
        "1",
        "true",
        "yes",
        "y",
    }

    explicit_match_ids = parse_match_ids(
        [env_single_match, env_multi_matches, ",".join(cli_match_ids or [])]
    )
    effective_all_live = all_live or poll_all_from_env or not explicit_match_ids
    effective_ipl_only = poll_ipl_only_env

    headers = {
        "x-rapidapi-key": rapidapi_key,
        "x-rapidapi-host": rapidapi_host,
    }

    producer = create_kafka_producer(bootstrap_servers)
    seen_map: Dict[str, Set[str]] = {}
    published_count = 0
    cycle_no = 0
    cached_live_catalog: Dict[str, Dict[str, Any]] = {}
    last_live_catalog_refresh = 0.0

    start_mode = "all live matches" if effective_all_live else ",".join(explicit_match_ids)
    mode_suffix = " | filter=IPL-only" if effective_ipl_only else ""
    print(
        f"[LIVE] Poller started in mode: {start_mode}{mode_suffix} | "
        f"interval={poll_interval}s | kafka={bootstrap_servers}/{topic}"
    )

    startup_control_state = load_poller_control_state()
    startup_block_reason = get_live_poll_block_reason(startup_control_state)
    if startup_block_reason:
        print(f"[LIVE] API polling currently blocked: {startup_block_reason}")
    else:
        print("[LIVE] API polling currently allowed by control settings")

    try:
        while True:
            cycle_no += 1
            polled_at = utc_now_iso()
            target_match_ids = explicit_match_ids

            control_state = load_poller_control_state()
            block_reason = get_live_poll_block_reason(control_state)
            if block_reason:
                print(f"[LIVE] Poll skipped at {polled_at}: {block_reason}")
                time.sleep(max(1, paused_check_seconds))
                continue

            try:
                if effective_all_live:
                    now_ts = time.time()
                    should_refresh = (
                        not cached_live_catalog
                        or (now_ts - last_live_catalog_refresh) >= live_matches_refresh_seconds
                    )
                    if should_refresh:
                        refreshed_catalog = fetch_live_match_catalog(headers)
                        if effective_ipl_only:
                            refreshed_catalog = filter_catalog_by_series_keywords(
                                refreshed_catalog,
                                series_filter_keywords,
                            )
                        if refreshed_catalog:
                            cached_live_catalog = refreshed_catalog
                            last_live_catalog_refresh = now_ts
                            for metadata in cached_live_catalog.values():
                                upsert_match_metadata(metadata)

                    target_match_ids = sorted(cached_live_catalog.keys())
                elif effective_ipl_only and cached_live_catalog:
                    target_match_ids = [
                        match_id for match_id in explicit_match_ids if match_id in cached_live_catalog
                    ]

                    skipped_ids = [
                        match_id for match_id in explicit_match_ids if match_id not in cached_live_catalog
                    ]
                    if skipped_ids:
                        print(
                            "[WARN] IPL-only mode skipped non-matching match ids: "
                            + ", ".join(skipped_ids)
                        )

                if not target_match_ids and explicit_match_ids:
                    # If live catalog is unavailable due API throttling, keep explicit polling alive.
                    target_match_ids = explicit_match_ids

                if not target_match_ids:
                    print(f"[LIVE] No live target matches found at {polled_at}")

                for match_id in target_match_ids:
                    try:
                        if match_id not in seen_map:
                            seen_map[match_id] = load_seen_state(match_id)

                        # In explicit mode, refresh scorecard metadata occasionally.
                        if (not effective_all_live) and (cycle_no == 1 or cycle_no % scorecard_refresh_cycles == 0):
                            metadata = fetch_match_metadata(match_id, headers)
                            if metadata:
                                upsert_match_metadata(metadata)

                        commentary_url = COMMENTARY_URL_TEMPLATE.format(match_id=match_id)
                        payload = fetch_json(commentary_url, headers)
                        events = extract_events(payload, match_id=match_id, polled_at=polled_at)

                        match_seen_keys = seen_map[match_id]
                        new_events: List[Dict[str, Any]] = []
                        for event in events:
                            key = _event_key(event)
                            if key not in match_seen_keys:
                                new_events.append(event)
                                match_seen_keys.add(key)

                        if new_events:
                            for event in new_events:
                                if publish_event(producer, topic, event):
                                    published_count += 1
                                    print(
                                        f"[{published_count}] match={match_id} Over {event['over_number']}.{event['ball_number']} | "
                                        f"{event['batsman']} vs {event['bowler']} | runs={event['runs_scored']} | "
                                        f"wicket={event['is_wicket']}"
                                    )
                        else:
                            print(f"[LIVE] match={match_id} no new events at {polled_at}")

                        save_seen_state(match_id, match_seen_keys)
                    except requests.RequestException as exc:
                        print(f"[WARN] match={match_id} request failed: {exc}")
                    except Exception as exc:
                        print(f"[WARN] match={match_id} cycle error: {exc}")
            except requests.RequestException as exc:
                print(f"[ERROR] API request failed: {exc}")
            except ValueError as exc:
                print(f"[ERROR] Unexpected API response: {exc}")
            except Exception as exc:
                print(f"[ERROR] Poll cycle failed: {exc}")

            time.sleep(poll_interval)
    except KeyboardInterrupt:
        print("\n[LIVE] Poller stopped by user.")
    finally:
        try:
            producer.flush(timeout=15)
        finally:
            producer.close()


MOCK_TEAMS = {
    "team1": "Royal Challengers Bengaluru",
    "team2": "Mumbai Indians",
}

MOCK_BATTING_ORDER = [
    "V Kohli",
    "F du Plessis",
    "R Patidar",
    "G Maxwell",
    "D Karthik",
    "C Green",
    "M Lomror",
    "K Sharma",
    "M Siraj",
    "Y Dayal",
    "R Topley",
]

MOCK_BOWLING_ORDER = [
    "J Bumrah",
    "G Coetzee",
    "H Pandya",
    "P Chawla",
    "A Madhwal",
    "S Gopal",
]


def _make_commentary(event: Dict[str, Any]) -> str:
    if event["is_wicket"]:
        wicket_type = event.get("wicket_type") or "caught"
        return f"OUT! {event['batsman']} departs ({wicket_type})."
    if event["is_wide"]:
        return f"Wide ball from {event['bowler']}."
    if event["is_no_ball"]:
        return f"No-ball by {event['bowler']} and {event['runs_scored']} run(s)."
    if event["runs_scored"] == 0:
        return f"Dot ball by {event['bowler']} to {event['batsman']}."
    if event["runs_scored"] == 1:
        return f"Worked away for a single by {event['batsman']}."
    if event["runs_scored"] == 4:
        return f"FOUR! {event['batsman']} finds the boundary."
    if event["runs_scored"] == 6:
        return f"SIX! Massive hit from {event['batsman']}."
    return f"{event['runs_scored']} run(s) to {event['batsman']}."


def _next_legal_outcome(state: MockMatchState) -> str:
    if state.ball_in_over >= 8 and state.legal_balls < 6:
        # Keep ball_number in the 1-9 range by forcing legal deliveries near the cap.
        return random.choice(["dot", "single", "four", "six", "wicket"])

    return random.choices(
        population=["dot", "single", "four", "six", "wicket", "wide", "no_ball"],
        weights=[60, 20, 8, 4, 5, 2, 1],
        k=1,
    )[0]


def _rotate_for_over_end(state: MockMatchState) -> None:
    state.over_number += 1
    state.legal_balls = 0
    state.ball_in_over = 0
    state.striker_idx, state.non_striker_idx = state.non_striker_idx, state.striker_idx
    state.bowler_idx = (state.bowler_idx + 1) % len(MOCK_BOWLING_ORDER)


def _start_next_innings(state: MockMatchState) -> None:
    state.inning = 1 if state.inning >= 2 else state.inning + 1
    state.over_number = 0
    state.legal_balls = 0
    state.ball_in_over = 0
    state.wickets = 0
    state.striker_idx = 0
    state.non_striker_idx = 1
    state.next_batter_idx = 2
    state.bowler_idx = 0


def generate_mock_event(state: MockMatchState) -> Dict[str, Any]:
    striker = MOCK_BATTING_ORDER[state.striker_idx]
    bowler = MOCK_BOWLING_ORDER[state.bowler_idx]

    outcome = _next_legal_outcome(state)
    legal_delivery = outcome not in {"wide", "no_ball"}

    runs_scored = 0
    is_wicket = False
    wicket_type: Optional[str] = None
    is_wide = False
    is_no_ball = False

    if outcome == "single":
        runs_scored = 1
    elif outcome == "four":
        runs_scored = 4
    elif outcome == "six":
        runs_scored = 6
    elif outcome == "wicket":
        is_wicket = True
        wicket_type = random.choice(["caught", "bowled", "lbw", "run out"])
    elif outcome == "wide":
        is_wide = True
        runs_scored = 1
    elif outcome == "no_ball":
        is_no_ball = True
        runs_scored = random.choice([1, 2])

    state.ball_in_over += 1

    event = {
        "match_id": state.match_id,
        "inning": state.inning,
        "over_number": state.over_number,
        "ball_number": state.ball_in_over,
        "batsman": striker,
        "bowler": bowler,
        "runs_scored": runs_scored,
        "is_wicket": is_wicket,
        "wicket_type": wicket_type,
        "is_wide": is_wide,
        "is_no_ball": is_no_ball,
        "commentary": "",
        "polled_at": utc_now_iso(),
    }

    if legal_delivery:
        state.legal_balls += 1

    if outcome == "single":
        state.striker_idx, state.non_striker_idx = state.non_striker_idx, state.striker_idx

    if is_wicket:
        state.wickets += 1
        if state.next_batter_idx < len(MOCK_BATTING_ORDER):
            state.striker_idx = state.next_batter_idx
            state.next_batter_idx += 1

    if state.legal_balls == 6:
        _rotate_for_over_end(state)

    if state.over_number >= 20 or state.wickets >= 10:
        _start_next_innings(state)

    event["commentary"] = _make_commentary(event)
    return event


def run_mock_mode() -> None:
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    topic = os.getenv("KAFKA_TOPIC", "ipl-balls")
    match_id = os.getenv("ACTIVE_MATCH_ID", "").strip() or "MOCK-IPL-2026-001"

    producer = create_kafka_producer(bootstrap_servers)
    state = MockMatchState(
        match_id=match_id,
        inning=1,
        over_number=0,
        legal_balls=0,
        ball_in_over=0,
        wickets=0,
        striker_idx=0,
        non_striker_idx=1,
        next_batter_idx=2,
        bowler_idx=0,
    )

    upsert_match_metadata(
        {
            "match_id": match_id,
            "team1": MOCK_TEAMS["team1"],
            "team2": MOCK_TEAMS["team2"],
            "venue": "Mock Stadium",
            "match_date": datetime.now(timezone.utc).date().isoformat(),
            "status": "Mock Live",
        }
    )

    print(
        f"[MOCK] Generating fake IPL events every second | {MOCK_TEAMS['team1']} vs {MOCK_TEAMS['team2']} | "
        f"match_id={match_id}"
    )

    published_count = 0

    try:
        while True:
            event = generate_mock_event(state)
            if publish_event(producer, topic, event):
                published_count += 1
                print(
                    f"[{published_count}] Published: Over {event['over_number']}.{event['ball_number']} | "
                    f"{event['batsman']} | {event['bowler']} | runs={event['runs_scored']} | wicket={event['is_wicket']}"
                )
            else:
                time.sleep(2)
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[MOCK] Poller stopped by user.")
    finally:
        try:
            producer.flush(timeout=15)
        finally:
            producer.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="IPL Cricbuzz poller and Kafka producer")
    parser.add_argument(
        "--mock",
        action="store_true",
        help="Run in offline mock mode (does not call the API and does not need RAPIDAPI_KEY)",
    )
    parser.add_argument(
        "--all-live",
        action="store_true",
        help="Poll all currently live matches from Cricbuzz each cycle",
    )
    parser.add_argument(
        "--ipl-only",
        action="store_true",
        help="When used with --all-live, only poll matches whose series contains IPL keywords",
    )
    parser.add_argument(
        "--match-ids",
        default="",
        help="Comma-separated list of explicit match ids to poll",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    if args.mock:
        run_mock_mode()
    else:
        if args.ipl_only:
            os.environ["POLL_IPL_ONLY"] = "true"
        cli_match_ids = parse_match_ids([args.match_ids])
        run_live_mode(all_live=args.all_live, cli_match_ids=cli_match_ids)


if __name__ == "__main__":
    main()
