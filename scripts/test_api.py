import os
from typing import Any, Dict, List

import requests
from dotenv import load_dotenv

LIVE_MATCHES_URL = "https://cricbuzz-cricket.p.rapidapi.com/matches/v1/live"


def _safe_team_name(team_obj: Dict[str, Any]) -> str:
    return (
        team_obj.get("teamSName")
        or team_obj.get("teamName")
        or team_obj.get("name")
        or "Unknown"
    )


def extract_live_matches(payload: Dict[str, Any]) -> List[Dict[str, str]]:
    matches: List[Dict[str, str]] = []

    for type_bucket in payload.get("typeMatches", []):
        for series_entry in type_bucket.get("seriesMatches", []):
            wrapper = series_entry.get("seriesAdWrapper")
            if not isinstance(wrapper, dict):
                continue

            series_name = wrapper.get("seriesName") or "Unknown Series"
            for match_blob in wrapper.get("matches", []):
                info = match_blob.get("matchInfo") or {}
                if not info:
                    continue

                match_id = str(info.get("matchId") or "")
                if not match_id:
                    continue

                team1 = _safe_team_name(info.get("team1") or {})
                team2 = _safe_team_name(info.get("team2") or {})

                venue_info = info.get("venueInfo") or {}
                venue = (
                    venue_info.get("ground")
                    or venue_info.get("name")
                    or venue_info.get("city")
                    or "Unknown Venue"
                )

                status = (
                    info.get("stateTitle")
                    or info.get("status")
                    or info.get("state")
                    or "Unknown"
                )

                matches.append(
                    {
                        "match_id": match_id,
                        "teams": f"{team1} vs {team2}",
                        "venue": venue,
                        "status": status,
                        "series": series_name,
                    }
                )

    return matches


def main() -> None:
    load_dotenv(override=True)

    rapidapi_key = os.getenv("RAPIDAPI_KEY", "").strip()
    rapidapi_host = os.getenv("RAPIDAPI_HOST", "cricbuzz-cricket.p.rapidapi.com").strip()

    if not rapidapi_key:
        print("RAPIDAPI_KEY is missing. Add it in your .env file before running this script.")
        return

    headers = {
        "x-rapidapi-key": rapidapi_key,
        "x-rapidapi-host": rapidapi_host,
    }

    try:
        response = requests.get(LIVE_MATCHES_URL, headers=headers, timeout=25)
        response.raise_for_status()
        payload = response.json()
    except requests.RequestException as exc:
        print(f"API request failed: {exc}")
        return
    except ValueError:
        print("API returned a non-JSON response.")
        return

    matches = extract_live_matches(payload)
    if not matches:
        print("No live matches found right now.")
        return

    print("Live matches found:")
    for item in matches:
        print(
            f"match_id: {item['match_id']} | {item['teams']} | {item['venue']} | "
            f"status: {item['status']} | series: {item['series']}"
        )


if __name__ == "__main__":
    main()
