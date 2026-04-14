# Poller and API Ingestion

## Tool

- Main script: `src/poller.py`
- Role: Pull live match events and publish them to Kafka.

## Purpose

The poller is the real-time data source adapter. It transforms external API responses into a normalized internal event format and pushes them into the streaming backbone.

## Inputs

- RapidAPI credentials from `.env`
- Match target mode:
- explicit `ACTIVE_MATCH_ID` or `ACTIVE_MATCH_IDS`
- all live matches (`--all-live`)
- optional IPL-only filtering (`--ipl-only`)
- Control state from `data/control/poller_control.json`

## Outputs

- Kafka events published to topic `ipl-balls`
- Optional updates to `balls.matches` metadata table
- Seen-state files under `data/state/`

## Process

1. Load environment and runtime options.
2. Build target match list (explicit or live catalog).
3. Before every cycle, read control file.
4. If polling is blocked, skip API requests and sleep briefly.
5. Fetch commentary payload for each target match.
6. Extract balls from nested JSON structure.
7. Normalize fields and derive extras/wicket flags.
8. Deduplicate using seen key (inning + over + ball).
9. Publish new events to Kafka.
10. Persist seen keys for continuity across restarts.

## Quota and Schedule Controls

The poller respects dashboard-driven controls:

- `api_polling_enabled`: hard on or off switch.
- `use_schedule`: if true, requires current LK time >= start time.
- `start_hour_lk`, `start_minute_lk`: daily start boundary.

If blocked, poller logs reason and avoids live API calls.

## Error Handling

- API request failures are caught per match and per cycle.
- Unexpected payload shape raises controlled warnings.
- Kafka publish failures are logged per event.
- Polling loop continues unless manually interrupted.

## Mock Mode

`python src/poller.py --mock`

Use mock mode when:

- API quota is exhausted.
- You need local testing without external dependency.
- You want deterministic ingestion for dashboard demos.

## Key Engineering Techniques

- Stateful deduplication for idempotent stream publishing.
- Adaptive live catalog refresh interval.
- Control-plane and data-plane separation via control file.
- Graceful degradation when API is unavailable.
