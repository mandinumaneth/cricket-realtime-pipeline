# Streamlit Dashboard and Observability

## Tool

- App: `src/dashboard.py`
- Framework: Streamlit
- Charting: Altair

## Purpose

The dashboard is the operational and analytical view layer. It helps users monitor match progress and pipeline health in near real-time.

## Core Features

- Multi-match tracked catalog
- Match selector with metadata
- Sri Lanka timezone rendering
- Team-wise scoreboard by innings
- Current run rate and projected total
- Ball-by-ball feed with event highlights
- Batting and bowling cards
- Pipeline health table
- Data engineering KPI panel

## API Quota Control Features

Dashboard includes a control panel that writes to `data/control/poller_control.json`:

- Start API Polling
- Stop API Polling
- Enable or disable schedule gate
- Configure daily start time in Sri Lanka time

Poller reads this same control state and skips live calls when blocked.

## Data Sources

- PostgreSQL for deliveries, match metadata, failures
- Live RapidAPI snapshot only when polling is currently allowed

## KPI Definitions

- Freshness lag: current time minus last processed event
- Events last 5 minutes
- Throughput per minute
- Dead-letter failure ratio

## Process Flow

1. Dashboard refreshes on configured interval.
2. Loads DB catalog and control state.
3. Optionally loads live snapshot (if control allows).
4. Builds merged match catalog.
5. Renders selected match metrics and charts.
6. Displays engineering KPIs and component health.

## UX and Reliability Notes

- When API is paused, dashboard still shows already ingested DB data.
- If no live matches are available, dashboard gracefully falls back to tracked data.
- IPL-only filter mode narrows live listing for focused analysis.
