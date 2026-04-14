# Run This Project in VS Code (Step by Step)

## Purpose

Use this guide to run the full cricket real-time pipeline from VS Code terminal with exact commands.

## Prerequisites

1. Docker Desktop is installed and running.
2. Python virtual environment exists at `.venv`.
3. `.env` file exists with valid RapidAPI key.

## Open Project Folder

In VS Code, open the folder:

- `C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline`

## First-Time Setup (Run Once)

Open a VS Code terminal and run:

```powershell
Set-Location "C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env
```

Then edit `.env` and set at least:

```env
RAPIDAPI_KEY=your_real_rapidapi_key
RAPIDAPI_HOST=cricbuzz-cricket.p.rapidapi.com
```

## Start Infrastructure (Kafka, RabbitMQ, PostgreSQL, Zookeeper)

In terminal:

```powershell
Set-Location "C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline"
docker compose -f docker/docker-compose.yml up -d
```

## Optional: Quick API Check Before Starting App

```powershell
Set-Location "C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline"
.\.venv\Scripts\Activate.ps1
python scripts/test_api.py
```

If this shows `429 Too Many Requests`, your RapidAPI quota is currently exhausted.

## Start Full Pipeline (4 VS Code Terminals)

Open 4 terminals in VS Code and run one command in each.

### Terminal 1: Consumer

```powershell
Set-Location "C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline"
.\.venv\Scripts\Activate.ps1
python src/consumer.py
```

### Terminal 2: Retry Worker

```powershell
Set-Location "C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline"
.\.venv\Scripts\Activate.ps1
python src/retry_worker.py
```

### Terminal 3: Poller (Real Data Mode)

```powershell
Set-Location "C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline"
.\.venv\Scripts\Activate.ps1
python src/poller.py --all-live --ipl-only
```

### Terminal 4: Dashboard

```powershell
Set-Location "C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline"
.\.venv\Scripts\Activate.ps1
python -m streamlit run src/dashboard.py
```

Open browser:

- `http://localhost:8501`

## Dashboard Controls for Live API

In dashboard:

1. Open `API Polling Control (Quota Safe)`.
2. Click `Start API Polling`.
3. Keep schedule off if you want polling immediately.

## Mock Mode (Only if you do not want live API)

Use this instead of real poller command:

```powershell
python src/poller.py --mock
```

## Stop Everything

### Stop app terminals

In each of the 4 terminals, press `Ctrl + C`.

### Stop Docker services

```powershell
Set-Location "C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline"
docker compose -f docker/docker-compose.yml down
```

## Force Stop (if terminals were lost or autopilot mode created background processes)

```powershell
Get-CimInstance Win32_Process |
Where-Object {
  $_.Name -eq "python.exe" -and
  $_.CommandLine -and
  $_.CommandLine -match "cricket-realtime-pipeline" -and
  $_.CommandLine -match "src[/\\]consumer.py|src[/\\]poller.py|src[/\\]retry_worker.py|streamlit run src[/\\]dashboard.py"
} |
ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
```

## Common Issues

### 1. `429 Too Many Requests`

- Cause: RapidAPI quota limit.
- Action: wait for quota reset or use a higher API plan.

### 2. Dashboard opens but no new data

- Ensure consumer, poller, and retry worker terminals are still running.
- Ensure dashboard control has API polling enabled.

### 3. Consumer exits quickly

- Ensure Docker services are up (`docker compose ... up -d`).
- Check PostgreSQL is healthy in `docker compose ps`.

## One-Line Health Check

```powershell
Set-Location "C:/Users/ASUS/Documents/GitHub/cricket-realtime-pipeline"
docker compose -f docker/docker-compose.yml ps
```
