# TravelRadar Backend

FastAPI backend for TravelRadar. It serves the REST API under `/api` and the
compiled React frontend as a single-page application from `static/`.

## Setup

```bash
cp .env.example .env   # then fill in MAPBOX_TOKEN
uv sync
```

## Build the frontend into the backend

Run from the `backend/` folder. It builds the frontend and copies the result into `backend/static`:

```bash
(cd ../frontend && npm ci && npm run build) && rm -rf static && cp -r ../frontend/dist static
```

## Run

```bash
uv run fastapi dev   # development, auto-reload
uv run fastapi run   # production
```

The app runs on http://localhost:8000. Interactive API docs are at http://localhost:8000/docs.

## Configuration

Settings are read from `.env` (or environment variables):

| Variable       | Default                           | Description                      |
| -------------- | --------------------------------- | -------------------------------- |
| `MAPBOX_TOKEN` | empty                             | Public Mapbox token (`pk.…`)     |
| `MAPBOX_STYLE` | `mapbox://styles/mapbox/dark-v11` | Map style used by the frontend   |
| `STATIC_DIR`   | `backend/static`                  | Folder with the built frontend   |

The frontend gets its config from `GET /api/config`.

## API

Each data endpoint has the same three forms. `{timestamp}` is Unix seconds; the answer is the
snapshot at that time or the closest earlier one, as GeoJSON with its snapshot time in `time`.

| Endpoint | Returns |
| --- | --- |
| `GET /api/config` | frontend config (Mapbox token and style) |
| `GET /api/<kind>/timestamps` | `{"timestamps": [...]}`, every snapshot time, oldest first |
| `GET /api/<kind>/latest` | newest snapshot |
| `GET /api/<kind>/{timestamp}` | snapshot for a time slider position |
| `GET /api/delays/forecast/{timestamp}` | estimated positions of running Finnish trains at a future time, from the newest predictions |
| `GET /api/trains/{number}/history?limit=10` | earlier runs of a train number, newest first, from Cassandra (`train_runs`); 503 if Cassandra is down |

| `<kind>` | Snapshot length | Written by |
| --- | --- | --- |
| `flights` | 1 min | `spark/jobs/pipeline_job.py` (`travelradar/hot.py`) |
| `ships` | 5 min | same |
| `trains` | 1 min | same |
| `vehicles` | 5 min | same |
| `weather` | 15 min | same |
| `delays` | one per scoring run (5 min) | `spark/jobs/score_delay_job.py` |

Snapshots are read from Redis (`<kind>:snaps`, `<kind>:snap:<time>`; flights are stored as `planes:*`),
the train history from Cassandra (`CASSANDRA_HOST`, default `localhost:9042`).

## Tests

```bash
uv run pytest
```
