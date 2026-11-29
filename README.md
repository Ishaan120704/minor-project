# Simple Real-Time Cricket Analytics Project

This college-demo project replays a Cricsheet JSON match through Python, Kafka, PySpark Structured Streaming, PostgreSQL and Streamlit.

## Requirements
- Docker Desktop (or Colima), running
- Python 3.10+ (producer only; `run.sh` makes the virtual environment for you)
- Internet for the first build

## Run (macOS / Linux)
```bash
./run.sh demo
```
Builds and starts everything, streams the NZ v Australia match, prints the dashboard URL. Open it.

Everyday commands, all safe to repeat:

| Command | Does |
| --- | --- |
| `./run.sh up` | Start Kafka, Postgres, Spark, dashboard. Picks free host ports once, saves them in `.env`. |
| `./run.sh replay` | Stream `data/match.json` (NZ v Australia, 0.2 s per ball). |
| `./run.sh replay data/mock_10.json 1` | Stream a chosen file, 1 s per ball. |
| `./run.sh status` | Containers and rows stored per match. |
| `./run.sh logs spark` | Last log lines of a service. |
| `./run.sh down` | Stop. Data kept. |
| `./run.sh reset` | Delete all stored data, start clean. |

Windows: use WSL, or run the `docker compose` and `python producer/replay_cricsheet.py` commands from `run.sh` by hand.

### If a rerun fails
| Symptom | Fix |
| --- | --- |
| `Docker is not running` | Open Docker Desktop (or `colima start`). |
| `port is already allocated` | Delete `.env`, run `./run.sh up` (re-picks ports). Kafka port 9094 must be free. |
| `Kafka not ready ... Retrying` | Normal for ~30 s after `up`. Still failing: `./run.sh logs kafka`. |
| Dashboard empty | Replay a match: `./run.sh replay`. Check `./run.sh status`. |
| Anything odd | `./run.sh reset`. |

## Mock data
No Cricsheet download needed. `data/mock_01.json` to `mock_03.json` are generated fake T20 matches (fictional teams and players) in Cricsheet format. Make more:
```bash
./run.sh mock --count 10
```
Same seed gives the same match. Real Cricsheet files in `data/` work the same way.

## Stop / reset
- `./run.sh down` keeps data. `./run.sh reset` deletes it.

> `database/init.sql` is idempotent and Spark re-applies it every time it starts, so schema upgrades never need a reset. After upgrading, replay a match once to fill in the newer fields (rows are updated in place).

## Structure
- `producer/`: Cricsheet parser, Kafka producer, mock match generator
- `spark/`: Kafka consumer (Structured Streaming) that writes to PostgreSQL
- `database/`: PostgreSQL tables and views
- `dashboard/`: Streamlit analytics dashboard
- `data/`: Cricsheet and mock match JSON files
- `run.sh`: one command for every step

## What the dashboard shows
Match info and result (including super overs), and for each innings: score, overs, run rate, a full batting card (dismissal, 4s/6s, strike rate, "did not bat"), extras breakdown, fall of wickets, bowling figures (overs, maidens, runs, wickets, economy, wides, no-balls), runs per over and the latest deliveries.

## Tests
```bash
pip install -r requirements-dev.txt
docker compose up -d postgres        # DB tests are skipped if Postgres is unreachable
pytest
```
Covers the Cricsheet parser (combined extras, multiple wickets per ball, super overs), idempotent/duplicate-safe ingestion, the scorecard SQL views, the bundled matches' official totals, and a headless render of the dashboard for partial and tied matches. Tests run in a temporary schema, so your data is untouched.

## Why replays and restarts are safe
- Every delivery has a unique `event_id` (`<match>-<innings>-<over>-<ball>`) and Spark writes with `INSERT ... ON CONFLICT DO UPDATE`, so receiving the same delivery twice never crashes the stream or creates duplicate rows.
- Spark clears its checkpoint on start-up and re-reads the topic from the beginning. This is safe because of the idempotent writes, and it avoids stale offsets when Kafka's (non-persistent) data is recreated.
- The dashboard closes its database connection on every refresh and gives every table/chart an explicit key.

## Notes
This is a basic educational demo, not a production pipeline. It replays a completed match instead of connecting to a live API and covers common T20 scoring fields. Verify the chosen match's score against its scorecard.
