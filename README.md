# Cricket Data Pipeline

End-to-end data pipeline that ingests real cricket data from two sources, processes it through Bronze, Silver and Gold layers, and builds analytics-ready tables.
Built with Python, PostgreSQL, PySpark, dbt, Airflow and Docker — no cloud services.

## Data sources
| Source | Type | Data | Load pattern |
|---|---|---|---|
| [CricketData.org](https://cricketdata.org) (CricAPI) | REST API | Live and recent matches | Daily, upsert |
| [Cricsheet](https://cricsheet.org) | Bulk file download (zip of JSON) | Ball-by-ball IPL history (1,200+ matches) | Full snapshot |

## Architecture (current)
```
CricAPI   →  Python (requests)  →  Bronze: raw JSON  →  pandas   →  Silver: PostgreSQL tables (Docker)
Cricsheet →  Python (requests)  →  Bronze: raw JSON  →  PySpark  →  Silver: Parquet files
```

| Layer | What it holds | Where |
|---|---|---|
| Bronze | Raw data exactly as received, partitioned by ingest date | `data/bronze/` |
| Silver | Cleaned, flattened, typed tables | PostgreSQL (`matches`, `match_scores`) and `data/silver/` (Parquet) |
| Gold | Star schema for analytics *(Stage 5)* | PostgreSQL via dbt |

## Project structure
```
cricket-data-pipeline/
├── ingestion/
│   ├── cricapi_ingest.py        # Stage 1: REST API → Bronze JSON
│   └── cricsheet_download.py    # Stage 4: Cricsheet zip → Bronze JSON
├── loading/
│   ├── create_tables.sql        # Table definitions (run automatically by Docker)
│   └── load_to_postgres.py      # Stage 2: Bronze JSON → PostgreSQL
├── processing/
│   └── cricsheet_to_silver.py   # Stage 4: PySpark, Bronze JSON → Silver Parquet
├── docker-compose.yml           # Stage 3: PostgreSQL container
├── .env.example                 # Template for secrets and settings
└── requirements.txt
```

## Stage 1 – Ingestion (Bronze)
`ingestion/cricapi_ingest.py`
- Calls the `currentMatches` endpoint with the API key loaded from `.env`
- Offset-based pagination (25 records per page) with a page limit to protect the daily quota
- Retries with backoff for timeouts and server errors
- Removes the API key from the response before saving
- Saves raw JSON to `data/bronze/cricapi/currentMatches/ingest_date=YYYY-MM-DD/`

## Stage 2 – Load into PostgreSQL
`loading/create_tables.sql`, `loading/load_to_postgres.py`
- Flattens nested JSON with pandas (`json_normalize`) into two normalised tables:
  - `matches` – one row per match (primary key `match_id`)
  - `match_scores` – one row per innings (primary key `match_id, inning`, foreign key to `matches`)
- Loads with **UPSERT** (`INSERT ... ON CONFLICT DO UPDATE`), so re-runs never create duplicates
- Runs the whole load as one transaction (rollback on failure)

## Stage 3 – Docker Compose
`docker-compose.yml`
- Runs PostgreSQL 16 in a container, so nobody has to install or configure a database by hand
- Creates the `matches` and `match_scores` tables automatically on first start, using `loading/create_tables.sql`
- Reads the database name, user and password from `.env` — no secrets are stored in the repository
- Keeps the data in a named volume (`pgdata`), so it survives container restarts
- Includes a health check, so other services can wait until the database is ready

## Stage 4 – Cricsheet backfill with PySpark (Bronze → Silver)
`ingestion/cricsheet_download.py`
- Downloads the IPL zip from Cricsheet with a streamed request and retries with backoff
- Keeps the original zip and extracts one JSON file per match into
  `data/bronze/cricsheet/ipl/ingest_date=YYYY-MM-DD/`

`processing/cricsheet_to_silver.py`
- Reads the latest Bronze snapshot (1,243 nested JSON files) with an **explicit schema**
- Flattens the nested structure (match → innings → overs → deliveries) with `explode` / `posexplode`
- Writes two Parquet tables to `data/silver/cricsheet/ipl/`:
  - `matches` – one row per match: date, venue, teams, toss, winner, margin
  - `deliveries` – one row per ball (295,000+ rows): batter, bowler, runs, extras, wickets;
    **partitioned by `season_year`**
- Runs data quality checks (non-empty tables, no missing match ids or dates) and fails the job if they do not pass
- Uses `overwrite` mode, so the job is idempotent — re-running gives the same result

## Setup
Requirements: Python 3, Java 17 or newer (for PySpark), Docker, and a free API key from [CricketData.org](https://cricketdata.org).

```bash
git clone https://github.com/muneer45-hub/cricket-data-pipeline.git
cd cricket-data-pipeline

cp .env.example .env           # Windows: copy .env.example .env
# open .env, paste your CricAPI key and choose a database password

docker compose up -d           # start PostgreSQL and create the tables
pip install -r requirements.txt
```

Run the live-match pipeline (CricAPI → PostgreSQL):
```bash
python ingestion/cricapi_ingest.py
python loading/load_to_postgres.py
```

Run the history pipeline (Cricsheet → Parquet):
```bash
python ingestion/cricsheet_download.py
python processing/cricsheet_to_silver.py
```

Check that the live data was loaded:
```bash
docker compose exec postgres psql -U postgres -d cricket -c "SELECT COUNT(*) FROM matches;"
```

Stop the database (the data is kept in the volume):
```bash
docker compose down
```

## Roadmap
- [x] Stage 1 – API ingestion to Bronze
- [x] Stage 2 – Load into PostgreSQL with upsert
- [x] Stage 3 – Docker Compose
- [x] Stage 4 – Cricsheet backfill with PySpark (Bronze → Silver, Parquet)
- [ ] Stage 5 – dbt Gold models (star schema) + tests
- [ ] Stage 6 – Airflow orchestration + alerts
- [ ] Stage 7 – Dashboard
