# Cricket Data Pipeline

End-to-end data pipeline that ingests real cricket data, stores it in PostgreSQL and builds analytics-ready tables.
Built with Python, PostgreSQL, PySpark, dbt, Airflow and Docker — no cloud services.

## Data sources
| Source | Type | Data |
|---|---|---|
| [CricketData.org](https://cricketdata.org) (CricAPI) | REST API | Live and recent matches (daily) |
| [Cricsheet](https://cricsheet.org) | File download | Ball-by-ball history *(Stage 4)* |

## Architecture (current)
```
CricAPI  →  Python ingestion  →  Bronze (raw JSON)  →  Python + pandas  →  PostgreSQL (Docker)
```

## Project structure
```
cricket-data-pipeline/
├── ingestion/
│   └── cricapi_ingest.py      # Stage 1: API → Bronze JSON
├── loading/
│   ├── create_tables.sql      # Table definitions (run automatically by Docker)
│   └── load_to_postgres.py    # Stage 2: Bronze JSON → PostgreSQL
├── docker-compose.yml         # Stage 3: PostgreSQL container
├── .env.example               # Template for secrets and settings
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

## Setup
Requirements: Python 3, Docker, and a free API key from [CricketData.org](https://cricketdata.org).

```bash
git clone https://github.com/muneer45-hub/cricket-data-pipeline.git
cd cricket-data-pipeline

cp .env.example .env           # Windows: copy .env.example .env
# open .env, paste your CricAPI key and choose a database password

docker compose up -d           # start PostgreSQL and create the tables
pip install -r requirements.txt

python ingestion/cricapi_ingest.py
python loading/load_to_postgres.py
```

Check that the data was loaded:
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
- [ ] Stage 4 – Cricsheet backfill with PySpark (Bronze → Silver, Parquet)
- [ ] Stage 5 – dbt Gold models (star schema) + tests
- [ ] Stage 6 – Airflow orchestration + alerts
- [ ] Stage 7 – Dashboard
