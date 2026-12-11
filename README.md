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
CricAPI  →  Python ingestion  →  Bronze (raw JSON)  →  Python + pandas  →  PostgreSQL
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

## Setup
```bash
python -m venv venv
venv\Scripts\activate          # Mac/Linux: source venv/bin/activate
pip install -r requirements.txt
copy .env.example .env         # Mac/Linux: cp .env.example .env
# fill in your CricAPI key and PostgreSQL details in .env
```
Create the tables by running `loading/create_tables.sql` in a database called `cricket`, then:
```bash
python ingestion/cricapi_ingest.py
python loading/load_to_postgres.py
```

## Roadmap
- [x] Stage 1 – API ingestion to Bronze
- [x] Stage 2 – Load into PostgreSQL with upsert
- [ ] Stage 3 – Docker Compose
- [ ] Stage 4 – Cricsheet backfill with PySpark (Bronze → Silver, Parquet)
- [ ] Stage 5 – dbt Gold models (star schema) + tests
- [ ] Stage 6 – Airflow orchestration + alerts
- [ ] Stage 7 – Dashboard
