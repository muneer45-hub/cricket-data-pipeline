# Cricket Data Pipeline

End-to-end ELT pipeline that ingests real cricket data from two sources, processes it through Bronze, Silver and Gold layers (medallion architecture), and builds a tested star schema for analytics.

**Tech stack:** Python, PostgreSQL, PySpark, dbt, Docker.
Airflow orchestration and a dashboard are the next stages (see [Roadmap](#roadmap)).

## Data sources
| Source | Type | Data | Load pattern |
|---|---|---|---|
| [CricketData.org](https://cricketdata.org) (CricAPI) | REST API | Current and recent matches | Batch, upsert |
| [Cricsheet](https://cricsheet.org) | Bulk file download (zip of JSON) | Ball-by-ball IPL history (1,200+ matches) | Full snapshot |

## Architecture (current)
```mermaid
flowchart LR
    A["CricAPI<br/>REST API"] --> B["Bronze<br/>raw JSON"]
    C["Cricsheet<br/>zip download"] --> D["Bronze<br/>raw JSON"]
    B -->|pandas| E["Silver<br/>PostgreSQL tables"]
    D -->|PySpark| F["Silver<br/>Parquet files"]
    F -->|Spark JDBC| G["Silver<br/>PostgreSQL tables"]
    E -->|dbt| H["Gold<br/>star schema"]
    G -->|dbt| H
```

| Layer | What it holds | Where |
|---|---|---|
| Bronze | Raw data exactly as received, partitioned by ingest date | `data/bronze/` |
| Silver | Cleaned, flattened, typed tables | `data/silver/` (Parquet) and PostgreSQL schemas `public`, `silver` |
| Gold | Star schema and summary tables, built and tested by dbt | PostgreSQL schema `gold` |

## Gold layer (star schema)
The two sources cover different matches, so they are modelled as two subject areas that share one conformed date dimension.

```mermaid
erDiagram
    dim_date ||--o{ fact_matches : "date_key"
    dim_venue ||--o{ fact_matches : "venue_key"
    dim_team ||--o{ fact_matches : "team keys"
    dim_player ||--o{ fact_matches : "player_of_match_key"
    dim_date ||--o{ fact_deliveries : "date_key"
    dim_team ||--o{ fact_deliveries : "team keys"
    dim_player ||--o{ fact_deliveries : "player keys"
    fact_matches ||--o{ fact_deliveries : "match_id"
    dim_date ||--o{ fact_recent_matches : "date_key"
```

`fact_matches` and `fact_deliveries` come from Cricsheet (IPL history). `fact_recent_matches` comes from CricAPI and links only to `dim_date`.

| Table | Grain (one row per...) | Notes |
|---|---|---|
| `dim_date` | calendar day | Shared by all fact tables |
| `dim_team`, `dim_player`, `dim_venue` | team / player / ground | Integer surrogate keys |
| `fact_matches` | IPL match | 1,243 rows |
| `fact_deliveries` | ball bowled | 295,732 rows |
| `fact_recent_matches` | current or recent match | Snapshot as of the last run |
| `agg_batting_stats`, `agg_bowling_stats` | player | Career statistics for the dashboard |
| `agg_team_season` | team and season | Matches, wins and win percentage |

## Design notes
- **ELT with a medallion architecture.** Raw data is stored first (Bronze) and never changed. Business transformations run inside the database with dbt.
- **Idempotent jobs.** The API load uses upsert, and the Spark and dbt jobs overwrite their outputs, so re-running any step gives the same result without duplicates.
- **Batch, not real-time.** Each run takes a snapshot of the API. Scheduled runs keep it up to date.
- **No secrets in the repository.** The API key and database credentials are read from a git-ignored `.env` file.

## Project structure
```
cricket-data-pipeline/
├── ingestion/
│   ├── cricapi_ingest.py        # Stage 1: REST API → Bronze JSON
│   └── cricsheet_download.py    # Stage 4: Cricsheet zip → Bronze JSON
├── processing/
│   └── cricsheet_to_silver.py   # Stage 4: PySpark, Bronze JSON → Silver Parquet
├── loading/
│   ├── create_tables.sql        # Table definitions (run automatically by Docker)
│   ├── load_to_postgres.py      # Stage 2: Bronze JSON → PostgreSQL (upsert)
│   └── silver_to_postgres.py    # Stage 5: Silver Parquet → PostgreSQL (Spark JDBC)
├── dbt_cricket/                 # Stage 5: dbt project
│   ├── models/staging/          #   views that clean and standardise the Silver tables
│   ├── models/marts/            #   dimensions, facts and summary tables (Gold)
│   ├── macros/                  #   reusable SQL (team name standardisation)
│   └── tests/                   #   custom data tests
├── run_dbt.sh                   # Loads .env and runs dbt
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
- Reads the database name, user and password from `.env`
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
  - `deliveries` – one row per ball: batter, bowler, runs, extras, wickets;
    **partitioned by `season_year`**
- Runs data quality checks (non-empty tables, no missing match ids or dates) and fails the job if they do not pass

## Stage 5 – Gold layer with dbt (star schema + tests)
`loading/silver_to_postgres.py`
- Copies the Silver Parquet tables into the PostgreSQL schema `silver` with Spark JDBC
- Verifies that the row counts in PostgreSQL match the Parquet files

`dbt_cricket/`
- **Staging models** (views): one per source table. They standardise team names that changed over the years
  (for example Delhi Daredevils → Delhi Capitals) with a reusable macro, and tidy venue names
- **Dimensions** with integer **surrogate keys**: `dim_team`, `dim_player`, `dim_venue`, and a conformed `dim_date`
- **Fact tables**: `fact_matches`, `fact_deliveries` and `fact_recent_matches`
- **Summary tables** for the dashboard: batting statistics, bowling statistics, team results per season
- **59 data tests**: unique and not-null keys, relationships between facts and dimensions,
  accepted values, and two custom tests (runs add up on every ball; the winner played in the match)
- Models are linked with `ref()` and `source()`, so dbt builds them in dependency order

## Setup
Requirements: Python 3, Java 17 or newer (for PySpark), Docker, and a free API key from [CricketData.org](https://cricketdata.org).
The commands below are for Linux, macOS, GitHub Codespaces or Git Bash on Windows.

```bash
git clone https://github.com/muneer45-hub/cricket-data-pipeline.git
cd cricket-data-pipeline

cp .env.example .env
# open .env, paste your CricAPI key and choose a database password

docker compose up -d           # start PostgreSQL and create the tables
pip install -r requirements.txt
```

1. Recent matches (CricAPI → PostgreSQL):
```bash
python ingestion/cricapi_ingest.py
python loading/load_to_postgres.py
```

2. IPL history (Cricsheet → Parquet → PostgreSQL):
```bash
python ingestion/cricsheet_download.py
python processing/cricsheet_to_silver.py
python loading/silver_to_postgres.py
```

3. Gold layer (build all dbt models and run all tests):
```bash
bash run_dbt.sh build
```

Example query on the Gold layer:
```bash
docker compose exec postgres psql -U postgres -d cricket -c "SELECT player_name, runs, strike_rate FROM gold.agg_batting_stats ORDER BY runs DESC LIMIT 5;"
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
- [x] Stage 5 – dbt Gold models (star schema) + tests
- [ ] Stage 6 – Airflow orchestration + alerts
- [ ] Stage 7 – Dashboard
