# Cricket Data Pipeline

[![CI](https://github.com/muneer45-hub/cricket-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/muneer45-hub/cricket-data-pipeline/actions/workflows/ci.yml)

End-to-end ELT pipeline that ingests real cricket data from two sources, processes it through Bronze, Silver and Gold layers (medallion architecture), builds a tested star schema, and serves it to a Power BI dashboard.

**Tech stack:** Python, PostgreSQL, PySpark, dbt, Apache Airflow, Docker, Power BI, GitHub Actions.

![Cricket analytics dashboard](dashboard/Cricket_Dashboard.png)

## Data sources
| Source | Type | Data | Load pattern |
|---|---|---|---|
| [CricketData.org](https://cricketdata.org) (CricAPI) | REST API | Current and recent matches | Batch, 3 times a day, upsert |
| [Cricsheet](https://cricsheet.org) | Bulk file download (zip of JSON) | Ball-by-ball IPL history (1,200+ matches) | Weekly full snapshot |

## Architecture
```mermaid
flowchart LR
    A["CricAPI<br/>REST API"] --> B["Bronze<br/>raw JSON"]
    C["Cricsheet<br/>zip download"] --> D["Bronze<br/>raw JSON"]
    B -->|pandas| E["Silver<br/>PostgreSQL tables"]
    D -->|PySpark| F["Silver<br/>Parquet files"]
    F -->|Spark JDBC| G["Silver<br/>PostgreSQL tables"]
    E -->|dbt| H["Gold<br/>star schema"]
    G -->|dbt| H
    H -->|import| I["Power BI<br/>dashboard"]
```

| Layer | What it holds | Where |
|---|---|---|
| Bronze | Raw data exactly as received, partitioned by ingest date | `data/bronze/` |
| Silver | Cleaned, flattened, typed tables | `data/silver/` (Parquet) and PostgreSQL schemas `public`, `silver` |
| Gold | Star schema and summary tables, built and tested by dbt | PostgreSQL schema `gold` |

Airflow runs every step on a schedule, with one DAG per source:

| DAG | Schedule (India time) | Tasks |
|---|---|---|
| `cricket_recent_matches` | 06:00, 14:00 and 22:00 every day | ingest from CricAPI → load to PostgreSQL → dbt build of the recent-match models |
| `cricket_ipl_history` | Mondays at 05:00 | download Cricsheet → PySpark to Silver → load to PostgreSQL → full dbt build |

## Gold layer (star schema)
The two sources cover different matches, so they are modelled as two subject areas that share one conformed date dimension.

```mermaid
flowchart TB
    dim_venue["dim_venue"]
    dim_team["dim_team"]
    dim_player["dim_player"]
    fact_matches["fact_matches<br/>one row per IPL match"]
    fact_deliveries["fact_deliveries<br/>one row per ball"]
    dim_date["dim_date<br/>shared by all facts"]
    fact_recent_matches["fact_recent_matches<br/>one row per recent match"]

    dim_venue --- fact_matches
    dim_team --- fact_matches
    dim_team --- fact_deliveries
    dim_player --- fact_matches
    dim_player --- fact_deliveries
    fact_matches --- dim_date
    fact_deliveries --- dim_date
    dim_date --- fact_recent_matches

    classDef fact fill:#e8f0fe,stroke:#4a6fa5,color:#1a1a1a
    classDef dim fill:#f6f6f6,stroke:#888,color:#1a1a1a
    class fact_matches,fact_deliveries,fact_recent_matches fact
    class dim_venue,dim_team,dim_player,dim_date dim
```

Blue boxes are fact tables, grey boxes are dimensions. `fact_matches` and `fact_deliveries` come from Cricsheet (IPL history). `fact_recent_matches` comes from CricAPI and links only to `dim_date`.

| Table | Grain (one row per...) | Notes |
|---|---|---|
| `dim_date` | calendar day | Shared by all fact tables |
| `dim_team`, `dim_player`, `dim_venue` | team / player / ground | Integer surrogate keys |
| `fact_matches` | IPL match | 1,243 rows |
| `fact_deliveries` | ball bowled | 295,732 rows |
| `fact_recent_matches` | current or recent match | Snapshot as of the last run |
| `agg_batting_stats`, `agg_bowling_stats` | player | Career statistics, ready for quick SQL queries |
| `agg_team_season` | team and season | Matches, wins and win percentage |

## Design notes
- **ELT with a medallion architecture.** Raw data is stored first (Bronze) and never changed. Business transformations run inside the database with dbt.
- **Idempotent jobs.** The API load uses upsert, and the Spark and dbt jobs overwrite their outputs, so re-running any step gives the same result without duplicates.
- **Batch, not real-time.** Each run takes a snapshot of the API. Scheduled runs keep it up to date.
- **One schedule per source.** The API changes during the day and is refreshed three times a day within its free quota. The bulk history only changes when new matches are added, so it is refreshed weekly. Each DAG rebuilds only the dbt models it affects.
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
├── dags/
│   └── cricket_pipeline.py      # Stage 6: the two Airflow DAGs
├── airflow/
│   ├── Dockerfile               # Stage 6: Airflow image with Java and the project packages
│   ├── start.sh                 #   creates Airflow's metadata database and starts Airflow
│   └── openssl.cnf              #   HTTPS compatibility settings for the container
├── .github/workflows/
│   └── ci.yml                   # CI: checks that run on every push
├── ci/
│   └── check_dags.py            # CI: confirms that both Airflow DAGs load
├── dashboard/
│   ├── Cricket_Dashboard.pbix   # Stage 7: Power BI report
│   └── Cricket_Dashboard.png    #   screenshot shown at the top of this README
├── run_dbt.sh                   # Loads .env and runs dbt (for manual runs)
├── docker-compose.yml           # Stages 3 and 6: PostgreSQL and Airflow containers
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
- **Summary tables** for quick SQL queries: batting statistics, bowling statistics, team results per season
- **59 data tests**: unique and not-null keys, relationships between facts and dimensions,
  accepted values, and two custom tests (runs add up on every ball; the winner played in the match)
- Models are linked with `ref()` and `source()`, so dbt builds them in dependency order

## Stage 6 – Orchestration with Airflow
`dags/cricket_pipeline.py`
- Two DAGs, one per source, each with its own schedule (see the table under Architecture)
- Each task runs one of the project's scripts with a `BashOperator`; dependencies between tasks decide the order
- Every task retries twice, five minutes apart, before it is marked as failed
- **Alerts:** when a task fails for good, a callback writes an alert to the task log and, if `ALERT_WEBHOOK_URL` is set, posts it to a Slack-compatible webhook
- `catchup=False` and `max_active_runs=1`, so missed schedules are not replayed and runs never overlap

`airflow/Dockerfile`, `airflow/start.sh`, `docker-compose.yml`
- Extends the official Airflow 3 image with Java and a **separate virtual environment** for the project's packages
  (PySpark, dbt, pandas), so they never conflict with Airflow's own dependencies
- The PostgreSQL JDBC driver for Spark is downloaded once at build time, not on every run
- Airflow keeps its metadata in its own `airflow` database on the same PostgreSQL server; the start script creates it
  and URL-encodes the credentials, so passwords with special characters work
- The project folder is mounted into the container, so the DAGs run the same scripts that can be run by hand
- `airflow/openssl.cnf` sets standard TLS key-exchange groups, because some networks drop the larger
  post-quantum handshake that newer OpenSSL versions send by default

## Stage 7 – Dashboard with Power BI
`dashboard/Cricket_Dashboard.pbix`
- Imports the ten Gold tables from PostgreSQL; the report reads only the Gold layer
- **Data model:** the star schema is rebuilt as relationships between the fact and dimension tables.
  `dim_player` and `dim_team` are role-playing dimensions (batter and bowler, batting and bowling team),
  so one relationship is active and the other is switched on inside the measure with `USERELATIONSHIP`
- **DAX measures:** total matches, runs, wickets credited to bowlers, sixes, wins and batter runs
- A report filter leaves out super overs, as official statistics do
- **One page, two subject areas:**
  - IPL history: four KPI cards, matches per season, wins by team, top run scorers and top wicket takers,
    with season and team slicers
  - Recent matches from CricAPI: a count and a table with format, state and score.
    The season slicer is set not to filter this section
- Figures were cross-checked against SQL on the Gold tables (for example the leading wicket taker's 233 wickets)

## Continuous integration with GitHub Actions
`.github/workflows/ci.yml`, `ci/check_dags.py`
- Runs automatically on every push to `main` and on every pull request
- **Scripts and dbt project:** installs `requirements.txt`, compiles every Python script, and validates the dbt project
  (models, `ref()` links and YAML files) with `dbt parse`
- **Airflow DAGs:** installs the same Airflow version as the Docker image and confirms that both DAGs load without import errors
- The checks validate the code only. They do not run the pipeline, so they need no API key and no database

## Setup
Requirements: Docker, and a free API key from [CricketData.org](https://cricketdata.org).
The commands below are for Linux, macOS, GitHub Codespaces or Git Bash on Windows.

```bash
git clone https://github.com/muneer45-hub/cricket-data-pipeline.git
cd cricket-data-pipeline

cp .env.example .env
# open .env, paste your CricAPI key and choose a database password

docker compose up -d --build   # start PostgreSQL and Airflow (the first build takes a few minutes)
```

Open the Airflow UI at http://localhost:8080, go to **Dags**, and switch on
`cricket_ipl_history` first, then `cricket_recent_matches`. Each DAG starts its first run when it is switched on
and then follows its schedule.

### Running the steps by hand (without Airflow)
This needs Python 3 and Java 17 or newer on your machine.

```bash
docker compose up -d postgres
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

### Opening the dashboard
Open `dashboard/Cricket_Dashboard.pbix` in Power BI Desktop (Windows). The data is imported into the file,
so the report opens without a running database.

To refresh it with your own data, start PostgreSQL and point the report at it under
**Transform data → Data source settings**. The file was built against `127.0.0.1:5433`, database `cricket`.

## Roadmap
- [x] Stage 1 – API ingestion to Bronze
- [x] Stage 2 – Load into PostgreSQL with upsert
- [x] Stage 3 – Docker Compose
- [x] Stage 4 – Cricsheet backfill with PySpark (Bronze → Silver, Parquet)
- [x] Stage 5 – dbt Gold models (star schema) + tests
- [x] Stage 6 – Airflow orchestration + alerts
- [x] Stage 7 – Power BI dashboard
- [x] Continuous integration with GitHub Actions
