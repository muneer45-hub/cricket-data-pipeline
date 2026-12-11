# Cricket Data Pipeline (code-based, no cloud)

End-to-end data pipeline built with Python, PySpark, PostgreSQL, Airflow and Docker.

## Stage 1 – Ingestion (Bronze)

Source: [CricketData.org](https://cricketdata.org) (CricAPI), free plan.

What the script does:
- Calls the `currentMatches` endpoint with an API key loaded from `.env`
- Handles **pagination** (offset), **retries with exponential backoff**, timeouts
- Checks the API's own `status` field (a 200 response can still be a failure)
- Logs daily API hit usage (free plan = 100 hits/day)
- Saves **raw JSON unchanged** to `data/bronze/cricapi/<endpoint>/ingest_date=YYYY-MM-DD/`

## Setup

```bash
python -m venv venv
venv\Scripts\activate          # Windows  (Mac/Linux: source venv/bin/activate)
pip install -r requirements.txt
copy .env.example .env         # Mac/Linux: cp .env.example .env
# put your API key inside .env
python ingestion/cricapi_ingest.py
```

## Roadmap
- [x] Stage 1 – API ingestion to Bronze
- [ ] Stage 2 – PostgreSQL staging + Parquet
- [ ] Stage 3 – Docker Compose
- [ ] Stage 4 – PySpark Bronze → Silver → Gold, incremental load
- [ ] Stage 5 – Airflow orchestration + alerts
- [ ] Stage 6 – Data quality tests (pytest)
- [ ] Stage 7 – Dashboard
