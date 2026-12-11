"""
Stage 1 - Ingestion (Bronze layer)

Pulls live/recent match data from CricketData.org (CricAPI) and saves the
raw JSON exactly as received into the Bronze layer, partitioned by date.

Run:  python ingestion/cricapi_ingest.py
"""

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

# ---------- Configuration ----------
load_dotenv()  # reads the .env file so the API key is never hard-coded

API_KEY = os.getenv("CRICAPI_KEY")
BASE_URL = "https://api.cricapi.com/v1"
BRONZE_DIR = Path(__file__).resolve().parent.parent / "data" / "bronze" / "cricapi"

MAX_PAGES = 3          # free plan = 100 hits/day, so cap pages per run
TIMEOUT_SECONDS = 15
MAX_RETRIES = 3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("cricapi_ingest")


# ---------- API call with retries ----------
def call_api(endpoint: str, params: dict) -> dict:
    """Call one API endpoint. Retries on network errors / 5xx / 429."""
    url = f"{BASE_URL}/{endpoint}"
    params = {"apikey": API_KEY, **params}

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, params=params, timeout=TIMEOUT_SECONDS)

            if resp.status_code == 429 or resp.status_code >= 500:
                raise requests.HTTPError(f"HTTP {resp.status_code}")
            resp.raise_for_status()

            data = resp.json()
            data.pop("apikey",None)
            if data.get("status") != "success":
                # API-level failure (e.g. bad key, quota exhausted) - don't retry
                raise ValueError(f"API returned failure: {data.get('reason', data)}")

            info = data.get("info", {})
            log.info(
                "%s offset=%s -> %s rows | hits today: %s/%s",
                endpoint, params.get("offset"), len(data.get("data", [])),
                info.get("hitsToday"), info.get("hitsLimit"),
            )
            return data

        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            wait = 2 ** attempt  # exponential backoff: 2s, 4s, 8s
            log.warning("Attempt %d/%d failed (%s). Retrying in %ds",
                        attempt, MAX_RETRIES, e, wait)
            time.sleep(wait)

    raise RuntimeError(f"Giving up on {endpoint} after {MAX_RETRIES} attempts")


# ---------- Pagination ----------
def fetch_all_pages(endpoint: str) -> list[dict]:
    """CricAPI returns 25 rows per page; keep calling with a higher offset."""
    pages, offset = [], 0
    for _ in range(MAX_PAGES):
        page = call_api(endpoint, {"offset": offset})
        pages.append(page)

        rows = page.get("data", [])
        total = page.get("info", {}).get("totalRows", 0)
        offset += len(rows)
        if not rows or offset >= total:
            break
    return pages


# ---------- Save raw data to Bronze ----------
def save_bronze(endpoint: str, pages: list[dict]) -> Path:
    """Save raw JSON as-is, partitioned by ingestion date."""
    now = datetime.now(timezone.utc)
    folder = BRONZE_DIR / endpoint / f"ingest_date={now:%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)

    file_path = folder / f"{endpoint}_{now:%H%M%S}.json"
    payload = {
        "ingested_at_utc": now.isoformat(),
        "source": f"{BASE_URL}/{endpoint}",
        "pages": pages,
    }
    file_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    row_count = sum(len(p.get("data", [])) for p in pages)
    log.info("Saved %d rows -> %s", row_count, file_path)
    return file_path


# ---------- Main ----------
def main() -> int:
    if not API_KEY:
        log.error("CRICAPI_KEY missing. Copy .env.example to .env and add your key.")
        return 1

    try:
        pages = fetch_all_pages("currentMatches")
        save_bronze("currentMatches", pages)
    except Exception as e:  # noqa: BLE001 - top-level guard so failures are logged
        log.error("Ingestion failed: %s", e)
        return 1

    log.info("Stage 1 ingestion finished successfully")
    return 0


if __name__ == "__main__":
    sys.exit(main())
