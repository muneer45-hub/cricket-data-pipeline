# Stage 2: Read the latest Bronze JSON file and load it into PostgreSQL
#   - flattens nested JSON into two tables: matches and match_scores
#   - uses UPSERT (INSERT ... ON CONFLICT) so re-running never creates duplicates

import os
import glob
import json
import logging

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()

BRONZE_PATH = "data/bronze/cricapi/currentMatches"

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432"),
    "dbname": os.getenv("DB_NAME", "cricket"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD"),
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


def get_latest_file():
    """Find the newest JSON file in the Bronze folder."""
    files = glob.glob(f"{BRONZE_PATH}/*/*.json")
    if not files:
        raise FileNotFoundError("No Bronze files found. Run the ingestion script first.")
    return max(files, key=os.path.getmtime)


def read_matches(file_path):
    """Read the JSON file and return a list of match dictionaries."""
    with open(file_path, encoding="utf-8") as f:
        content = json.load(f)

    # The file stores each API call as a 'page'; collect matches from all pages
    if isinstance(content, dict) and "pages" in content:
        matches = []
        for page in content["pages"]:
            matches.extend(page.get("data", []))
        return matches

    return content  # file already holds a plain list of matches


def build_matches_df(matches):
    """Flatten match-level fields into a table (one row per match)."""
    rows = []
    for m in matches:
        teams = m.get("teams", [])
        rows.append({
            "match_id": m.get("id"),
            "match_name": m.get("name"),
            "match_type": m.get("matchType"),
            "status": m.get("status"),
            "venue": m.get("venue"),
            "match_date": m.get("date"),
            "match_datetime": m.get("dateTimeGMT"),
            "team1": teams[0] if len(teams) > 0 else None,
            "team2": teams[1] if len(teams) > 1 else None,
            "series_id": m.get("series_id"),
            "match_started": m.get("matchStarted"),
            "match_ended": m.get("matchEnded"),
        })

    df = pd.DataFrame(rows)
    df = df.dropna(subset=["match_id"]).drop_duplicates(subset=["match_id"])
    df["match_date"] = pd.to_datetime(df["match_date"], errors="coerce").dt.date
    df["match_datetime"] = pd.to_datetime(df["match_datetime"], errors="coerce")
    return df


def build_scores_df(matches):
    """Flatten the nested 'score' list (one row per innings)."""
    with_scores = [m for m in matches if m.get("score")]
    if not with_scores:
        return pd.DataFrame(columns=["match_id", "inning", "runs", "wickets", "overs"])

    df = pd.json_normalize(with_scores, record_path="score", meta=["id"])
    df = df.rename(columns={"id": "match_id", "r": "runs", "w": "wickets", "o": "overs"})
    df = df[["match_id", "inning", "runs", "wickets", "overs"]]
    return df.drop_duplicates(subset=["match_id", "inning"])


def to_records(df):
    """Convert a DataFrame to a list of tuples, turning NaN/NaT into None for SQL."""
    df = df.astype(object).where(pd.notna(df), None)
    return list(df.itertuples(index=False, name=None))


def upsert_matches(cursor, df):
    sql = """
        INSERT INTO matches (match_id, match_name, match_type, status, venue, match_date,
                             match_datetime, team1, team2, series_id, match_started, match_ended)
        VALUES %s
        ON CONFLICT (match_id) DO UPDATE SET
            status        = EXCLUDED.status,
            match_started = EXCLUDED.match_started,
            match_ended   = EXCLUDED.match_ended,
            loaded_at     = NOW();
    """
    execute_values(cursor, sql, to_records(df))


def upsert_scores(cursor, df):
    sql = """
        INSERT INTO match_scores (match_id, inning, runs, wickets, overs)
        VALUES %s
        ON CONFLICT (match_id, inning) DO UPDATE SET
            runs    = EXCLUDED.runs,
            wickets = EXCLUDED.wickets,
            overs   = EXCLUDED.overs;
    """
    if not df.empty:
        execute_values(cursor, sql, to_records(df))


def main():
    file_path = get_latest_file()
    logging.info(f"Reading {file_path}")

    matches = read_matches(file_path)
    matches_df = build_matches_df(matches)
    scores_df = build_scores_df(matches)
    logging.info(f"Prepared {len(matches_df)} matches and {len(scores_df)} innings scores")

    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn:                      # commits if all succeeds, rolls back on error
            with conn.cursor() as cur:
                upsert_matches(cur, matches_df)
                upsert_scores(cur, scores_df)
        logging.info("Load completed successfully")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
