"""
Stage 4 (part 1) - Download Cricsheet IPL data into the Bronze layer.

What this script does:
1. Downloads one zip file from Cricsheet (every IPL match, ball by ball).
2. Saves the zip exactly as received (Bronze = raw data, untouched).
3. Extracts the match JSON files next to it, so PySpark can read them.

Output folder:
    data/bronze/cricsheet/ipl/ingest_date=YYYY-MM-DD/
        ipl_json.zip        <- the original download
        matches/*.json      <- one JSON file per match

Run it from the project root:
    python ingestion/cricsheet_download.py
"""

import logging
import time
import zipfile
from datetime import date
from pathlib import Path

import requests

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
DATASET_URL = "https://cricsheet.org/downloads/ipl_json.zip"
BRONZE_DIR = Path("data/bronze/cricsheet/ipl")

MAX_RETRIES = 3          # how many times we try the download
TIMEOUT_SECONDS = 60     # give up on a request that hangs longer than this
CHUNK_SIZE = 1024 * 1024  # read the file 1 MB at a time

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


def download_zip(url: str, zip_path: Path) -> None:
    """Download the zip file, retrying if the network fails."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            logger.info("Downloading %s (attempt %s of %s)", url, attempt, MAX_RETRIES)

            # stream=True downloads the file in pieces instead of
            # loading the whole thing into memory at once.
            with requests.get(url, stream=True, timeout=TIMEOUT_SECONDS) as response:
                response.raise_for_status()  # raise an error for 4xx / 5xx codes

                with open(zip_path, "wb") as file:
                    for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                        file.write(chunk)

            size_mb = zip_path.stat().st_size / (1024 * 1024)
            logger.info("Saved %s (%.1f MB)", zip_path, size_mb)
            return

        except requests.RequestException as error:
            logger.warning("Download failed: %s", error)

            if attempt == MAX_RETRIES:
                raise  # no attempts left, stop the script with the error

            # Backoff: wait 2s, then 4s, before trying again.
            wait_seconds = 2 ** attempt
            logger.info("Retrying in %s seconds", wait_seconds)
            time.sleep(wait_seconds)


def extract_matches(zip_path: Path, matches_dir: Path) -> int:
    """Extract only the match JSON files and return how many were extracted."""
    matches_dir.mkdir(parents=True, exist_ok=True)
    count = 0

    with zipfile.ZipFile(zip_path) as archive:
        for name in archive.namelist():
            # The zip also contains a README.txt - we only want the matches.
            if not name.endswith(".json"):
                continue

            # Path(name).name keeps just the file name (e.g. "335982.json"),
            # so every file lands directly inside matches_dir.
            target = matches_dir / Path(name).name
            target.write_bytes(archive.read(name))
            count += 1

    return count


def main() -> None:
    # Partition by the date we downloaded the data, same as Stage 1.
    ingest_dir = BRONZE_DIR / f"ingest_date={date.today().isoformat()}"
    ingest_dir.mkdir(parents=True, exist_ok=True)

    zip_path = ingest_dir / "ipl_json.zip"
    matches_dir = ingest_dir / "matches"

    download_zip(DATASET_URL, zip_path)

    match_count = extract_matches(zip_path, matches_dir)
    logger.info("Extracted %s match files to %s", match_count, matches_dir)
    logger.info("Cricsheet download completed successfully")


if __name__ == "__main__":
    main()
