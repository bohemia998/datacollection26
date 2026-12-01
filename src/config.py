"""Shared settings for the AniList pipeline.

Every value can be overridden with an environment variable, so the same code
runs locally, inside Docker and inside Airflow without edits.
"""
import os
from pathlib import Path

PROJECT_DIR = Path(os.getenv("ANILIST_PROJECT_DIR", Path(__file__).resolve().parent.parent))
DATA_DIR = PROJECT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
DEBUG_DIR = DATA_DIR / "debug"
DB_PATH = Path(os.getenv("ANILIST_DB_PATH", DATA_DIR / "output.db"))
SCHEMA_PATH = PROJECT_DIR / "sql" / "schema.sql"
REPORTS_DIR = PROJECT_DIR / "reports"  # charts and summary from src/analysis.py

# Website
BASE_URL = os.getenv("ANILIST_BASE_URL", "https://anilist.co").rstrip("/")
SEARCH_PATH = os.getenv("ANILIST_SEARCH_PATH", "/search/anime/popular")

# How many titles to collect. We aim above 200 so that at least 200 rows
# remain after duplicates and broken records are removed.
TARGET_ITEMS = int(os.getenv("ANILIST_TARGET", "240"))
MIN_CLEAN_RECORDS = int(os.getenv("ANILIST_MIN_RECORDS", "200"))

# Browser behaviour
HEADLESS = os.getenv("ANILIST_HEADLESS", "true").lower() != "false"
CHROME_PATH = os.getenv("CHROME_PATH")  # optional: use an installed Chrome instead of Playwright's Chromium
PAGE_TIMEOUT_MS = int(os.getenv("ANILIST_TIMEOUT_MS", "30000"))
# AniList's own GraphQL API (which the website calls from the browser) is
# currently limited to 30 requests per minute per IP; going faster gives a
# 1-minute block and empty pages. 2.5-4 s per page keeps us under the limit.
DELAY_RANGE = (2.5, 4.0)  # pause between detail pages, seconds
MAX_SCROLLS = int(os.getenv("ANILIST_MAX_SCROLLS", "80"))
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
)
