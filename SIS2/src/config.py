"""
Central configuration for the pipeline.

Every value can be overridden with an environment variable (or a local `.env`
file, see `.env.example`). No personal paths or credentials are hard-coded:
all paths are built relative to the project root.
"""
from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

try:  # python-dotenv is optional: the pipeline also works with plain env vars
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    load_dotenv = None

# --------------------------------------------------------------------------- #
# Paths
# --------------------------------------------------------------------------- #
PROJECT_ROOT = Path(__file__).resolve().parent.parent

if load_dotenv is not None:
    load_dotenv(PROJECT_ROOT / ".env")

DATA_DIR = PROJECT_ROOT / "data"
KAFKA_DIR = DATA_DIR / "kafka"
VALIDATION_DIR = DATA_DIR / "validation"
PROCESSED_DIR = DATA_DIR / "processed"
FIGURES_DIR = PROJECT_ROOT / "figures"
REPORTS_DIR = PROJECT_ROOT / "outputs"
LOGS_DIR = PROJECT_ROOT / "logs"
SQL_DIR = PROJECT_ROOT / "sql"

# Stage 1 - raw data (never modified after collection)
RAW_JSON_PATH = DATA_DIR / "raw_artworks.json"
RAW_CSV_PATH = DATA_DIR / "raw_data.csv"
COLLECTION_META_PATH = DATA_DIR / "collection_metadata.json"

# Stage 2 - Kafka
PRODUCER_SUMMARY_PATH = KAFKA_DIR / "producer_summary.json"
CONSUMED_RECORDS_PATH = KAFKA_DIR / "consumed_records.json"
CONSUMER_SUMMARY_PATH = KAFKA_DIR / "consumer_summary.json"
CONSUMER_ERRORS_PATH = KAFKA_DIR / "consumer_errors.jsonl"

# Stage 3 - validation
VALID_RECORDS_PATH = VALIDATION_DIR / "valid_records.csv"
INVALID_RECORDS_PATH = VALIDATION_DIR / "invalid_records.csv"
VALIDATION_ERRORS_PATH = VALIDATION_DIR / "validation_errors.csv"
TEST_RECORDS_PATH = VALIDATION_DIR / "test_records.json"
VALIDATION_SUMMARY_PATH = VALIDATION_DIR / "validation_summary.json"

# Stage 4 - cleaning / transformation
CLEAN_CSV_PATH = PROCESSED_DIR / "artworks_clean.csv"
CLEANING_SUMMARY_PATH = PROCESSED_DIR / "cleaning_summary.json"

# Stage 5 - database
DB_PATH = Path(os.getenv("SQLITE_DB_PATH", DATA_DIR / "output.db"))
SCHEMA_SQL_PATH = SQL_DIR / "schema.sql"
VERIFY_SQL_PATH = SQL_DIR / "verification_queries.sql"

# --------------------------------------------------------------------------- #
# API settings (Art Institute of Chicago public API - no key required)
# --------------------------------------------------------------------------- #
API_BASE_URL = os.getenv("AIC_API_BASE_URL", "https://api.artic.edu/api/v1")
API_ENDPOINT = "/artworks/search"
# The museum asks API users to identify themselves with this header.
API_USER_AGENT = os.getenv("AIC_USER_AGENT", "KBTU-SIS2-data-pipeline (student project)")
API_ARTWORK_TYPE_ID = int(os.getenv("AIC_ARTWORK_TYPE_ID", "1"))  # 1 = Painting
API_PAGE_LIMIT = int(os.getenv("AIC_PAGE_LIMIT", "100"))  # API maximum is 100
# Records requested per era (stratum). 200 x 6 eras = up to 1,200 records.
API_RECORDS_PER_ERA = int(os.getenv("AIC_RECORDS_PER_ERA", "200"))
API_TIMEOUT_SEC = float(os.getenv("AIC_TIMEOUT_SEC", "30"))
API_DELAY_SEC = float(os.getenv("AIC_DELAY_SEC", "1.0"))  # museum asks for <= 1 request/second
API_MAX_RETRIES = int(os.getenv("AIC_MAX_RETRIES", "3"))
MIN_RECORDS = 200  # assignment requirement

# Stratified collection: one search query per historical era, so that every
# era is represented in the sample (otherwise the API would return mostly
# 19th-century works). Bounds are [start, end) on `date_start`.
ERA_STRATA = [
    ("Before 1500", None, 1500),
    ("1500-1699", 1500, 1700),
    ("1700-1799", 1700, 1800),
    ("1800-1899", 1800, 1900),
    ("1900-1945", 1900, 1946),
    ("1946-present", 1946, None),
]

# Only the fields we need are requested (smaller, faster responses).
API_FIELDS = [
    "id",
    "title",
    "main_reference_number",
    "artist_display",
    "artist_title",
    "date_start",
    "date_end",
    "date_display",
    "place_of_origin",
    "medium_display",
    "dimensions",
    "dimensions_detail",
    "artwork_type_title",
    "department_title",
    "department_id",
    "style_title",
    "classification_title",
    "is_public_domain",
    "is_on_view",
    "has_not_been_viewed_much",
    "colorfulness",
    "color",
    "fiscal_year",
    "credit_line",
    "image_id",
    "source_updated_at",
    "updated_at",
]

# --------------------------------------------------------------------------- #
# Kafka settings
# --------------------------------------------------------------------------- #
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "aic-artworks")
KAFKA_TOPIC_PARTITIONS = int(os.getenv("KAFKA_TOPIC_PARTITIONS", "3"))
KAFKA_TOPIC_REPLICATION = int(os.getenv("KAFKA_TOPIC_REPLICATION", "1"))
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "aic-artworks-consumer")
KAFKA_CONSUMER_IDLE_TIMEOUT_SEC = float(os.getenv("KAFKA_CONSUMER_IDLE_TIMEOUT_SEC", "20"))
KAFKA_CONSUMER_MAX_RUNTIME_SEC = float(os.getenv("KAFKA_CONSUMER_MAX_RUNTIME_SEC", "300"))
KAFKA_CONNECT_TIMEOUT_SEC = float(os.getenv("KAFKA_CONNECT_TIMEOUT_SEC", "10"))

# --------------------------------------------------------------------------- #
# Validation settings
# --------------------------------------------------------------------------- #
ALLOWED_ARTWORK_TYPES = ["Painting"]
INJECT_TEST_RECORDS = os.getenv("INJECT_TEST_RECORDS", "true").lower() == "true"


def ensure_directories() -> None:
    """Create every output folder used by the pipeline (safe to call many times)."""
    for folder in (
        DATA_DIR,
        KAFKA_DIR,
        VALIDATION_DIR,
        PROCESSED_DIR,
        FIGURES_DIR,
        REPORTS_DIR,
        LOGS_DIR,
    ):
        folder.mkdir(parents=True, exist_ok=True)


def get_logger(name: str) -> logging.Logger:
    """Return a logger that writes both to the console and to logs/pipeline.log."""
    ensure_directories()
    logger = logging.getLogger(name)
    if logger.handlers:  # already configured
        return logger
    logger.setLevel(logging.INFO)
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-7s | %(name)-10s | %(message)s", "%Y-%m-%d %H:%M:%S"
    )
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    file_handler = logging.FileHandler(LOGS_DIR / "pipeline.log", encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(console)
    logger.addHandler(file_handler)
    logger.propagate = False
    return logger
