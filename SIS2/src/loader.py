"""
Stage 5 - Storage in SQLite3 (idempotent loading).

* The schema is created from sql/schema.sql (CREATE TABLE IF NOT EXISTS).
* `artwork_id` is the PRIMARY KEY, so the same painting can never be stored twice.
* Records are written with an UPSERT:

      INSERT INTO artworks (...) VALUES (...)
      ON CONFLICT(artwork_id) DO UPDATE SET ...
      WHERE artworks.record_hash <> excluded.record_hash;

  - new artwork            -> inserted
  - same artwork, changed  -> updated (only if the content hash differs)
  - same artwork, same data-> nothing happens (row stays byte-for-byte identical)

So running the loader twice with the same dataset does not create duplicates
and does not change stored data (idempotency). `run_idempotency_test()`
proves this by loading twice and comparing row counts and a checksum of the
whole table.

Run on its own:
    python -m src.loader                 # load data/processed/artworks_clean.csv
    python -m src.loader --idempotency   # load twice and compare
    python -m src.loader --verify        # run sql/verification_queries.sql
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
from contextlib import closing
from typing import Any

import pandas as pd

from src import config
from src.cleaner import TEXT_COLUMNS
from src.utils import save_json, utc_now_iso

logger = config.get_logger("loader")

# columns of the `artworks` table that come from the cleaned dataset
DATA_COLUMNS = [
    "artwork_id", "title", "main_reference_number", "artist_title", "artist_nationality",
    "artist_birth_year", "artist_death_year", "date_start", "date_end", "date_display",
    "year_mid", "era", "century", "artwork_age_years", "dating_span_years",
    "artist_age_at_creation", "place_of_origin", "medium_display", "medium_category",
    "style_title", "classification_title", "department_pk", "is_public_domain", "is_on_view",
    "height_cm", "width_cm", "size_source", "area_cm2", "log10_area", "aspect_ratio",
    "orientation", "size_category", "colorfulness", "colorfulness_imputed", "colorfulness_z",
    "is_colorful", "color_h", "color_s", "color_l", "color_family", "color_temperature",
    "hex_color", "image_id", "fiscal_year", "source_updated_at", "updated_at", "collection_era",
]
BOOL_COLUMNS = ["is_public_domain", "is_on_view", "colorfulness_imputed", "is_colorful"]
INT_COLUMNS = ["artwork_id", "artist_birth_year", "artist_death_year", "date_start", "date_end",
               "year_mid", "century", "artwork_age_years", "dating_span_years",
               "artist_age_at_creation", "fiscal_year"]


def read_clean_csv() -> pd.DataFrame:
    """Read the cleaned dataset; text columns stay text (no '1887.10' -> 1887.1)."""
    return pd.read_csv(config.CLEAN_CSV_PATH, dtype={c: str for c in TEXT_COLUMNS})


def connect() -> sqlite3.Connection:
    config.DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(config.DB_PATH)
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def create_schema(connection: sqlite3.Connection) -> None:
    connection.executescript(config.SCHEMA_SQL_PATH.read_text(encoding="utf-8"))


def _to_python(value: Any) -> Any:
    """pandas/numpy values -> plain Python values that sqlite3 understands."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def prepare_records(df: pd.DataFrame, department_keys: dict[str, int]) -> list[dict[str, Any]]:
    """Convert the cleaned DataFrame to a list of row dicts ready for SQLite."""
    frame = df.copy()
    frame["department_pk"] = frame["department_title"].map(department_keys)
    for column in BOOL_COLUMNS:
        frame[column] = frame[column].map(
            lambda v: None if pd.isna(v) else int(str(v).lower() in ("true", "1"))
        )
    for column in INT_COLUMNS:
        frame[column] = pd.to_numeric(frame[column], errors="coerce").astype("Int64")
    for column in ("updated_at", "source_updated_at"):
        parsed = pd.to_datetime(frame[column], errors="coerce", utc=True, format="ISO8601")
        frame[column] = parsed.dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    frame["era"] = frame["era"].astype(str)

    records = []
    for row in frame[DATA_COLUMNS].to_dict(orient="records"):
        clean_row = {key: _to_python(value) for key, value in row.items()}
        payload = json.dumps(clean_row, sort_keys=True, ensure_ascii=False, default=str)
        clean_row["record_hash"] = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        records.append(clean_row)
    return records


def upsert_departments(connection: sqlite3.Connection, df: pd.DataFrame) -> dict[str, int]:
    departments = (df[["department_title", "department_id"]]
                   .drop_duplicates(subset="department_title")
                   .itertuples(index=False))
    connection.executemany(
        "INSERT OR IGNORE INTO departments (department_title, department_code) VALUES (?, ?)",
        [(title, code if isinstance(code, str) else None) for title, code in departments],
    )
    return dict(connection.execute("SELECT department_title, department_pk FROM departments"))


def table_checksum(connection: sqlite3.Connection) -> str:
    """SHA-256 over every row of `artworks` (ordered by id) -> detects ANY change."""
    digest = hashlib.sha256()
    for row in connection.execute("SELECT * FROM artworks ORDER BY artwork_id"):
        digest.update(repr(row).encode("utf-8"))
    return digest.hexdigest()


def load(df: pd.DataFrame | None = None) -> dict[str, Any]:
    """Load the cleaned dataset into SQLite. Returns counts of inserted/updated/unchanged."""
    config.ensure_directories()
    if df is None:
        df = read_clean_csv()
    now = utc_now_iso()

    with closing(connect()) as connection:
        try:
            create_schema(connection)
            with connection:  # one transaction: everything or nothing
                department_keys = upsert_departments(connection, df)
                records = prepare_records(df, department_keys)
                existing = dict(connection.execute("SELECT artwork_id, record_hash FROM artworks"))
                inserted = sum(1 for r in records if r["artwork_id"] not in existing)
                updated = sum(1 for r in records if r["artwork_id"] in existing
                              and existing[r["artwork_id"]] != r["record_hash"])
                unchanged = len(records) - inserted - updated

                columns = DATA_COLUMNS + ["record_hash"]
                placeholders = ", ".join(f":{c}" for c in columns)
                update_set = ", ".join(f"{c} = excluded.{c}" for c in columns if c != "artwork_id")
                sql = (
                    f"INSERT INTO artworks ({', '.join(columns)}, loaded_at, last_modified_at) "
                    f"VALUES ({placeholders}, :now, :now) "
                    f"ON CONFLICT(artwork_id) DO UPDATE SET {update_set}, "
                    f"last_modified_at = excluded.last_modified_at "
                    f"WHERE artworks.record_hash <> excluded.record_hash"
                )
                connection.executemany(sql, [{**r, "now": now} for r in records])

                rows_in_table = connection.execute("SELECT COUNT(*) FROM artworks").fetchone()[0]
                connection.execute(
                    "INSERT INTO load_runs (executed_at, records_processed, inserted, updated, "
                    "unchanged, rows_in_table) VALUES (?, ?, ?, ?, ?, ?)",
                    (now, len(records), inserted, updated, unchanged, rows_in_table),
                )
            checksum = table_checksum(connection)
        except sqlite3.Error as exc:
            logger.error("Database error, transaction rolled back: %s", exc)
            raise

    result = {
        "executed_at": now,
        "database": config.DB_PATH.name,
        "records_processed": len(records),
        "inserted": inserted,
        "updated": updated,
        "unchanged": unchanged,
        "rows_in_table": rows_in_table,
        "table_checksum": checksum,
    }
    logger.info("LOAD DONE: processed=%d inserted=%d updated=%d unchanged=%d rows_in_table=%d",
                len(records), inserted, updated, unchanged, rows_in_table)
    return result


def run_idempotency_test(df: pd.DataFrame | None = None) -> dict[str, Any]:
    """Execute the loading stage twice with the same dataset and compare the results."""
    if df is None:
        df = read_clean_csv()
    logger.info("Idempotency test: loading the same dataset twice")
    first = load(df)
    second = load(df)
    passed = (
        first["rows_in_table"] == second["rows_in_table"]
        and first["table_checksum"] == second["table_checksum"]
        and second["inserted"] == 0
        and second["updated"] == 0
    )
    result = {
        "first_load": first,
        "second_load": second,
        "row_count_unchanged": first["rows_in_table"] == second["rows_in_table"],
        "checksum_unchanged": first["table_checksum"] == second["table_checksum"],
        "passed": passed,
    }
    save_json(result, config.REPORTS_DIR / "idempotency_test.json")
    logger.info("IDEMPOTENCY TEST %s: rows %d -> %d, checksum %s",
                "PASSED" if passed else "FAILED", first["rows_in_table"],
                second["rows_in_table"], "unchanged" if result["checksum_unchanged"] else "CHANGED")
    return result


def parse_named_queries(sql_text: str) -> list[tuple[str, str]]:
    """Split the verification file into (name, query) pairs using '-- name:' markers."""
    parts = re.split(r"^--\s*name:\s*(.+)$", sql_text, flags=re.M)
    return [(parts[i].strip(), parts[i + 1].strip().rstrip(";"))
            for i in range(1, len(parts) - 1, 2)]


def run_verification_queries() -> list[dict[str, Any]]:
    """Execute sql/verification_queries.sql and save the results as Markdown."""
    queries = parse_named_queries(config.VERIFY_SQL_PATH.read_text(encoding="utf-8"))
    results = []
    lines = ["# SQL verification results", "", f"Database: `{config.DB_PATH.name}`  ",
             f"Executed: {utc_now_iso()}", ""]
    with closing(connect()) as connection:
        for name, query in queries:
            frame = pd.read_sql_query(query, connection)
            results.append({"name": name, "query": query, "rows": frame.to_dict(orient="records")})
            lines += [f"## {name}", "", "```sql", query + ";", "```", "",
                      frame.to_markdown(index=False) if len(frame) else "_(no rows)_", ""]
            logger.info("SQL check '%s' -> %d row(s)", name, len(frame))
        integrity = connection.execute("PRAGMA integrity_check").fetchone()[0]
        fk_problems = connection.execute("PRAGMA foreign_key_check").fetchall()
    lines += ["## PRAGMA checks", "", f"- integrity_check: **{integrity}**",
              f"- foreign_key_check problems: **{len(fk_problems)}**", ""]
    (config.REPORTS_DIR / "sql_verification.md").write_text("\n".join(lines), encoding="utf-8")
    save_json(results, config.REPORTS_DIR / "sql_verification.json")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Load cleaned data into SQLite")
    parser.add_argument("--idempotency", action="store_true", help="load twice and compare")
    parser.add_argument("--verify", action="store_true", help="run SQL verification queries")
    args = parser.parse_args()
    if args.verify:
        run_verification_queries()
    elif args.idempotency:
        run_idempotency_test()
    else:
        load()


if __name__ == "__main__":
    main()
