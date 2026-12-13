"""Step 3 - loading into SQLite.

* Creates the tables from sql/schema.sql (safe to run many times:
  CREATE TABLE IF NOT EXISTS).
* Upserts every anime: new ids are inserted, existing ids are updated with
  fresh numbers (popularity and scores change every day). So the daily DAG
  never creates duplicates.
* Rebuilds the genre, tag and producer links and the synonyms for each anime.
* Saves a daily snapshot of popularity and scores in anime_history
  (one row per title per day), so we can see how the numbers change.
* Writes one row to pipeline_runs as a record of the load.
Everything happens in one transaction: either the whole file is loaded or
nothing changes.
"""
import argparse
import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src import config

log = logging.getLogger(__name__)

ANIME_COLUMNS = [
    "anilist_id", "title", "title_romaji", "title_native", "format", "episodes",
    "duration_min", "total_minutes", "status", "is_finished", "start_date", "end_date",
    "season", "season_year", "average_score", "mean_score", "popularity", "favorites",
    "main_studio", "studios", "source", "genres", "tags", "description", "url",
    "scraped_at", "loaded_at",
]

# Columns that older databases do not have yet: init_db adds them with ALTER TABLE.
ADDED_COLUMNS = {"total_minutes": "INTEGER", "is_finished": "INTEGER"}

# Many-to-many lists stored as "a; b; c" in the CSV: (csv column, lookup table, link table, id column)
LINKED_LISTS = [
    ("genres", "genres", "anime_genres", "genre_id"),
    ("tags", "tags", "anime_tags", "tag_id"),
    ("producers", "producers", "anime_producers", "producer_id"),
]

UPSERT_SQL = f"""
INSERT INTO anime ({", ".join(ANIME_COLUMNS)})
VALUES ({", ".join("?" for _ in ANIME_COLUMNS)})
ON CONFLICT(anilist_id) DO UPDATE SET
    {", ".join(f"{c} = excluded.{c}" for c in ANIME_COLUMNS if c != "anilist_id")}
"""


def connect(db_path=config.DB_PATH):
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db(conn, schema_path=config.SCHEMA_PATH):
    conn.executescript(Path(schema_path).read_text(encoding="utf-8"))
    # Databases created by an older version of the schema miss some columns.
    have = {row[1] for row in conn.execute("PRAGMA table_info(anime)")}
    for column, sql_type in ADDED_COLUMNS.items():
        if column not in have:
            conn.execute(f"ALTER TABLE anime ADD COLUMN {column} {sql_type}")
            log.info("Added column anime.%s to an existing database", column)
    log.info("Schema applied from %s", schema_path)


def split_names(value):
    """'Action; Drama' becomes ['Action', 'Drama']. Empty or NaN gives []."""
    if value is None or pd.isna(value):
        return []
    return [x.strip() for x in str(value).split(";") if x.strip()]


def link_names(conn, anilist_id, names, lookup, link, id_col):
    """Rebuild the many-to-many links of one anime (genres, tags or producers)."""
    conn.execute(f"DELETE FROM {link} WHERE anilist_id = ?", (anilist_id,))
    for name in names:
        conn.execute(f"INSERT OR IGNORE INTO {lookup}(name) VALUES (?)", (name,))
        conn.execute(
            f"INSERT OR IGNORE INTO {link}(anilist_id, {id_col}) "
            f"SELECT ?, {id_col} FROM {lookup} WHERE name = ?",
            (anilist_id, name),
        )


def _python_value(value):
    """Turn pandas NA/NaN into None (stored as NULL) and numpy numbers into Python numbers."""
    if pd.isna(value):
        return None
    return value.item() if hasattr(value, "item") else value


def load(csv_path, db_path=config.DB_PATH, airflow_run_id=None):
    df = pd.read_csv(csv_path, dtype={"anilist_id": "Int64"})
    log.info("Read %d clean rows from %s", len(df), csv_path)
    loaded_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    df["loaded_at"] = loaded_at
    for column in ANIME_COLUMNS + ["producers", "synonyms"]:  # CSV from an older run may lack some
        if column not in df:
            df[column] = None

    conn = connect(db_path)
    try:
        init_db(conn)
        with conn:  # one transaction
            existing = {row[0] for row in conn.execute("SELECT anilist_id FROM anime")}
            rows = [
                tuple(_python_value(v) for v in rec)
                for rec in df[ANIME_COLUMNS].itertuples(index=False, name=None)
            ]
            conn.executemany(UPSERT_SQL, rows)
            inserted = sum(1 for r in rows if r[0] not in existing)
            updated = len(rows) - inserted

            # many-to-many lists (genres, tags, producers) and synonyms
            for rec in df.itertuples(index=False):
                anilist_id = int(rec.anilist_id)
                for csv_col, lookup, link, id_col in LINKED_LISTS:
                    link_names(conn, anilist_id, split_names(getattr(rec, csv_col)),
                               lookup, link, id_col)
                conn.execute("DELETE FROM anime_synonyms WHERE anilist_id = ?", (anilist_id,))
                conn.executemany(
                    "INSERT OR IGNORE INTO anime_synonyms(anilist_id, synonym) VALUES (?, ?)",
                    [(anilist_id, name) for name in split_names(rec.synonyms)],
                )

            # daily snapshot: re-running on the same day replaces that day's row
            snapshot_date = loaded_at[:10]
            history = [
                (int(r.anilist_id), snapshot_date, _python_value(r.popularity),
                 _python_value(r.favorites), _python_value(r.average_score),
                 _python_value(r.mean_score))
                for r in df.itertuples(index=False)
            ]
            conn.executemany(
                "INSERT OR REPLACE INTO anime_history(anilist_id, snapshot_date, popularity, "
                "favorites, average_score, mean_score) VALUES (?, ?, ?, ?, ?, ?)",
                history,
            )

            conn.execute(
                "INSERT INTO pipeline_runs(airflow_run_id, source_file, rows_loaded, "
                "rows_inserted, rows_updated, finished_at) VALUES (?, ?, ?, ?, ?, ?)",
                (airflow_run_id, str(csv_path), len(rows), inserted, updated,
                 datetime.now(timezone.utc).isoformat(timespec="seconds")),
            )
        total = conn.execute("SELECT COUNT(*) FROM anime").fetchone()[0]
    finally:
        conn.close()

    log.info("Load finished: %d inserted, %d updated, table anime now has %d rows",
             inserted, updated, total)
    return {"inserted": inserted, "updated": updated, "total": total}


def validate(db_path=config.DB_PATH, min_rows=config.MIN_CLEAN_RECORDS):
    """Check the database after loading and log a short summary."""
    conn = connect(db_path)
    try:
        total = conn.execute("SELECT COUNT(*) FROM anime").fetchone()[0]
        dup = conn.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT anilist_id) FROM anime").fetchone()[0]
        no_title = conn.execute(
            "SELECT COUNT(*) FROM anime WHERE title IS NULL OR title = ''").fetchone()[0]
        by_format = conn.execute(
            "SELECT format, COUNT(*) FROM anime GROUP BY format ORDER BY 2 DESC").fetchall()
        top = conn.execute(
            "SELECT title, average_score, popularity FROM anime "
            "ORDER BY popularity DESC LIMIT 5").fetchall()
        genres = conn.execute(
            "SELECT g.name, COUNT(*) FROM anime_genres ag JOIN genres g USING(genre_id) "
            "GROUP BY g.name ORDER BY 2 DESC LIMIT 5").fetchall()
        tags = conn.execute(
            "SELECT t.name, COUNT(*) FROM anime_tags at JOIN tags t USING(tag_id) "
            "GROUP BY t.name ORDER BY 2 DESC LIMIT 5").fetchall()
        last_run = conn.execute(
            "SELECT * FROM pipeline_runs ORDER BY run_id DESC LIMIT 1").fetchone()
        snapshots = conn.execute(
            "SELECT snapshot_date, COUNT(*) FROM anime_history "
            "GROUP BY snapshot_date ORDER BY snapshot_date").fetchall()
        growth = []
        if len(snapshots) >= 2:  # compare the last two days
            prev_day, last_day = snapshots[-2][0], snapshots[-1][0]
            growth = conn.execute(
                "SELECT a.title, h2.popularity - h1.popularity AS gained "
                "FROM anime_history h1 "
                "JOIN anime_history h2 ON h2.anilist_id = h1.anilist_id AND h2.snapshot_date = ? "
                "JOIN anime a ON a.anilist_id = h1.anilist_id "
                "WHERE h1.snapshot_date = ? ORDER BY gained DESC LIMIT 5",
                (last_day, prev_day)).fetchall()
    finally:
        conn.close()

    log.info("VALIDATION | rows in anime: %d | duplicate ids: %d | empty titles: %d",
             total, dup, no_title)
    log.info("VALIDATION | rows per format: %s", by_format)
    log.info("VALIDATION | top-5 by popularity: %s", top)
    log.info("VALIDATION | top-5 genres: %s", genres)
    log.info("VALIDATION | top-5 tags: %s", tags)
    log.info("VALIDATION | last pipeline_runs row: %s", last_run)
    log.info("VALIDATION | history snapshots (date, titles): %s", snapshots)
    if growth:
        log.info("VALIDATION | top-5 popularity growth since the previous day: %s", growth)

    if total < min_rows or dup or no_title:
        raise ValueError(f"Validation failed: rows={total}, duplicates={dup}, empty titles={no_title}")
    log.info("VALIDATION PASSED")
    return total


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Load clean AniList CSV into SQLite")
    parser.add_argument("--input", default=str(config.PROCESSED_DIR / "anime_clean.csv"))
    parser.add_argument("--db", default=str(config.DB_PATH))
    parser.add_argument("--init-only", action="store_true", help="only create the tables")
    args = parser.parse_args()
    if args.init_only:
        c = connect(args.db)
        init_db(c)
        c.close()
    else:
        load(args.input, args.db)
        validate(args.db)
