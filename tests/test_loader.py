"""Tests for src/loader.py using a temporary SQLite file."""
import sqlite3

from src import cleaner, loader
from tests.test_cleaner import make_record


def make_csv(tmp_path, records):
    df, _ = cleaner.clean(cleaner.flatten(records))
    path = tmp_path / "clean.csv"
    df.to_csv(path, index=False, encoding="utf-8")
    return path


def count(db, sql):
    conn = sqlite3.connect(db)
    try:
        return conn.execute(sql).fetchone()[0]
    finally:
        conn.close()


def test_load_fills_normalized_tables(tmp_path):
    db = tmp_path / "test.db"
    records = [
        make_record(1, Producers="Kodansha\nDentsu", Synonyms="AoT\nSnK"),
        make_record(2, Genres="Action", Producers="Kodansha"),
    ]
    loader.load(make_csv(tmp_path, records), db)
    assert count(db, "SELECT COUNT(*) FROM anime") == 2
    assert count(db, "SELECT COUNT(*) FROM genres") == 2            # Action, Drama
    assert count(db, "SELECT COUNT(*) FROM tags") == 2              # Shounen, Gore
    assert count(db, "SELECT COUNT(*) FROM anime_tags") == 4        # 2 tags x 2 anime
    assert count(db, "SELECT COUNT(*) FROM producers") == 2         # Kodansha is shared
    assert count(db, "SELECT COUNT(*) FROM anime_producers") == 3
    assert count(db, "SELECT COUNT(*) FROM anime_synonyms") == 2


def test_load_twice_makes_no_duplicates(tmp_path):
    db = tmp_path / "test.db"
    csv_path = make_csv(tmp_path, [make_record(1), make_record(2)])
    loader.load(csv_path, db)
    result = loader.load(csv_path, db)
    assert result == {"inserted": 0, "updated": 2, "total": 2}
    assert count(db, "SELECT COUNT(*) FROM anime_tags") == 4
    assert count(db, "SELECT COUNT(*) FROM anime_history") == 2     # one snapshot per title per day
    assert count(db, "SELECT COUNT(*) FROM pipeline_runs") == 2


def test_old_database_gets_new_columns(tmp_path):
    # Build a database with the old schema: the current schema without the two new columns.
    old_schema = "\n".join(
        line for line in loader.config.SCHEMA_PATH.read_text(encoding="utf-8").splitlines()
        if "total_minutes" not in line and "is_finished" not in line
    )
    db = tmp_path / "old.db"
    conn = sqlite3.connect(db)
    conn.executescript(old_schema)
    assert "total_minutes" not in {row[1] for row in conn.execute("PRAGMA table_info(anime)")}
    conn.close()

    loader.load(make_csv(tmp_path, [make_record(1)]), db)  # init_db adds the columns, then loads
    conn = loader.connect(db)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(anime)")}
    total = conn.execute("SELECT total_minutes FROM anime").fetchone()[0]
    conn.close()
    assert {"total_minutes", "is_finished"} <= columns
    assert total == 576


def test_validate_passes_on_good_data(tmp_path):
    db = tmp_path / "test.db"
    loader.load(make_csv(tmp_path, [make_record(1), make_record(2)]), db)
    assert loader.validate(db, min_rows=2) == 2
