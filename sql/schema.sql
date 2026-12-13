-- SQLite schema for the AniList pipeline.
-- Run directly:   sqlite3 data/output.db < sql/schema.sql
-- or via Python:  python -m src.loader --init-only

PRAGMA foreign_keys = ON;

-- One row per anime title.
CREATE TABLE IF NOT EXISTS anime (
    anilist_id     INTEGER PRIMARY KEY,          -- id from the URL /anime/<id>/
    title          TEXT    NOT NULL,             -- English title, or Romaji if none
    title_romaji   TEXT,
    title_native   TEXT,                         -- Japanese title
    format         TEXT    NOT NULL,             -- TV, MOVIE, OVA, ONA, TV_SHORT, SPECIAL, MUSIC, UNKNOWN
    episodes       INTEGER CHECK (episodes IS NULL OR episodes > 0),
    duration_min   INTEGER CHECK (duration_min IS NULL OR duration_min > 0),
    total_minutes  INTEGER,                      -- episodes x duration_min, NULL if unknown
    status         TEXT    NOT NULL,             -- FINISHED, RELEASING, NOT_YET_RELEASED ...
    is_finished    INTEGER,                      -- 1 if status is FINISHED, else 0
    start_date     TEXT,                         -- ISO 8601 YYYY-MM-DD
    end_date       TEXT,
    season         TEXT    CHECK (season IS NULL OR season IN ('WINTER','SPRING','SUMMER','FALL')),
    season_year    INTEGER,
    average_score  INTEGER CHECK (average_score IS NULL OR average_score BETWEEN 0 AND 100),
    mean_score     INTEGER CHECK (mean_score IS NULL OR mean_score BETWEEN 0 AND 100),
    popularity     INTEGER,                      -- number of users who added the title
    favorites      INTEGER,
    main_studio    TEXT,
    studios        TEXT,                         -- all studios, "; " separated
    source         TEXT,                         -- MANGA, ORIGINAL, LIGHT_NOVEL ...
    genres         TEXT,                         -- "; " separated copy for quick reading
    tags           TEXT,
    description    TEXT,
    url            TEXT    NOT NULL,
    scraped_at     TEXT    NOT NULL,             -- when the page was scraped (UTC)
    loaded_at      TEXT    NOT NULL              -- when the row was written to the DB (UTC)
);

-- Genres in normalized form (many-to-many) so we can count/filter by genre.
CREATE TABLE IF NOT EXISTS genres (
    genre_id  INTEGER PRIMARY KEY AUTOINCREMENT,
    name      TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS anime_genres (
    anilist_id INTEGER NOT NULL REFERENCES anime(anilist_id) ON DELETE CASCADE,
    genre_id   INTEGER NOT NULL REFERENCES genres(genre_id),
    PRIMARY KEY (anilist_id, genre_id)
);

-- Tags (Shounen, Time Skip, Gore ...) in the same many-to-many form as genres.
CREATE TABLE IF NOT EXISTS tags (
    tag_id  INTEGER PRIMARY KEY AUTOINCREMENT,
    name    TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS anime_tags (
    anilist_id INTEGER NOT NULL REFERENCES anime(anilist_id) ON DELETE CASCADE,
    tag_id     INTEGER NOT NULL REFERENCES tags(tag_id),
    PRIMARY KEY (anilist_id, tag_id)
);

-- Producers (companies behind the anime), many-to-many.
CREATE TABLE IF NOT EXISTS producers (
    producer_id INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS anime_producers (
    anilist_id  INTEGER NOT NULL REFERENCES anime(anilist_id) ON DELETE CASCADE,
    producer_id INTEGER NOT NULL REFERENCES producers(producer_id),
    PRIMARY KEY (anilist_id, producer_id)
);

-- Alternative titles (one row per synonym), useful for searching by any name.
CREATE TABLE IF NOT EXISTS anime_synonyms (
    anilist_id INTEGER NOT NULL REFERENCES anime(anilist_id) ON DELETE CASCADE,
    synonym    TEXT    NOT NULL,
    PRIMARY KEY (anilist_id, synonym)
);

-- One row per anime per day: how popularity and scores change over time.
-- The DAG runs daily, so this table grows by one snapshot per title per day.
CREATE TABLE IF NOT EXISTS anime_history (
    anilist_id     INTEGER NOT NULL REFERENCES anime(anilist_id) ON DELETE CASCADE,
    snapshot_date  TEXT    NOT NULL,             -- YYYY-MM-DD (UTC) of the load
    popularity     INTEGER,
    favorites      INTEGER,
    average_score  INTEGER,
    mean_score     INTEGER,
    PRIMARY KEY (anilist_id, snapshot_date)      -- one snapshot per title per day
);

-- One row per pipeline execution: proof of every load.
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    airflow_run_id TEXT,
    source_file    TEXT,
    rows_loaded    INTEGER NOT NULL,
    rows_inserted  INTEGER NOT NULL,
    rows_updated   INTEGER NOT NULL,
    finished_at    TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_anime_format      ON anime(format);
CREATE INDEX IF NOT EXISTS idx_anime_season_year ON anime(season_year);
CREATE INDEX IF NOT EXISTS idx_anime_score       ON anime(average_score);
