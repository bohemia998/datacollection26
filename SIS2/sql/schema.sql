-- SQLite3 schema for the AIC paintings pipeline
-- Executed by src/loader.py (CREATE ... IF NOT EXISTS -> safe to run many times)

PRAGMA foreign_keys = ON;

-- Lookup table: museum departments (one row per department)
CREATE TABLE IF NOT EXISTS departments (
    department_pk     INTEGER PRIMARY KEY AUTOINCREMENT,
    department_code   TEXT UNIQUE,              -- AIC department id, e.g. 'PC-10'
    department_title  TEXT NOT NULL UNIQUE      -- natural key used for de-duplication
);

-- Main fact table: one row per painting (artwork_id from the API = primary key)
CREATE TABLE IF NOT EXISTS artworks (
    artwork_id              INTEGER PRIMARY KEY,               -- AIC id, prevents duplicates
    title                   TEXT    NOT NULL,
    main_reference_number   TEXT,
    artist_title            TEXT    NOT NULL,
    artist_nationality      TEXT,
    artist_birth_year       INTEGER,
    artist_death_year       INTEGER,
    date_start              INTEGER NOT NULL,
    date_end                INTEGER NOT NULL CHECK (date_end >= date_start),
    date_display            TEXT,
    year_mid                INTEGER,
    era                     TEXT    NOT NULL,
    century                 INTEGER,
    artwork_age_years       INTEGER,
    dating_span_years       INTEGER,
    artist_age_at_creation  INTEGER,
    place_of_origin         TEXT,
    medium_display          TEXT,
    medium_category         TEXT,
    style_title             TEXT,
    classification_title    TEXT,
    department_pk           INTEGER NOT NULL REFERENCES departments(department_pk),
    is_public_domain        INTEGER NOT NULL CHECK (is_public_domain IN (0, 1)),
    is_on_view              INTEGER CHECK (is_on_view IN (0, 1)),
    height_cm               REAL    CHECK (height_cm IS NULL OR height_cm > 0),
    width_cm                REAL    CHECK (width_cm IS NULL OR width_cm > 0),
    size_source             TEXT,
    area_cm2                REAL,
    log10_area              REAL,
    aspect_ratio            REAL,
    orientation             TEXT,
    size_category           TEXT,
    colorfulness            REAL    CHECK (colorfulness >= 0),
    colorfulness_imputed    INTEGER NOT NULL CHECK (colorfulness_imputed IN (0, 1)),
    colorfulness_z          REAL,
    is_colorful             INTEGER CHECK (is_colorful IN (0, 1)),
    color_h                 REAL    CHECK (color_h IS NULL OR color_h BETWEEN 0 AND 360),
    color_s                 REAL    CHECK (color_s IS NULL OR color_s BETWEEN 0 AND 100),
    color_l                 REAL    CHECK (color_l IS NULL OR color_l BETWEEN 0 AND 100),
    color_family            TEXT    NOT NULL,
    color_temperature       TEXT    NOT NULL,
    hex_color               TEXT,
    image_id                TEXT,
    fiscal_year             INTEGER,
    source_updated_at       TEXT,                              -- ISO-8601 UTC
    updated_at              TEXT    NOT NULL,                  -- ISO-8601 UTC
    collection_era          TEXT,
    record_hash             TEXT    NOT NULL,                  -- SHA-256 of the business columns
    loaded_at               TEXT    NOT NULL,                  -- first insert time
    last_modified_at        TEXT    NOT NULL                   -- last time the row really changed
);

CREATE INDEX IF NOT EXISTS idx_artworks_era        ON artworks(era);
CREATE INDEX IF NOT EXISTS idx_artworks_department ON artworks(department_pk);
CREATE INDEX IF NOT EXISTS idx_artworks_color      ON artworks(color_family);

-- Audit table: one row per execution of the loading stage
CREATE TABLE IF NOT EXISTS load_runs (
    load_run_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    executed_at        TEXT    NOT NULL,
    records_processed  INTEGER NOT NULL,
    inserted           INTEGER NOT NULL,
    updated            INTEGER NOT NULL,
    unchanged          INTEGER NOT NULL,
    rows_in_table      INTEGER NOT NULL
);
