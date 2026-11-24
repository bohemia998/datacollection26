-- Verification queries executed by `python -m src.loader --verify`
-- Each query starts with a "-- name:" line; results are saved to outputs/sql_verification.md

-- name: 1. Total number of stored paintings
SELECT COUNT(*) AS total_artworks FROM artworks;

-- name: 2. Duplicate check (must return no rows)
SELECT artwork_id, COUNT(*) AS copies
FROM artworks
GROUP BY artwork_id
HAVING COUNT(*) > 1;

-- name: 3. Required columns must not be NULL (all counts must be 0)
SELECT
    SUM(title IS NULL)            AS null_title,
    SUM(artist_title IS NULL)     AS null_artist,
    SUM(date_start IS NULL)       AS null_date_start,
    SUM(era IS NULL)              AS null_era,
    SUM(department_pk IS NULL)    AS null_department,
    SUM(updated_at IS NULL)       AS null_updated_at
FROM artworks;

-- name: 4. Value ranges in the database
SELECT
    MIN(date_start) AS min_year, MAX(date_start) AS max_year,
    ROUND(MIN(color_h), 1) AS min_hue, ROUND(MAX(color_h), 1) AS max_hue,
    ROUND(MIN(colorfulness), 2) AS min_colorfulness, ROUND(MAX(colorfulness), 2) AS max_colorfulness,
    ROUND(MIN(height_cm), 1) AS min_height_cm, ROUND(MAX(height_cm), 1) AS max_height_cm
FROM artworks;

-- name: 5. Paintings per era
SELECT era, COUNT(*) AS paintings,
       ROUND(AVG(colorfulness), 2) AS avg_colorfulness,
       ROUND(AVG(color_l), 1) AS avg_lightness
FROM artworks
GROUP BY era
ORDER BY MIN(date_start);

-- name: 6. Top 10 departments (JOIN with lookup table)
SELECT d.department_title, COUNT(*) AS paintings,
       ROUND(AVG(a.colorfulness), 2) AS avg_colorfulness
FROM artworks AS a
JOIN departments AS d ON d.department_pk = a.department_pk
GROUP BY d.department_title
ORDER BY paintings DESC
LIMIT 10;

-- name: 7. Most common colour family in every era
SELECT era, color_family, n
FROM (
    SELECT era, color_family, COUNT(*) AS n,
           ROW_NUMBER() OVER (PARTITION BY era ORDER BY COUNT(*) DESC) AS rnk,
           MIN(date_start) AS first_year
    FROM artworks
    WHERE color_family <> 'Unknown'
    GROUP BY era, color_family
)
WHERE rnk = 1
ORDER BY first_year;

-- name: 8. Five most colourful paintings
SELECT artwork_id, title, artist_title, date_start, ROUND(colorfulness, 2) AS colorfulness,
       color_family, hex_color
FROM artworks
ORDER BY colorfulness DESC
LIMIT 5;

-- name: 9. Orphan check: every painting has an existing department (must return no rows)
SELECT a.artwork_id
FROM artworks AS a
LEFT JOIN departments AS d ON d.department_pk = a.department_pk
WHERE d.department_pk IS NULL;

-- name: 10. History of loading runs (idempotency evidence)
SELECT load_run_id, executed_at, records_processed, inserted, updated, unchanged, rows_in_table
FROM load_runs
ORDER BY load_run_id DESC
LIMIT 6;
