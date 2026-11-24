# SQL verification results

Database: `output.db`  
Executed: 2026-11-24T15:14:39+00:00

## 1. Total number of stored paintings

```sql
SELECT COUNT(*) AS total_artworks FROM artworks;
```

|   total_artworks |
|-----------------:|
|             1192 |

## 2. Duplicate check (must return no rows)

```sql
SELECT artwork_id, COUNT(*) AS copies
FROM artworks
GROUP BY artwork_id
HAVING COUNT(*) > 1;
```

_(no rows)_

## 3. Required columns must not be NULL (all counts must be 0)

```sql
SELECT
    SUM(title IS NULL)            AS null_title,
    SUM(artist_title IS NULL)     AS null_artist,
    SUM(date_start IS NULL)       AS null_date_start,
    SUM(era IS NULL)              AS null_era,
    SUM(department_pk IS NULL)    AS null_department,
    SUM(updated_at IS NULL)       AS null_updated_at
FROM artworks;
```

|   null_title |   null_artist |   null_date_start |   null_era |   null_department |   null_updated_at |
|-------------:|--------------:|------------------:|-----------:|------------------:|------------------:|
|            0 |             0 |                 0 |          0 |                 0 |                 0 |

## 4. Value ranges in the database

```sql
SELECT
    MIN(date_start) AS min_year, MAX(date_start) AS max_year,
    ROUND(MIN(color_h), 1) AS min_hue, ROUND(MAX(color_h), 1) AS max_hue,
    ROUND(MIN(colorfulness), 2) AS min_colorfulness, ROUND(MAX(colorfulness), 2) AS max_colorfulness,
    ROUND(MIN(height_cm), 1) AS min_height_cm, ROUND(MAX(height_cm), 1) AS max_height_cm
FROM artworks;
```

|   min_year |   max_year |   min_hue |   max_hue |   min_colorfulness |   max_colorfulness |   min_height_cm |   max_height_cm |
|-----------:|-----------:|----------:|----------:|-------------------:|-------------------:|----------------:|----------------:|
|      -1295 |       1990 |         0 |       359 |                  0 |              124.8 |               6 |             448 |

## 5. Paintings per era

```sql
SELECT era, COUNT(*) AS paintings,
       ROUND(AVG(colorfulness), 2) AS avg_colorfulness,
       ROUND(AVG(color_l), 1) AS avg_lightness
FROM artworks
GROUP BY era
ORDER BY MIN(date_start);
```

| era          |   paintings |   avg_colorfulness |   avg_lightness |
|:-------------|------------:|-------------------:|----------------:|
| Before 1500  |         199 |              32.2  |            50.4 |
| 1500-1699    |         200 |              22.43 |            49.7 |
| 1700-1799    |         200 |              22.59 |            50.7 |
| 1800-1899    |         200 |              21.26 |            47.7 |
| 1900-1945    |         194 |              26.43 |            47.7 |
| 1946-present |         199 |              26.41 |            48.2 |

## 6. Top 10 departments (JOIN with lookup table)

```sql
SELECT d.department_title, COUNT(*) AS paintings,
       ROUND(AVG(a.colorfulness), 2) AS avg_colorfulness
FROM artworks AS a
JOIN departments AS d ON d.department_pk = a.department_pk
GROUP BY d.department_title
ORDER BY paintings DESC
LIMIT 10;
```

| department_title                 |   paintings |   avg_colorfulness |
|:---------------------------------|------------:|-------------------:|
| Painting and Sculpture of Europe |         492 |              25.89 |
| Arts of Asia                     |         296 |              21.97 |
| Contemporary Art                 |         162 |              28.86 |
| Arts of the Americas             |         140 |              24.49 |
| Modern Art                       |         100 |              26.83 |
| Arts of Africa                   |           2 |               8.22 |

## 7. Most common colour family in every era

```sql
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
```

| era          | color_family   |   n |
|:-------------|:---------------|----:|
| Before 1500  | Orange         |  90 |
| 1500-1699    | Orange         |  69 |
| 1700-1799    | Orange         |  65 |
| 1800-1899    | Orange         |  72 |
| 1900-1945    | Orange         |  51 |
| 1946-present | Neutral        |  46 |

## 8. Five most colourful paintings

```sql
SELECT artwork_id, title, artist_title, date_start, ROUND(colorfulness, 2) AS colorfulness,
       color_family, hex_color
FROM artworks
ORDER BY colorfulness DESC
LIMIT 5;
```

|   artwork_id | title                            | artist_title                     |   date_start |   colorfulness | color_family   | hex_color   |
|-------------:|:---------------------------------|:---------------------------------|-------------:|---------------:|:---------------|:------------|
|        24687 | Yellow Hickory Leaves with Daisy | Georgia O'Keeffe                 |         1928 |         124.8  | Yellow         | #e5ba10     |
|        60182 | Krishna and Radha                | India Jammu and Kashmir, Basohli |         1740 |         102.91 | Yellow         | #dfb220     |
|        15156 | The Golden Wall                  | Hans Hofmann                     |         1961 |          96.09 | Orange         | #cd5b0e     |
|        15154 | Primeval                         | Adolph Gottlieb                  |         1962 |          95.41 | Red            | #9a0910     |
|        60281 | Homage to the Square: Promise    | Josef Albers                     |         1967 |          92.6  | Yellow         | #fde42b     |

## 9. Orphan check: every painting has an existing department (must return no rows)

```sql
SELECT a.artwork_id
FROM artworks AS a
LEFT JOIN departments AS d ON d.department_pk = a.department_pk
WHERE d.department_pk IS NULL;
```

_(no rows)_

## 10. History of loading runs (idempotency evidence)

```sql
SELECT load_run_id, executed_at, records_processed, inserted, updated, unchanged, rows_in_table
FROM load_runs
ORDER BY load_run_id DESC
LIMIT 6;
```

|   load_run_id | executed_at               |   records_processed |   inserted |   updated |   unchanged |   rows_in_table |
|--------------:|:--------------------------|--------------------:|-----------:|----------:|------------:|----------------:|
|             6 | 2026-11-24T15:14:39+00:00 |                1192 |          0 |         0 |        1192 |            1192 |
|             5 | 2026-11-24T15:14:39+00:00 |                1192 |          0 |         0 |        1192 |            1192 |
|             4 | 2026-11-24T15:04:07+00:00 |                1192 |          0 |         0 |        1192 |            1192 |
|             3 | 2026-11-24T15:04:07+00:00 |                1192 |          0 |         0 |        1192 |            1192 |
|             2 | 2026-11-24T14:44:45+00:00 |                1192 |          0 |         0 |        1192 |            1192 |
|             1 | 2026-11-24T14:44:45+00:00 |                1192 |       1192 |         0 |           0 |            1192 |

## PRAGMA checks

- integrity_check: **ok**
- foreign_key_check problems: **0**
