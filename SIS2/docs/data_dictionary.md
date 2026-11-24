# Data dictionary

Source: Art Institute of Chicago Public API – `GET /api/v1/artworks/search`
(field documentation: <https://api.artic.edu/docs/#fields>). One record = one painting.

Type legend: **N** = numerical, **C** = categorical, **D** = date/time, **T** = free text, **B** = boolean, **ID** = identifier.

## 1. Raw fields requested from the API (`data/raw_artworks.json`, `data/raw_data.csv`)

| Field | JSON type | Kind | Description | Example |
|---|---|---|---|---|
| `id` | integer | ID | unique artwork identifier in the museum | `27992` |
| `title` | string | T | title of the artwork | `A Sunday on La Grande Jatte - 1884` |
| `main_reference_number` | string | ID | museum accession number | `1926.224` |
| `artist_display` | string | T | artist with nationality and life years | `Georges Seurat (French, 1859–1891)` |
| `artist_title` | string | C | artist name | `Georges Seurat` |
| `date_start` | integer | N / D | year the work was started | `1884` |
| `date_end` | integer | N / D | year the work was finished | `1886` |
| `date_display` | string | T | date as displayed in the museum | `1884–86` |
| `place_of_origin` | string | C | country / region where it was made | `France` |
| `medium_display` | string | T | materials | `Oil on canvas` |
| `dimensions` | string | T | dimensions as text | `207.5 × 308.1 cm (81 3/4 × 121 1/4 in.)` |
| `dimensions_detail` | array of objects | N | measurements in cm: `height`, `width`, `depth`, `diameter` | `[{"height": 207, "width": 308}]` |
| `artwork_type_title` | string | C | type of object (filtered to `Painting`) | `Painting` |
| `department_title` | string | C | curatorial department | `Painting and Sculpture of Europe` |
| `department_id` | string | ID | department code | `PC-10` |
| `style_title` | string | C | art style (often empty) | `Post-Impressionism` |
| `classification_title` | string | C | main classification | `painting` |
| `is_public_domain` | boolean | B | image is in the public domain | `true` |
| `is_on_view` | boolean | B | currently exhibited in a gallery | `true` |
| `has_not_been_viewed_much` | boolean | B | rarely viewed on the website | `false` |
| `colorfulness` | number | N | colourfulness score from AIC image analysis | `24.8` |
| `color` | object | N | dominant colour of the image: `h` hue 0–360, `s` saturation 0–100, `l` lightness 0–100, `percentage`, `population` | `{"h": 38, "s": 26, "l": 41, ...}` |
| `fiscal_year` | integer | N / D | fiscal year of acquisition | `1926` |
| `credit_line` | string | T | how the museum acquired it | `Helen Birch Bartlett Memorial Collection` |
| `image_id` | string | ID | IIIF image identifier | `2d484387-2509-5e8e-2c43-22f9981972eb` |
| `source_updated_at` | string (ISO-8601) | D | last update in the museum's internal system | `2026-08-05T16:33:53-05:00` |
| `updated_at` | string (ISO-8601) | D | last update in the API | `2026-10-01T21:34:13-05:00` |
| `_collection_era` | string | C | *added by api_client.py*: era query that returned the record | `1800-1899` |
| `_kafka` | object | – | *added by consumer.py*: partition, offset, key, run_id (removed before cleaning) | `{"partition": 1, "offset": 57}` |

## 2. Validated table (`data/validation/valid_records.csv`)

Same information as above, flattened: `id -> artwork_id`, `color.h/s/l/percentage -> color_h, color_s, color_l, color_percentage`,
`dimensions_detail[0].height/width -> height_cm, width_cm`, plus `collection_era`, `kafka_partition`, `kafka_offset`,
`is_test_record`, `test_case`. The 12 validation rules are listed in `src/validator.py` and in the report.

## 3. Cleaned dataset (`data/processed/artworks_clean.csv`) – 48 columns

| Column | dtype | Kind | Description / how it was produced |
|---|---|---|---|
| `artwork_id` | Int64 | ID | from `id` |
| `title` | string | T | trimmed, whitespace collapsed, unicode NFKC |
| `main_reference_number` | string | ID | accession number |
| `artist_title` | string | C | missing -> parsed from `artist_display`, else `Unknown artist` |
| `artist_nationality` | string | C | **derived** with regex from `artist_display` (`Unknown` if absent) |
| `artist_birth_year`, `artist_death_year` | Int64 | N | **derived** with regex from `artist_display` |
| `date_start` | Int64 | N / D | rows without it are dropped |
| `date_end` | Int64 | N / D | missing -> filled with `date_start` |
| `date_display` | string | T | as received |
| `year_mid` | int | N | **derived**: round((date_start + date_end) / 2) |
| `era` | category (ordered) | C | **derived** with `np.digitize`: Before 1500 / 1500-1699 / 1700-1799 / 1800-1899 / 1900-1945 / 1946-present |
| `century` | int | N | **derived** (negative = BC) |
| `artwork_age_years` | int | N | **derived**: current year − date_start |
| `dating_span_years` | int | N | **derived**: date_end − date_start (dating uncertainty) |
| `artist_age_at_creation` | Int64 | N | **derived**: date_start − birth year (kept only if 10–100) |
| `place_of_origin` | string | C | title-case; missing -> `Unknown` |
| `medium_display` | string | T | lower-case; missing -> `unknown` |
| `medium_category` | string | C | **derived** with `np.select`: Oil, Tempera, Acrylic, Watercolor, Gouache, Ink, Fresco, Other, Unknown |
| `style_title` | string | C | missing -> `Unspecified` |
| `classification_title` | string | C | lower-case; missing -> `unknown` |
| `department_id`, `department_title` | string | C | museum department |
| `is_public_domain`, `is_on_view` | boolean | B | converted to boolean |
| `height_cm`, `width_cm` | float64 | N | from `dimensions_detail`; if missing, parsed from the `dimensions` text |
| `size_source` | string | C | `dimensions_detail` / `parsed from text` / empty |
| `area_cm2` | float64 | N | **derived**: height × width |
| `log10_area` | float64 | N | **derived**: `np.log10(area)` |
| `aspect_ratio` | float64 | N | **derived**: height / width (`np.divide` with zero protection) |
| `orientation` | string | C | **derived**: Portrait (> 1.05), Landscape (< 0.95), Square, Unknown |
| `size_category` | string | C | **derived** from area: Small (< 0.25 m²), Medium (0.25–1 m²), Large (1–4 m²), Monumental (> 4 m²), Unknown |
| `colorfulness` | float64 | N | missing -> median of the same department (`groupby().transform("median")`) |
| `colorfulness_imputed` | boolean | B | True if the value was imputed |
| `colorfulness_z` | float64 | N | **derived**: z-score (NumPy mean / std) |
| `is_colorful` | boolean | B | **derived**: colourfulness above the median |
| `color_h`, `color_s`, `color_l` | float64 | N | dominant colour (HSL); missing kept as NaN (not imputed) |
| `color_family` | string | C | **derived** with `np.select`: Red, Orange, Brown, Yellow, Green, Cyan, Blue, Purple, Pink, Neutral, Unknown |
| `color_temperature` | string | C | **derived**: Warm (hue < 90° or ≥ 300°), Cool, Neutral, Unknown |
| `hex_color` | string | C | **derived**: vectorised HSL -> RGB -> `#rrggbb` (NumPy) |
| `image_id` | string | ID | IIIF image id |
| `fiscal_year` | Int64 | N / D | acquisition year |
| `source_updated_at`, `updated_at` | datetime64[UTC] | D | parsed ISO-8601 timestamps |
| `collection_era` | string | C | era query that returned the record |

Auxiliary outputs in `data/processed/`: `agg_by_era.csv`, `agg_by_department.csv`, `agg_by_color_family.csv`
(GroupBy), `pivot_era_x_color_counts.csv`, `pivot_era_x_color_share.csv` (pivot_table),
`melt_color_metrics_long.csv` (melt), `filter_*.csv` (multi-condition filters),
`missing_values_before.csv`, `missing_values_after.csv`.

## 4. SQLite database (`data/output.db`) – see `sql/schema.sql`

### `artworks`
All columns of the cleaned dataset except `department_id`/`department_title`, which are replaced by
`department_pk` (foreign key to `departments`). Booleans are stored as INTEGER 0/1, timestamps as ISO-8601 TEXT (UTC). Additional columns:

| Column | Type | Description |
|---|---|---|
| `artwork_id` | INTEGER PRIMARY KEY | prevents duplicate paintings |
| `department_pk` | INTEGER NOT NULL, FK | -> `departments.department_pk` |
| `record_hash` | TEXT NOT NULL | SHA-256 of all business columns – used to detect real changes |
| `loaded_at` | TEXT NOT NULL | time of the first insert |
| `last_modified_at` | TEXT NOT NULL | time of the last real change |

CHECK constraints: `date_end >= date_start`, booleans in (0, 1), hue 0–360, saturation/lightness 0–100,
height/width > 0, colourfulness ≥ 0.

### `departments`
| Column | Type | Description |
|---|---|---|
| `department_pk` | INTEGER PRIMARY KEY AUTOINCREMENT | surrogate key |
| `department_code` | TEXT UNIQUE | AIC department id |
| `department_title` | TEXT NOT NULL UNIQUE | department name |

### `load_runs`
| Column | Type | Description |
|---|---|---|
| `load_run_id` | INTEGER PRIMARY KEY AUTOINCREMENT | run number |
| `executed_at` | TEXT | timestamp (UTC) |
| `records_processed`, `inserted`, `updated`, `unchanged`, `rows_in_table` | INTEGER | result of the run (idempotency evidence) |
