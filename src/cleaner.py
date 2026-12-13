"""Step 2 - cleaning and preprocessing.

Input : raw JSON from the scraper (every value is a string exactly as shown on
        the website, e.g. "84%", "1,234,567", "1 hour, 30 mins", "Apr 7, 2013").
Output: a CSV with one clean row per anime and proper types.

Steps
1. Flatten the sidebar fields into columns with snake_case names.
2. Remove duplicates (same anilist_id scraped twice).
3. Normalize text: Unicode NFKC, collapse spaces, fixed spelling of categories.
4. Type conversions: percents and numbers to int, durations to minutes,
   dates to ISO 8601, "Spring 2013" to season and year.
5. Handle missing values: drop rows without id/title, mark unknown format,
   keep NULL where a value really does not exist (e.g. episodes of an anime
   that is still airing), derive season_year from start_date when possible.
6. Validate ranges and make sure at least MIN_CLEAN_RECORDS rows remain.
7. Derive extra columns: is_finished, total_minutes (episodes x episode length).
8. Write a cleaning report (JSON) with counts of every fix.
"""
import argparse
import json
import logging
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src import config

log = logging.getLogger(__name__)

# Sidebar label on the website and the column name we use for it.
# AniList writes "Studio" for one studio and "Studios" for several, and
# "Duration" for movies but "Episode Duration" for series.
FIELD_MAP = {
    "Format": "format",
    "Episodes": "episodes",
    "Episode Duration": "duration",
    "Duration": "duration",
    "Status": "status",
    "Start Date": "start_date",
    "Release Date": "start_date",  # movies use this label instead of "Start Date"
    "End Date": "end_date",
    "Season": "season",
    "Average Score": "average_score",
    "Weighted Score": "average_score",
    "Mean Score": "mean_score",
    "Popularity": "popularity",
    "Favorites": "favorites",
    "Studio": "studios",
    "Studios": "studios",
    "Producers": "producers",
    "Synonyms": "synonyms",
    "Source": "source",
    "Genres": "genres",
    "Romaji": "title_romaji",
    "English": "title_english",
    "Native": "title_native",
}

SEASONS = {"WINTER", "SPRING", "SUMMER", "FALL"}

OUTPUT_COLUMNS = [
    "anilist_id", "title", "title_romaji", "title_native", "format", "episodes",
    "duration_min", "total_minutes", "status", "is_finished", "start_date", "end_date",
    "season", "season_year", "average_score", "mean_score", "popularity", "favorites",
    "main_studio", "studios", "producers", "source", "genres", "tags", "synonyms",
    "description", "url", "scraped_at",
]


# Small parsing helpers, each one handles one type of field.

def normalize_text(value):
    """Unicode NFKC, trim and collapse spaces. Empty text becomes None."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = unicodedata.normalize("NFKC", str(value))
    text = re.sub(r"\s+", " ", text).strip()
    return text or None


def to_int(value):
    """'1,234,567' becomes 1234567, '12' becomes 12, text without digits becomes None."""
    text = normalize_text(value)
    if not text:
        return None
    digits = re.sub(r"[^\d]", "", text)
    return int(digits) if digits else None


def duration_to_minutes(value):
    """Duration in minutes: '24 mins' is 24, '1 hour, 30 mins' is 90."""
    text = normalize_text(value)
    if not text:
        return None
    hours = re.search(r"(\d+)\s*hour", text)
    mins = re.search(r"(\d+)\s*min", text)
    if not hours and not mins:
        return None
    return (int(hours.group(1)) * 60 if hours else 0) + (int(mins.group(1)) if mins else 0)


def to_iso_date(value):
    """'Apr 7, 2013' becomes '2013-04-07'. For partial dates ('Apr 2013', '2013')
    we take the first day of the period. If nothing fits we return None."""
    text = normalize_text(value)
    if not text:
        return None
    for fmt in ("%b %d, %Y", "%b %Y", "%Y"):
        try:
            return pd.to_datetime(text, format=fmt).date().isoformat()
        except (ValueError, TypeError):
            continue
    return None


def split_season(value):
    """Split 'Spring 2013' into ('SPRING', 2013)."""
    text = normalize_text(value)
    if not text:
        return None, None
    match = re.match(r"([A-Za-z]+)\s+(\d{4})", text)
    if not match or match.group(1).upper() not in SEASONS:
        return None, None
    return match.group(1).upper(), int(match.group(2))


def split_list(value, sep=r"[\n,]"):
    """Genres and studios come one per line, we return a clean list without repeats.
    Synonyms and producers can have a comma inside one name, so for them we
    split only by new lines (sep="\\n")."""
    if value is None or (isinstance(value, float) and pd.isna(value)) or value == "":
        return []
    items = [normalize_text(x) for x in re.split(sep, str(value))]
    seen, result = set(), []
    for item in items:
        if item and item.lower() not in seen:
            seen.add(item.lower())
            result.append(item)
    return result


def to_category(value):
    """'TV Short' becomes 'TV_SHORT', 'Not Yet Released' becomes 'NOT_YET_RELEASED'."""
    text = normalize_text(value)
    return re.sub(r"[^A-Z0-9]+", "_", text.upper()).strip("_") if text else None


def clean_description(value):
    """Drop the '(Source: ...)' credit and line breaks from the synopsis."""
    text = normalize_text(value)
    if not text:
        return None
    text = re.sub(r"\((?:Source|Written by)[^)]*\)\s*$", "", text, flags=re.I).strip()
    return text or None


# Main cleaning

def flatten(records):
    """Turn the list of raw dicts into a DataFrame with one column per field."""
    rows = []
    for rec in records:
        row = {
            "anilist_id": rec.get("anilist_id"),
            "url": rec.get("url"),
            "scraped_at": rec.get("scraped_at"),
            "title_h1": rec.get("title_h1"),
            "description": rec.get("description"),
            "tags": rec.get("tags") or [],
        }
        for label, value in (rec.get("fields") or {}).items():
            column = FIELD_MAP.get(normalize_text(label))
            if column:
                row[column] = value
        rows.append(row)
    df = pd.DataFrame(rows)
    for column in set(FIELD_MAP.values()):  # make sure every column exists
        if column not in df:
            df[column] = None
    return df


def clean(df):
    report = {"raw_rows": len(df)}

    # 1. Identity: rows without id cannot be stored (id is the primary key).
    df["anilist_id"] = pd.to_numeric(df["anilist_id"], errors="coerce").astype("Int64")
    df = df.dropna(subset=["anilist_id"])

    # 2. Duplicates: if the same anime was scraped twice we keep the latest one.
    before = len(df)
    df = df.sort_values("scraped_at").drop_duplicates("anilist_id", keep="last")
    report["duplicates_removed"] = before - len(df)

    # 3. Text normalization
    for column in ["title_h1", "title_english", "title_romaji", "title_native", "url"]:
        df[column] = df[column].map(normalize_text)
    df["description"] = df["description"].map(clean_description)
    df["source"] = df["source"].map(to_category)
    df["format"] = df["format"].map(to_category)
    df["status"] = df["status"].map(to_category)

    # Display title: English if it exists, otherwise Romaji, otherwise page header.
    df["title"] = df["title_english"].fillna(df["title_romaji"]).fillna(df["title_h1"])
    df["title_romaji"] = df["title_romaji"].fillna(df["title_h1"])

    # 4. Type conversions
    # Count how many raw values exist before parsing, so the report can show
    # how many of them could not be converted (they become NULL).
    parse_columns = ["episodes", "popularity", "favorites", "average_score", "mean_score",
                     "duration", "start_date", "end_date", "season"]
    raw_present = {c: int(df[c].map(normalize_text).notna().sum()) for c in parse_columns}
    for column in ["episodes", "popularity", "favorites", "average_score", "mean_score"]:
        df[column] = df[column].map(to_int).astype("Int64")
    df["duration_min"] = df["duration"].map(duration_to_minutes).astype("Int64")
    df["start_date"] = df["start_date"].map(to_iso_date)
    df["end_date"] = df["end_date"].map(to_iso_date)
    seasons = df["season"].map(split_season)
    df["season"] = seasons.map(lambda s: s[0])
    df["season_year"] = seasons.map(lambda s: s[1]).astype("Int64")

    genres = df["genres"].map(split_list)
    studios = df["studios"].map(split_list)
    df["genres"] = genres.map(lambda g: "; ".join(sorted(g)) or None)
    df["studios"] = studios.map(lambda s: "; ".join(s) or None)
    df["main_studio"] = studios.map(lambda s: s[0] if s else None)
    df["tags"] = df["tags"].map(lambda t: "; ".join(split_list("\n".join(t))) or None)
    df["producers"] = df["producers"].map(lambda v: "; ".join(split_list(v, sep="\n")) or None)
    df["synonyms"] = df["synonyms"].map(lambda v: "; ".join(split_list(v, sep="\n")) or None)

    report["unparsed_values_became_null"] = {
        "episodes": raw_present["episodes"] - int(df["episodes"].notna().sum()),
        "popularity": raw_present["popularity"] - int(df["popularity"].notna().sum()),
        "favorites": raw_present["favorites"] - int(df["favorites"].notna().sum()),
        "average_score": raw_present["average_score"] - int(df["average_score"].notna().sum()),
        "mean_score": raw_present["mean_score"] - int(df["mean_score"].notna().sum()),
        "duration": raw_present["duration"] - int(df["duration_min"].notna().sum()),
        "start_date": raw_present["start_date"] - int(df["start_date"].notna().sum()),
        "end_date": raw_present["end_date"] - int(df["end_date"].notna().sum()),
        "season": raw_present["season"] - int(df["season"].notna().sum()),
    }

    # 5. Invalid values become NULL (scores are percentages, counts must be positive)
    bad_scores = 0
    for column in ["average_score", "mean_score"]:
        bad = (df[column] < 0) | (df[column] > 100)
        bad_scores += int(bad.sum())
        df.loc[bad, column] = pd.NA
    bad_episodes = df["episodes"] <= 0
    bad_duration = df["duration_min"] <= 0
    report["invalid_values_set_to_null"] = {
        "scores_out_of_range": bad_scores,
        "episodes_not_positive": int(bad_episodes.sum()),
        "duration_not_positive": int(bad_duration.sum()),
    }
    df.loc[bad_episodes, "episodes"] = pd.NA
    df.loc[bad_duration, "duration_min"] = pd.NA

    # 6. Missing values
    report["missing_before_fill"] = {
        c: int(df[c].isna().sum())
        for c in ["title", "format", "episodes", "average_score", "season_year", "main_studio", "genres"]
    }
    before = len(df)
    df = df.dropna(subset=["title"])  # an anime without any title is useless
    report["dropped_no_title"] = before - len(df)
    df["format"] = df["format"].fillna("UNKNOWN")
    df["status"] = df["status"].fillna("UNKNOWN")
    # season_year can be recovered from the start date for older titles
    from_date = pd.to_datetime(df["start_date"], errors="coerce").dt.year.astype("Int64")
    report["season_year_recovered_from_start_date"] = int(
        (df["season_year"].isna() & from_date.notna()).sum())
    # season_year and the year of start_date should agree (a winter season can
    # start in December of the previous year, so we only report, we do not change).
    mismatch = df["season_year"].notna() & from_date.notna() & (df["season_year"] != from_date)
    report["season_year_differs_from_start_year"] = int(mismatch.sum())
    df["season_year"] = df["season_year"].fillna(from_date)
    # episodes, scores, studio stay NULL: the value really is unknown
    # (e.g. still airing or not rated yet) and a fake 0 would break averages.

    # 7. Derived columns
    df["is_finished"] = (df["status"] == "FINISHED").astype(int)
    # Total watch time. NULL when episodes or episode length is unknown.
    df["total_minutes"] = (df["episodes"] * df["duration_min"]).astype("Int64")
    report["derived_columns"] = {
        "finished_titles": int(df["is_finished"].sum()),
        "total_minutes_available": int(df["total_minutes"].notna().sum()),
    }

    df = df[OUTPUT_COLUMNS].sort_values("popularity", ascending=False, na_position="last")
    report["clean_rows"] = len(df)
    report["null_count_per_column"] = {c: int(df[c].isna().sum()) for c in OUTPUT_COLUMNS}
    return df.reset_index(drop=True), report


def write_report(report, raw_path, output_path):
    """Save the cleaning report as JSON: reports/cleaning_report.json (latest run)
    and a copy next to the clean CSV (one per run)."""
    full = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "input_file": str(raw_path),
        "output_file": str(output_path),
        **report,
    }
    text = json.dumps(full, ensure_ascii=False, indent=2)
    config.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    (config.REPORTS_DIR / "cleaning_report.json").write_text(text, encoding="utf-8")
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    Path(output_path).with_suffix(".report.json").write_text(text, encoding="utf-8")
    log.info("Cleaning report saved to %s", config.REPORTS_DIR / "cleaning_report.json")


def run(raw_path, output_path):
    raw_path, output_path = Path(raw_path), Path(output_path)
    records = json.loads(raw_path.read_text(encoding="utf-8"))
    log.info("Loaded %d raw records from %s", len(records), raw_path)

    df, report = clean(flatten(records))
    for key, value in report.items():
        log.info("Cleaning report | %s: %s", key, value)
    write_report(report, raw_path, output_path)

    if len(df) < config.MIN_CLEAN_RECORDS:
        raise ValueError(
            f"Only {len(df)} clean records, need at least {config.MIN_CLEAN_RECORDS}"
        )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_path, index=False, encoding="utf-8")
    log.info("Saved %d clean rows to %s", len(df), output_path)
    return str(output_path)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Clean raw AniList data")
    parser.add_argument("--input", default=str(config.RAW_DIR / "anime_raw.json"))
    parser.add_argument("--output", default=str(config.PROCESSED_DIR / "anime_clean.csv"))
    args = parser.parse_args()
    run(args.input, args.output)
