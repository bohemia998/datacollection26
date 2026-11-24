"""
Stage 4 - Data cleaning and transformation with pandas and NumPy.

Input : validated records (data/validation/valid_records.csv)
Output: data/processed/artworks_clean.csv (+ aggregated tables and a summary)

Steps (every step is logged and counted in cleaning_summary.json):
  1. Missing-value analysis
  2. Duplicate detection and removal
  3. Data type conversion
  4. Text standardisation / normalisation
  5. Missing-value handling (fill, derive from other columns, impute, or drop)
  6. Feature engineering with NumPy (era, colour family, size, ratios, ...)
  7. Filtering with multiple conditions
  8. GroupBy aggregations
  9. Reshaping (pivot_table and melt)

Run on its own:  python -m src.cleaner
"""
from __future__ import annotations

import argparse
import re
import unicodedata
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

from src import config
from src.utils import save_json, utc_now_iso

logger = config.get_logger("cleaner")

CURRENT_YEAR = datetime.now(timezone.utc).year

ERA_LABELS = [name for name, _start, _end in config.ERA_STRATA]
# bin edges for np.digitize: [-inf,1500) [1500,1700) [1700,1800) [1800,1900) [1900,1946) [1946,inf)
ERA_EDGES = np.array([start for _name, start, _end in config.ERA_STRATA if start is not None])

COLOR_FAMILY_ORDER = [
    "Red", "Orange", "Brown", "Yellow", "Green", "Cyan", "Blue", "Purple", "Pink",
    "Neutral", "Unknown",
]

TEXT_COLUMNS = [
    "title", "main_reference_number", "artist_display", "artist_title", "date_display",
    "place_of_origin", "medium_display", "dimensions", "department_title", "department_id",
    "style_title", "classification_title", "credit_line", "image_id",
]

FINAL_COLUMNS = [
    "artwork_id", "title", "main_reference_number", "artist_title", "artist_nationality",
    "artist_birth_year", "artist_death_year", "date_start", "date_end", "date_display",
    "year_mid", "era", "century", "artwork_age_years", "dating_span_years",
    "artist_age_at_creation", "place_of_origin", "medium_display", "medium_category",
    "style_title", "classification_title", "department_id", "department_title",
    "is_public_domain", "is_on_view", "height_cm", "width_cm", "size_source", "area_cm2",
    "log10_area", "aspect_ratio", "orientation", "size_category", "colorfulness",
    "colorfulness_imputed", "colorfulness_z", "is_colorful", "color_h", "color_s", "color_l",
    "color_family", "color_temperature", "hex_color", "image_id", "fiscal_year",
    "source_updated_at", "updated_at", "collection_era",
]


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def normalize_text(value: Any) -> Any:
    """Unicode NFKC, trim, collapse repeated whitespace; empty -> NaN."""
    if not isinstance(value, str):
        return value
    text = unicodedata.normalize("NFKC", value)
    text = re.sub(r"\s+", " ", text).strip()
    return text if text else np.nan


def hsl_to_hex(h: np.ndarray, s: np.ndarray, l: np.ndarray) -> np.ndarray:
    """Vectorised HSL -> RGB -> '#rrggbb' conversion (NumPy)."""
    h = np.asarray(h, dtype=float) / 360.0
    s = np.asarray(s, dtype=float) / 100.0
    l = np.asarray(l, dtype=float) / 100.0
    c = (1 - np.abs(2 * l - 1)) * s
    hp = h * 6
    x = c * (1 - np.abs(np.mod(hp, 2) - 1))
    m = l - c / 2
    sector = np.floor(hp).astype("float")
    zeros = np.zeros_like(c)
    r = np.select([sector == 0, sector == 1, sector == 2, sector == 3, sector == 4, sector >= 5],
                  [c, x, zeros, zeros, x, c], default=zeros)
    g = np.select([sector == 0, sector == 1, sector == 2, sector == 3, sector == 4, sector >= 5],
                  [x, c, c, x, zeros, zeros], default=zeros)
    b = np.select([sector == 0, sector == 1, sector == 2, sector == 3, sector == 4, sector >= 5],
                  [zeros, zeros, x, c, c, x], default=zeros)
    rgb = np.clip(np.round((np.stack([r, g, b], axis=1) + m[:, None]) * 255), 0, 255)
    result = np.full(len(h), None, dtype=object)
    ok = ~np.isnan(rgb).any(axis=1)
    result[ok] = ["#{:02x}{:02x}{:02x}".format(*map(int, row)) for row in rgb[ok]]
    return result


def classify_color_family(h: pd.Series, s: pd.Series, l: pd.Series) -> np.ndarray:
    """Map the dominant colour (HSL) to a named colour family with np.select."""
    h, s, l = h.to_numpy(float), s.to_numpy(float), l.to_numpy(float)
    missing = np.isnan(h) | np.isnan(s) | np.isnan(l)
    achromatic = (s < 12) | (l < 8) | (l > 92)
    conditions = [
        missing,
        achromatic,
        ((h >= 15) & (h < 50)) & (l < 40),  # dark orange/yellow = brown (very common in old paintings)
        (h < 15) | (h >= 345),
        (h >= 15) & (h < 45),
        (h >= 45) & (h < 70),
        (h >= 70) & (h < 170),
        (h >= 170) & (h < 200),
        (h >= 200) & (h < 260),
        (h >= 260) & (h < 290),
        (h >= 290) & (h < 345),
    ]
    choices = ["Unknown", "Neutral", "Brown", "Red", "Orange", "Yellow", "Green", "Cyan",
               "Blue", "Purple", "Pink"]
    return np.select(conditions, choices, default="Unknown")


def classify_medium(medium: pd.Series) -> np.ndarray:
    text = medium.fillna("").str.lower()
    conditions = [
        text.str.contains("oil"),
        text.str.contains("tempera"),
        text.str.contains("acrylic"),
        text.str.contains("watercolo"),
        text.str.contains("gouache"),
        text.str.contains("ink"),
        text.str.contains("fresco"),
        text == "",
    ]
    choices = ["Oil", "Tempera", "Acrylic", "Watercolor", "Gouache", "Ink", "Fresco", "Unknown"]
    return np.select(conditions, choices, default="Other")


ARTIST_RE = re.compile(
    r"\(\s*(?P<nat>[^,()0-9]+?)\s*,.*?(?P<birth>\d{3,4})\s*[–—-]\s*(?P<death>\d{3,4})?"
)
BORN_RE = re.compile(r"\(\s*(?P<nat>[^,()0-9]+?)\s*,\s*(?:born|b\.)\s*(?P<birth>\d{4})", re.I)
DIM_RE = re.compile(r"(\d+(?:\.\d+)?)\s*[x×]\s*(\d+(?:\.\d+)?)\s*cm", re.I)


def parse_artist(display: pd.Series) -> pd.DataFrame:
    """Extract nationality and life years from strings like 'Name (French, 1840-1926)'."""
    first_line = display.fillna("").str.split("\n").str[0]
    main = first_line.str.extract(ARTIST_RE)
    born = first_line.str.extract(BORN_RE)
    nationality = main["nat"].fillna(born["nat"]).map(normalize_text)
    birth = pd.to_numeric(main["birth"].fillna(born["birth"]), errors="coerce")
    death = pd.to_numeric(main["death"], errors="coerce")
    name = first_line.str.split("(").str[0].map(normalize_text)
    return pd.DataFrame(
        {"name": name, "nationality": nationality, "birth": birth, "death": death},
        index=display.index,
    )


def missing_report(df: pd.DataFrame) -> pd.DataFrame:
    counts = df.isna().sum()
    return (
        pd.DataFrame({"missing": counts, "missing_pct": (counts / len(df) * 100).round(2)})
        .query("missing > 0")
        .sort_values("missing", ascending=False)
    )


# --------------------------------------------------------------------------- #
# Main cleaning function
# --------------------------------------------------------------------------- #
def clean(valid: pd.DataFrame | None = None) -> tuple[pd.DataFrame, dict[str, Any]]:
    config.ensure_directories()
    if valid is None:
        # text columns are read as text, so e.g. reference "1887.10" never becomes 1887.1
        valid = pd.read_csv(config.VALID_RECORDS_PATH, dtype={c: str for c in TEXT_COLUMNS})
    df = valid.copy()
    steps: list[dict[str, Any]] = []

    def log_step(name: str, detail: str, **numbers: Any) -> None:
        steps.append({"step": name, "detail": detail, "rows": len(df), **numbers})
        logger.info("[%s] %s | rows=%d %s", name, detail, len(df),
                    " ".join(f"{k}={v}" for k, v in numbers.items()))

    rows_in = len(df)
    log_step("0 input", "validated records received", rows_in=rows_in)

    # Kafka bookkeeping and test markers are not part of the business data
    df = df.drop(columns=[c for c in ("kafka_partition", "kafka_offset", "is_test_record",
                                      "test_case") if c in df.columns])

    # ---- 1. Missing-value analysis ------------------------------------------
    missing_before = missing_report(df)
    missing_before.to_csv(config.PROCESSED_DIR / "missing_values_before.csv",
                          index_label="column")
    log_step("1 missing analysis", "columns with missing values",
             columns_with_missing=len(missing_before),
             missing_cells=int(missing_before["missing"].sum()))

    # ---- 2. Duplicates ------------------------------------------------------
    # (a) exact duplicate rows (e.g. the same Kafka message delivered twice)
    exact_dupes = int(df.duplicated().sum())
    df = df.drop_duplicates()
    # (b) the same artwork_id more than once -> keep the most recently updated version
    df["_updated_sort"] = pd.to_datetime(df["updated_at"], errors="coerce", utc=True, format="ISO8601")
    id_dupes = int(df.duplicated(subset="artwork_id").sum())
    df = (df.sort_values("_updated_sort")
            .drop_duplicates(subset="artwork_id", keep="last")
            .drop(columns="_updated_sort")
            .sort_values("artwork_id")
            .reset_index(drop=True))
    log_step("2 duplicates", "exact duplicate rows and repeated artwork_id removed",
             exact_duplicates_removed=exact_dupes, id_duplicates_removed=id_dupes)

    # ---- 3. Data type conversion --------------------------------------------
    for column in ("artwork_id", "date_start", "date_end", "fiscal_year"):
        df[column] = pd.to_numeric(df[column], errors="coerce").astype("Int64")
    for column in ("height_cm", "width_cm", "colorfulness", "color_h", "color_s", "color_l",
                   "color_percentage"):
        df[column] = pd.to_numeric(df[column], errors="coerce").astype("float64")
    bool_map = {"True": True, "False": False, "true": True, "false": False, True: True, False: False}
    for column in ("is_public_domain", "is_on_view", "has_not_been_viewed_much"):
        df[column] = df[column].map(bool_map).astype("boolean")
    for column in ("updated_at", "source_updated_at"):
        df[column] = pd.to_datetime(df[column], errors="coerce", utc=True, format="ISO8601")
    log_step("3 type conversion", "ids/years -> Int64, measures -> float64, flags -> boolean, "
             "timestamps -> datetime64[UTC]")

    # ---- 4. Text normalisation ----------------------------------------------
    for column in TEXT_COLUMNS:
        if column in df.columns:
            df[column] = df[column].astype("object").map(normalize_text)
    df["medium_display"] = df["medium_display"].str.lower()
    df["place_of_origin"] = df["place_of_origin"].str.title()
    df["classification_title"] = df["classification_title"].str.lower()
    df["title"] = df["title"].str.strip(" .")
    log_step("4 text normalisation", "NFKC unicode, trimmed/collapsed spaces, empty -> NaN, "
             "medium lowercase, place of origin title-case")

    # ---- 5. Missing-value handling ------------------------------------------
    handled: dict[str, int] = {}

    no_start = df["date_start"].isna()
    handled["date_start_missing_rows_dropped"] = int(no_start.sum())
    df = df[~no_start].copy()  # a painting without a year cannot be placed in an era

    handled["date_end_filled_from_start"] = int(df["date_end"].isna().sum())
    df["date_end"] = df["date_end"].fillna(df["date_start"])

    artist = parse_artist(df["artist_display"].astype("object"))
    handled["artist_title_filled"] = int(df["artist_title"].isna().sum())
    df["artist_title"] = df["artist_title"].fillna(artist["name"]).fillna("Unknown artist")
    df["artist_nationality"] = artist["nationality"].fillna("Unknown")
    df["artist_birth_year"] = artist["birth"].astype("Int64")
    df["artist_death_year"] = artist["death"].astype("Int64")

    # size: if dimensions_detail was empty, try to parse "70.2 x 53.4 cm" from the text
    df["size_source"] = np.where(df["height_cm"].notna() & df["width_cm"].notna(),
                                 "dimensions_detail", None)
    parsed = df["dimensions"].fillna("").str.extract(DIM_RE).astype(float)
    need_size = df["height_cm"].isna() | df["width_cm"].isna()
    # the text can contain placeholders such as "0 x 0 cm" -> accept only plausible sizes
    # (same rule R9 as in validation: 0 < size < 3000 cm)
    plausible = (parsed[0].between(0, 3000, inclusive="neither")
                 & parsed[1].between(0, 3000, inclusive="neither"))
    handled["size_text_rejected_implausible"] = int((need_size & parsed[0].notna() & ~plausible).sum())
    can_parse = need_size & plausible
    df.loc[can_parse, "height_cm"] = parsed.loc[can_parse, 0]
    df.loc[can_parse, "width_cm"] = parsed.loc[can_parse, 1]
    df.loc[can_parse, "size_source"] = "parsed from text"
    handled["size_parsed_from_text"] = int(can_parse.sum())
    handled["size_still_missing"] = int((df["height_cm"].isna() | df["width_cm"].isna()).sum())

    for column, filler in (("place_of_origin", "Unknown"), ("style_title", "Unspecified"),
                           ("medium_display", "unknown"), ("classification_title", "unknown")):
        handled[f"{column}_filled"] = int(df[column].isna().sum())
        df[column] = df[column].fillna(filler)

    # colorfulness: impute with the median of the same department (groupby + transform)
    df["colorfulness_imputed"] = df["colorfulness"].isna()
    dept_median = df.groupby("department_title")["colorfulness"].transform("median")
    df["colorfulness"] = df["colorfulness"].fillna(dept_median).fillna(df["colorfulness"].median())
    handled["colorfulness_imputed_dept_median"] = int(df["colorfulness_imputed"].sum())
    handled["color_hsl_missing_kept_as_unknown"] = int(df["color_h"].isna().sum())

    log_step("5 missing values", "filled / derived / imputed / dropped", **handled)

    # ---- 6. Feature engineering (NumPy) -------------------------------------
    start = df["date_start"].to_numpy(dtype=float)
    end = df["date_end"].to_numpy(dtype=float)
    df["year_mid"] = np.round((start + end) / 2).astype(int)
    df["era"] = pd.Categorical(
        np.array(ERA_LABELS)[np.digitize(start, ERA_EDGES)], categories=ERA_LABELS, ordered=True
    )
    df["century"] = np.where(start > 0, np.floor((start - 1) / 100) + 1,
                             -(np.floor(-start / 100) + 1)).astype(int)
    df["artwork_age_years"] = (CURRENT_YEAR - start).astype(int)
    df["dating_span_years"] = (end - start).astype(int)
    birth = df["artist_birth_year"].to_numpy(dtype=float, na_value=np.nan)
    age = start - birth
    df["artist_age_at_creation"] = pd.array(
        np.where((age >= 10) & (age <= 100), age, np.nan), dtype="Float64"
    ).round().astype("Int64")

    height = df["height_cm"].to_numpy(dtype=float)
    width = df["width_cm"].to_numpy(dtype=float)
    area = height * width
    df["area_cm2"] = np.round(area, 1)
    df["log10_area"] = np.round(np.log10(area, where=area > 0, out=np.full_like(area, np.nan)), 3)
    ratio = np.divide(height, width, out=np.full_like(height, np.nan), where=width > 0)
    df["aspect_ratio"] = np.round(ratio, 3)
    df["orientation"] = np.select(
        [np.isnan(ratio), ratio > 1.05, ratio < 0.95], ["Unknown", "Portrait", "Landscape"],
        default="Square",
    )
    df["size_category"] = np.select(
        [np.isnan(area), area < 2_500, area < 10_000, area < 40_000],
        ["Unknown", "Small (<0.25 m2)", "Medium (0.25-1 m2)", "Large (1-4 m2)"],
        default="Monumental (>4 m2)",
    )

    cf = df["colorfulness"].to_numpy(dtype=float)
    df["colorfulness_z"] = np.round((cf - np.nanmean(cf)) / np.nanstd(cf), 3)
    df["is_colorful"] = cf > np.nanmedian(cf)

    df["color_family"] = classify_color_family(df["color_h"], df["color_s"], df["color_l"])
    hue = df["color_h"].to_numpy(dtype=float)
    df["color_temperature"] = np.select(
        [np.isnan(hue), df["color_family"].eq("Neutral").to_numpy(),
         (hue < 90) | (hue >= 300)],
        ["Unknown", "Neutral", "Warm"], default="Cool",
    )
    df["hex_color"] = hsl_to_hex(df["color_h"], df["color_s"], df["color_l"])
    df["medium_category"] = classify_medium(df["medium_display"])
    log_step("6 feature engineering", "18 derived columns created with NumPy",
             new_columns=18)

    df = df[FINAL_COLUMNS].sort_values("artwork_id").reset_index(drop=True)

    # ---- 7. Filtering with multiple conditions ------------------------------
    median_cf = df["colorfulness"].median()
    colorful_pd_19c = df[
        (df["is_public_domain"]) & (df["era"] == "1800-1899")
        & (df["colorfulness"] > median_cf) & (df["color_family"] != "Unknown")
    ]
    large_modern_cool = df[
        (df["era"].isin(["1900-1945", "1946-present"]))
        & (df["size_category"].isin(["Large (1-4 m2)", "Monumental (>4 m2)"]))
        & (df["color_temperature"] == "Cool")
    ]
    colorful_pd_19c.to_csv(config.PROCESSED_DIR / "filter_colorful_public_domain_1800s.csv",
                           index=False)
    large_modern_cool.to_csv(config.PROCESSED_DIR / "filter_large_modern_cool.csv", index=False)
    filters = {
        "colorful_public_domain_1800s": {
            "conditions": "is_public_domain AND era == '1800-1899' AND colorfulness > median "
                          "AND color known",
            "rows": len(colorful_pd_19c)},
        "large_modern_cool": {
            "conditions": "era in (1900-1945, 1946-present) AND size in (Large, Monumental) "
                          "AND color_temperature == 'Cool'",
            "rows": len(large_modern_cool)},
    }
    log_step("7 filtering", "multi-condition subsets saved",
             colorful_public_domain_1800s=len(colorful_pd_19c),
             large_modern_cool=len(large_modern_cool))

    # ---- 8. GroupBy aggregations --------------------------------------------
    by_era = df.groupby("era", observed=True).agg(
        paintings=("artwork_id", "count"),
        mean_colorfulness=("colorfulness", "mean"),
        median_saturation=("color_s", "median"),
        mean_lightness=("color_l", "mean"),
        median_area_cm2=("area_cm2", "median"),
        share_public_domain=("is_public_domain", "mean"),
        share_warm=("color_temperature", lambda s: (s == "Warm").mean()),
    ).round(3)
    by_department = (df.groupby("department_title").agg(
        paintings=("artwork_id", "count"),
        mean_colorfulness=("colorfulness", "mean"),
        oldest_year=("date_start", "min"),
        newest_year=("date_start", "max"),
    ).round(2).sort_values("paintings", ascending=False))
    by_color = (df.groupby("color_family").agg(
        paintings=("artwork_id", "count"),
        mean_lightness=("color_l", "mean"),
        mean_saturation=("color_s", "mean"),
        median_year=("date_start", "median"),
    ).round(2).sort_values("paintings", ascending=False))
    by_era.to_csv(config.PROCESSED_DIR / "agg_by_era.csv")
    by_department.to_csv(config.PROCESSED_DIR / "agg_by_department.csv")
    by_color.to_csv(config.PROCESSED_DIR / "agg_by_color_family.csv")
    log_step("8 groupby", "aggregations by era, department and colour family",
             eras=len(by_era), departments=len(by_department), color_families=len(by_color))

    # ---- 9. Reshaping -------------------------------------------------------
    pivot_counts = pd.pivot_table(df, index="era", columns="color_family", values="artwork_id",
                                  aggfunc="count", fill_value=0, observed=True)
    pivot_counts = pivot_counts[[c for c in COLOR_FAMILY_ORDER if c in pivot_counts.columns]]
    pivot_share = (pivot_counts.div(pivot_counts.sum(axis=1), axis=0) * 100).round(1)
    pivot_counts.to_csv(config.PROCESSED_DIR / "pivot_era_x_color_counts.csv")
    pivot_share.to_csv(config.PROCESSED_DIR / "pivot_era_x_color_share.csv")
    melted = df.melt(id_vars=["artwork_id", "era"],
                     value_vars=["color_s", "color_l", "colorfulness"],
                     var_name="metric", value_name="value").dropna(subset=["value"])
    melted.to_csv(config.PROCESSED_DIR / "melt_color_metrics_long.csv", index=False)
    log_step("9 reshaping", "pivot_table era x color_family; melt of colour metrics to long format",
             pivot_shape=str(pivot_counts.shape), melted_rows=len(melted))

    # ---- Save -----------------------------------------------------------------
    df.to_csv(config.CLEAN_CSV_PATH, index=False, encoding="utf-8")
    missing_after = missing_report(df)
    missing_after.to_csv(config.PROCESSED_DIR / "missing_values_after.csv", index_label="column")

    summary = {
        "cleaned_at": utc_now_iso(),
        "rows_in": rows_in,
        "rows_out": len(df),
        "rows_removed": rows_in - len(df),
        "columns_out": len(df.columns),
        "exact_duplicates_removed": exact_dupes,
        "id_duplicates_removed": id_dupes,
        "missing_before": missing_before["missing"].to_dict(),
        "missing_after": missing_after["missing"].to_dict(),
        "missing_handling": handled,
        "filters": filters,
        "dtypes": {c: str(t) for c, t in df.dtypes.items()},
        "steps": steps,
    }
    save_json(summary, config.CLEANING_SUMMARY_PATH)
    logger.info("CLEANING DONE: %d -> %d rows, %d columns", rows_in, len(df), len(df.columns))
    return df, summary


def main() -> None:
    argparse.ArgumentParser(description="Clean and transform validated records").parse_args()
    clean()


if __name__ == "__main__":
    main()
