"""
Stage 3 - Data validation with Pandera.

The records received from Kafka are turned into a table (nested JSON fields
such as `color` and `dimensions_detail` are flattened) and validated with a
Pandera schema BEFORE the main cleaning stage.

Validation rules (see VALIDATION_RULES for the full list used in the report):
  R1  artwork_id          integer, required, > 0
  R2  title               required, not blank
  R3  artwork_type_title  allowed category ("Painting")
  R4  department_title    required
  R5  is_public_domain    boolean, required
  R6  date_start/date_end integer year between -8000 and the current year
  R7  color_h / s / l     hue 0-360, saturation & lightness 0-100
  R8  colorfulness        >= 0
  R9  height_cm/width_cm  > 0 and < 3000 cm
  R10 updated_at          valid ISO-8601 date/time, not in the future
  R11 (row) date_end >= date_start
  R12 (row) color h/s/l are either all present or all missing

Handling strategy: invalid records are QUARANTINED - written with their error
messages to data/validation/invalid_records.csv and excluded from further
processing. Valid records are re-validated (second pass) and passed to the
cleaning stage. Deliberately invalid TEST records (is_test_record = True) are
added to prove that every rule works; they are always excluded afterwards.

Run on its own:  python -m src.validator
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import pandera.pandas as pa
from pandera.errors import SchemaErrors

from src import config
from src.utils import load_json, save_json, utc_now_iso

logger = config.get_logger("validator")

CURRENT_YEAR = datetime.now(timezone.utc).year
MIN_YEAR = -8000  # oldest plausible date for a painting in a museum collection

# Human-readable description of every rule (used in logs, summary and report)
VALIDATION_RULES = {
    "R1": "artwork_id must be an integer, not null and greater than 0",
    "R2": "title is required and must not be blank",
    "R3": f"artwork_type_title must be one of {config.ALLOWED_ARTWORK_TYPES}",
    "R4": "department_title is required",
    "R5": "is_public_domain must be a boolean (True/False) and not null",
    "R6": f"date_start and date_end must be integer years in [{MIN_YEAR}, {CURRENT_YEAR}]",
    "R7": "color_h must be in [0, 360]; color_s and color_l must be in [0, 100]",
    "R8": "colorfulness must be >= 0",
    "R9": "height_cm and width_cm must be > 0 and < 3000",
    "R10": "updated_at must be a valid ISO-8601 date/time and not in the future",
    "R11": "date_end must be greater than or equal to date_start",
    "R12": "color_h, color_s and color_l must be all present or all missing",
}

# Columns of the table that is validated (order kept in all outputs)
COLUMNS = [
    "artwork_id", "title", "main_reference_number", "artist_display", "artist_title",
    "date_start", "date_end", "date_display", "place_of_origin", "medium_display",
    "dimensions", "height_cm", "width_cm", "artwork_type_title", "department_title",
    "department_id", "style_title", "classification_title", "is_public_domain",
    "is_on_view", "has_not_been_viewed_much", "colorfulness", "color_h", "color_s",
    "color_l", "color_percentage", "fiscal_year", "credit_line", "image_id",
    "source_updated_at", "updated_at", "collection_era", "kafka_partition",
    "kafka_offset", "is_test_record", "test_case",
]


# --------------------------------------------------------------------------- #
# 1. JSON records -> table
# --------------------------------------------------------------------------- #
def _first_dimension(record: dict[str, Any]) -> dict[str, Any]:
    """`dimensions_detail` is a list of measurements; the first one is the main object."""
    details = record.get("dimensions_detail")
    if isinstance(details, list) and details and isinstance(details[0], dict):
        return details[0]
    return {}


def records_to_frame(records: list[dict[str, Any]]) -> pd.DataFrame:
    """Flatten the received JSON records into one row per artwork.

    Values are kept exactly as received (object dtype) - type conversion is the
    job of the Pandera schema (coerce=True) and of the cleaning stage.
    """
    rows = []
    for record in records:
        color = record.get("color") if isinstance(record.get("color"), dict) else {}
        dim = _first_dimension(record)
        kafka = record.get("_kafka") or {}
        rows.append(
            {
                "artwork_id": record.get("id"),
                "title": record.get("title"),
                "main_reference_number": record.get("main_reference_number"),
                "artist_display": record.get("artist_display"),
                "artist_title": record.get("artist_title"),
                "date_start": record.get("date_start"),
                "date_end": record.get("date_end"),
                "date_display": record.get("date_display"),
                "place_of_origin": record.get("place_of_origin"),
                "medium_display": record.get("medium_display"),
                "dimensions": record.get("dimensions"),
                "height_cm": dim.get("height"),
                "width_cm": dim.get("width"),
                "artwork_type_title": record.get("artwork_type_title"),
                "department_title": record.get("department_title"),
                "department_id": record.get("department_id"),
                "style_title": record.get("style_title"),
                "classification_title": record.get("classification_title"),
                "is_public_domain": record.get("is_public_domain"),
                "is_on_view": record.get("is_on_view"),
                "has_not_been_viewed_much": record.get("has_not_been_viewed_much"),
                "colorfulness": record.get("colorfulness"),
                "color_h": color.get("h"),
                "color_s": color.get("s"),
                "color_l": color.get("l"),
                "color_percentage": color.get("percentage"),
                "fiscal_year": record.get("fiscal_year"),
                "credit_line": record.get("credit_line"),
                "image_id": record.get("image_id"),
                "source_updated_at": record.get("source_updated_at"),
                "updated_at": record.get("updated_at"),
                "collection_era": record.get("_collection_era"),
                "kafka_partition": kafka.get("partition"),
                "kafka_offset": kafka.get("offset"),
                "is_test_record": False,
                "test_case": None,
            }
        )
    return pd.DataFrame(rows, columns=COLUMNS, dtype=object)


# --------------------------------------------------------------------------- #
# 2. Deliberately invalid test records
# --------------------------------------------------------------------------- #
def make_test_records(template: dict[str, Any]) -> pd.DataFrame:
    """Create clearly labelled invalid records, each breaking several rules.

    `template` is a valid row; each test case overrides some fields.
    """
    cases = [
        (
            "TEST-1 invalid id, blank title, missing department (R1, R2, R4)",
            {"artwork_id": -101, "title": "   ", "department_title": None},
        ),
        (
            "TEST-2 future year, end before start, impossible colour (R6, R7, R11, R12)",
            {"artwork_id": 990000002, "date_start": 2150, "date_end": 1850,
             "color_h": 420.0, "color_s": 150.0, "color_l": None},
        ),
        (
            "TEST-3 wrong category, non-boolean flag, bad timestamp, negative size (R3, R5, R9, R10)",
            {"artwork_id": 990000003, "artwork_type_title": "Sculpture",
             "is_public_domain": "maybe", "updated_at": "not-a-date", "height_cm": -5},
        ),
        (
            "TEST-4 wrong data types: text instead of numbers (R1, R6, R8)",
            {"artwork_id": "ABC", "date_start": "nineteenth century",
             "date_end": "nineteenth century", "colorfulness": -3.5},
        ),
    ]
    rows = []
    for label, overrides in cases:
        row = dict(template)
        row.update(overrides)
        row["title"] = overrides.get("title", f"[TEST RECORD] {label.split(' ')[0]}")
        row["is_test_record"] = True
        row["test_case"] = label
        row["collection_era"] = "TEST"
        row["kafka_partition"] = None
        row["kafka_offset"] = None
        rows.append(row)
    return pd.DataFrame(rows, columns=COLUMNS, dtype=object)


# --------------------------------------------------------------------------- #
# 3. Pandera schema
# --------------------------------------------------------------------------- #
def _not_blank(series: pd.Series) -> pd.Series:
    return series.astype("string").str.strip().str.len() > 0


def _valid_datetime(series: pd.Series) -> pd.Series:
    parsed = pd.to_datetime(series, errors="coerce", utc=True, format="ISO8601")
    return parsed.notna()


def _not_in_future(series: pd.Series) -> pd.Series:
    parsed = pd.to_datetime(series, errors="coerce", utc=True, format="ISO8601")
    limit = pd.Timestamp.now(tz="UTC") + pd.Timedelta(days=1)  # 1 day tolerance for time zones
    return parsed.isna() | (parsed <= limit)


def _numeric(series: pd.Series) -> pd.Series:
    """Type-safe numeric view: text that is not a number becomes NaN.

    Range checks use it so that one record with a wrong type (reported by the
    dtype check) does not stop the range checks of all other records.
    """
    return pd.to_numeric(series, errors="coerce")


def between(low: float, high: float, error: str, inclusive: str = "both") -> pa.Check:
    def check(series: pd.Series) -> pd.Series:
        values = _numeric(series)
        return values.isna() | values.between(low, high, inclusive=inclusive)
    return pa.Check(check, error=error)


def at_least(low: float, error: str, strict: bool = False) -> pa.Check:
    def check(series: pd.Series) -> pd.Series:
        values = _numeric(series)
        return values.isna() | ((values > low) if strict else (values >= low))
    return pa.Check(check, error=error)


def _end_after_start(df: pd.DataFrame) -> pd.Series:
    start = pd.to_numeric(df["date_start"], errors="coerce")
    end = pd.to_numeric(df["date_end"], errors="coerce")
    return start.isna() | end.isna() | (end >= start)


def _color_complete(df: pd.DataFrame) -> pd.Series:
    present = df[["color_h", "color_s", "color_l"]].notna().sum(axis=1)
    return (present == 0) | (present == 3)


def build_schema() -> pa.DataFrameSchema:
    year_range = between(MIN_YEAR, CURRENT_YEAR, error="R6 year out of range")
    return pa.DataFrameSchema(
        columns={
            "artwork_id": pa.Column(
                "Int64", at_least(0, error="R1 id must be > 0", strict=True),
                nullable=False, coerce=True,
            ),
            "title": pa.Column(
                object, pa.Check(_not_blank, error="R2 title must not be blank"), nullable=False,
            ),
            "artwork_type_title": pa.Column(
                object,
                pa.Check.isin(config.ALLOWED_ARTWORK_TYPES, error="R3 artwork type not allowed"),
                nullable=False,
            ),
            "department_title": pa.Column(
                object, pa.Check(_not_blank, error="R4 department must not be blank"),
                nullable=False,
            ),
            "is_public_domain": pa.Column("boolean", nullable=False, coerce=True),
            "date_start": pa.Column("Int64", year_range, nullable=True, coerce=True),
            "date_end": pa.Column("Int64", year_range, nullable=True, coerce=True),
            "color_h": pa.Column(
                float, between(0, 360, error="R7 hue must be 0-360"),
                nullable=True, coerce=True,
            ),
            "color_s": pa.Column(
                float, between(0, 100, error="R7 saturation must be 0-100"),
                nullable=True, coerce=True,
            ),
            "color_l": pa.Column(
                float, between(0, 100, error="R7 lightness must be 0-100"),
                nullable=True, coerce=True,
            ),
            "colorfulness": pa.Column(
                float, at_least(0, error="R8 colorfulness must be >= 0"),
                nullable=True, coerce=True,
            ),
            "height_cm": pa.Column(
                float,
                between(0, 3000, error="R9 height must be in (0, 3000) cm", inclusive="neither"),
                nullable=True, coerce=True,
            ),
            "width_cm": pa.Column(
                float,
                between(0, 3000, error="R9 width must be in (0, 3000) cm", inclusive="neither"),
                nullable=True, coerce=True,
            ),
            "updated_at": pa.Column(
                object,
                [
                    pa.Check(_valid_datetime, error="R10 updated_at is not a valid date/time"),
                    pa.Check(_not_in_future, error="R10 updated_at is in the future"),
                ],
                nullable=False,
            ),
        },
        checks=[
            pa.Check(_end_after_start, error="R11 date_end is earlier than date_start"),
            pa.Check(_color_complete, error="R12 color h/s/l must be all present or all missing"),
        ],
        strict=False,  # other columns are allowed and kept
        name="AICPaintingSchema",
    )


# --------------------------------------------------------------------------- #
# 4. Run validation
# --------------------------------------------------------------------------- #
def _describe_failure(row: pd.Series) -> str:
    check = str(row["check"])
    column = row["column"] if pd.notna(row["column"]) else "row"
    if check == "not_nullable":
        check = "required value is missing"
    elif check.startswith("coerce_dtype"):
        check = f"wrong data type, cannot convert to {check[len('coerce_dtype'):].strip('()')}"
    elif check.startswith("dtype("):
        check = f"wrong data type, expected {check[len('dtype'):].strip('()')}"
    return f"{column}: {check} (value={row['failure_case']!r})"


def failures_by_row(failure_cases: pd.DataFrame) -> tuple[dict[int, list[str]], pd.DataFrame]:
    """Group Pandera failure cases by row index -> list of readable error messages."""
    cases = failure_cases.copy()
    row_level = cases[cases["index"].notna()].copy()
    schema_level = cases[cases["index"].isna()]
    # Failures without a row index are side effects of a failed type conversion
    # (e.g. comparing text with a number); the row itself is already reported.
    for _, case in schema_level.iterrows():
        logger.info("Schema-level note (%s / %s): %s", case["column"], case["check"],
                    str(case["failure_case"])[:120])
    # DataFrame-level checks are reported once per column -> keep one entry per row
    is_df_check = row_level["schema_context"] == "DataFrameSchema"
    row_level.loc[is_df_check, "column"] = None
    row_level.loc[is_df_check, "failure_case"] = "row values"
    row_level = row_level.drop_duplicates(subset=["index", "column", "check"])
    # A failed conversion is reported twice by Pandera (coerce_dtype + dtype) -> keep one
    checks = row_level["check"].astype(str)
    coerce_keys = set(zip(row_level.loc[checks.str.startswith("coerce_dtype"), "index"],
                          row_level.loc[checks.str.startswith("coerce_dtype"), "column"]))
    redundant = checks.str.startswith("dtype(") & pd.Series(
        [(i, c) in coerce_keys for i, c in zip(row_level["index"], row_level["column"])],
        index=row_level.index)
    row_level = row_level[~redundant]
    row_level["index"] = row_level["index"].astype(int)
    row_level["message"] = row_level.apply(_describe_failure, axis=1)

    errors: dict[int, list[str]] = {}
    for idx, message in zip(row_level["index"], row_level["message"]):
        errors.setdefault(idx, []).append(message)
    return errors, row_level


def validate(records: list[dict[str, Any]] | None = None) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Validate the consumed records. Returns (valid_dataframe, summary)."""
    config.ensure_directories()
    if records is None:
        records = load_json(config.CONSUMED_RECORDS_PATH)

    data = records_to_frame(records)
    n_real = len(data)
    if config.INJECT_TEST_RECORDS and n_real:
        test_rows = make_test_records(data.iloc[0].to_dict())
        save_json(test_rows.to_dict(orient="records"), config.TEST_RECORDS_PATH)
        data = pd.concat([data, test_rows], ignore_index=True)
    n_test = int(data["is_test_record"].astype(bool).sum())
    logger.info("Validating %d records (%d received from Kafka + %d test records) with %d rules",
                len(data), n_real, n_test, len(VALIDATION_RULES))

    schema = build_schema()
    try:
        schema.validate(data, lazy=True)  # lazy=True -> collect ALL errors
        errors_by_row: dict[int, list[str]] = {}
        failure_table = pd.DataFrame(columns=["index", "column", "check", "failure_case", "message"])
    except SchemaErrors as exc:
        errors_by_row, failure_table = failures_by_row(exc.failure_cases)

    invalid_mask = data.index.isin(list(errors_by_row))
    test_mask = data["is_test_record"].astype(bool)

    invalid = data[invalid_mask].copy()
    invalid["validation_errors"] = [" | ".join(errors_by_row[i]) for i in invalid.index]
    invalid["error_count"] = [len(errors_by_row[i]) for i in invalid.index]
    invalid.to_csv(config.INVALID_RECORDS_PATH, index_label="row_index", encoding="utf-8")

    failure_table.to_csv(config.VALIDATION_ERRORS_PATH, index=False, encoding="utf-8")

    # Valid = passed every rule AND not a test record. Second pass: the
    # remaining rows must pass the schema without any error (coerced types).
    valid_raw = data[~invalid_mask & ~test_mask]
    valid = schema.validate(valid_raw.copy(), lazy=False)
    valid.to_csv(config.VALID_RECORDS_PATH, index=False, encoding="utf-8")

    undetected_tests = data[test_mask & ~invalid_mask]
    if len(undetected_tests):
        logger.warning("%d test record(s) were NOT detected as invalid!", len(undetected_tests))

    check_counts = (
        failure_table.assign(rule=failure_table["message"].str.extract(r"(R\d+)")[0].fillna("type/required"))
        .groupby("rule").size().sort_values(ascending=False).to_dict()
        if len(failure_table) else {}
    )
    summary = {
        "validated_at": utc_now_iso(),
        "rules": VALIDATION_RULES,
        "records_received_from_kafka": n_real,
        "test_records_added": n_test,
        "records_validated": len(data),
        "valid_records": len(valid),
        "invalid_records_total": int(invalid_mask.sum()),
        "invalid_real_records": int((invalid_mask & ~test_mask).sum()),
        "invalid_test_records": int((invalid_mask & test_mask).sum()),
        "test_records_detected": f"{int((invalid_mask & test_mask).sum())}/{n_test}",
        "error_messages_total": len(failure_table),
        "errors_per_rule": check_counts,
        "errors_per_column": failure_table["column"].fillna("row-level check").value_counts().to_dict()
        if len(failure_table) else {},
        "handling_strategy": "invalid records are quarantined in invalid_records.csv "
                             "and excluded; test records are always excluded",
        "test_record_results": [
            {"test_case": data.at[i, "test_case"], "detected": i in errors_by_row,
             "errors": errors_by_row.get(i, [])}
            for i in data.index[test_mask]
        ],
    }
    save_json(summary, config.VALIDATION_SUMMARY_PATH)

    logger.info("VALIDATION DONE: valid=%d invalid=%d (real=%d, test=%d), test records detected %s",
                summary["valid_records"], summary["invalid_records_total"],
                summary["invalid_real_records"], summary["invalid_test_records"],
                summary["test_records_detected"])
    for result in summary["test_record_results"]:
        logger.info("  %s -> detected=%s", result["test_case"], result["detected"])
        for message in result["errors"]:
            logger.info("      - %s", message)
    return valid, summary


def main() -> None:
    argparse.ArgumentParser(description="Validate consumed records with Pandera").parse_args()
    validate()


if __name__ == "__main__":
    main()
