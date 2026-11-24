"""Unit tests for the Pandera validation stage (run: python -m pytest -q)."""
import pandas as pd

from src.validator import build_schema, failures_by_row, make_test_records, records_to_frame
from pandera.errors import SchemaErrors

VALID_RECORD = {
    "id": 11, "title": "Self-Portrait", "artist_display": "Walter Shirlaw (American, 1838-1909)",
    "artist_title": "Walter Shirlaw", "date_start": 1878, "date_end": 1878,
    "dimensions_detail": [{"height": 70, "width": 53}], "artwork_type_title": "Painting",
    "department_title": "Arts of the Americas", "is_public_domain": True, "colorfulness": 0.0,
    "color": {"h": 38, "s": 26, "l": 41}, "updated_at": "2026-10-01T21:34:13-05:00",
}


def validate(frame: pd.DataFrame) -> dict:
    try:
        build_schema().validate(frame, lazy=True)
        return {}
    except SchemaErrors as exc:
        return failures_by_row(exc.failure_cases)[0]


def test_valid_record_passes():
    assert validate(records_to_frame([VALID_RECORD])) == {}


def test_every_test_record_is_detected():
    base = records_to_frame([VALID_RECORD])
    frame = pd.concat([base, make_test_records(base.iloc[0].to_dict())], ignore_index=True)
    errors = validate(frame)
    assert 0 not in errors                       # the real record stays valid
    assert set(errors) == {1, 2, 3, 4}           # all four test records are invalid


def test_end_before_start_is_rejected():
    record = dict(VALID_RECORD, date_start=1900, date_end=1800)
    errors = validate(records_to_frame([record]))
    assert any("R11" in message for message in errors[0])


def test_wrong_type_does_not_hide_other_errors():
    bad_type = dict(VALID_RECORD, id=12, date_start="nineteenth century")
    future = dict(VALID_RECORD, id=13, date_start=2999, date_end=2999)
    errors = validate(records_to_frame([VALID_RECORD, bad_type, future]))
    assert 1 in errors and 2 in errors and 0 not in errors
