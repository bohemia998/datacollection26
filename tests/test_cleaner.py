"""Unit tests for src/cleaner.py. Run from the project folder: python -m pytest -v"""
import pandas as pd
import pytest

from src import cleaner


# Small parsing helpers

@pytest.mark.parametrize("raw, expected", [
    ("84%", 84),
    ("1,234,567", 1234567),
    ("12", 12),
    ("n/a", None),
    ("", None),
    (None, None),
])
def test_to_int(raw, expected):
    assert cleaner.to_int(raw) == expected


@pytest.mark.parametrize("raw, expected", [
    ("24 mins", 24),
    ("1 hour, 30 mins", 90),
    ("2 hours", 120),
    ("unknown", None),
    (None, None),
])
def test_duration_to_minutes(raw, expected):
    assert cleaner.duration_to_minutes(raw) == expected


@pytest.mark.parametrize("raw, expected", [
    ("Apr 7, 2013", "2013-04-07"),
    ("Apr 2013", "2013-04-01"),
    ("2013", "2013-01-01"),
    ("not a date", None),
    (None, None),
])
def test_to_iso_date(raw, expected):
    assert cleaner.to_iso_date(raw) == expected


def test_split_season():
    assert cleaner.split_season("Spring 2013") == ("SPRING", 2013)
    assert cleaner.split_season("Monsoon 2013") == (None, None)
    assert cleaner.split_season(None) == (None, None)


def test_to_category():
    assert cleaner.to_category("TV Short") == "TV_SHORT"
    assert cleaner.to_category("Not Yet Released") == "NOT_YET_RELEASED"
    assert cleaner.to_category(None) is None


def test_normalize_text_collapses_spaces_and_fullwidth():
    assert cleaner.normalize_text("  Attack   on\nTitan ") == "Attack on Titan"
    assert cleaner.normalize_text("ＡＢＣ") == "ABC"  # NFKC turns full-width letters into normal ones
    assert cleaner.normalize_text("   ") is None


def test_split_list_removes_repeats_and_nan():
    assert cleaner.split_list("Action\nDrama\naction") == ["Action", "Drama"]
    assert cleaner.split_list(float("nan")) == []
    assert cleaner.split_list(None) == []


# Full clean() on tiny fake records

def make_record(anilist_id, **fields):
    base = {
        "Format": "TV", "Episodes": "24", "Episode Duration": "24 mins", "Status": "Finished",
        "Start Date": "Apr 7, 2013", "Season": "Spring 2013", "Weighted Score": "85%",
        "Mean Score": "84%", "Popularity": "1,000", "Favorites": "50", "Studios": "WIT STUDIO",
        "Source": "Manga", "Genres": "Action\nDrama", "Romaji": "Romaji title",
        "English": "English title",
    }
    base.update(fields)
    return {
        "anilist_id": anilist_id, "url": f"https://anilist.co/anime/{anilist_id}/",
        "scraped_at": "2026-12-01T10:00:00+00:00", "title_h1": "H1 title",
        "description": "A story. (Source: Crunchyroll)", "tags": ["Shounen", "Gore"],
        "fields": base,
    }


def run_clean(records):
    return cleaner.clean(cleaner.flatten(records))


def test_clean_converts_types():
    df, _ = run_clean([make_record(1)])
    row = df.iloc[0]
    assert row["average_score"] == 85          # "Weighted Score" is mapped to average_score
    assert row["popularity"] == 1000
    assert row["start_date"] == "2013-04-07"
    assert row["season"] == "SPRING" and row["season_year"] == 2013
    assert row["format"] == "TV" and row["status"] == "FINISHED"
    assert row["description"] == "A story."    # the "(Source: ...)" credit is removed
    assert row["genres"] == "Action; Drama"
    assert row["tags"] == "Gore; Shounen" or row["tags"] == "Shounen; Gore"


def test_clean_removes_duplicates_and_keeps_latest():
    old = make_record(1, Popularity="100")
    old["scraped_at"] = "2026-11-30T10:00:00+00:00"
    new = make_record(1, Popularity="200")
    df, report = run_clean([old, new])
    assert len(df) == 1
    assert df.iloc[0]["popularity"] == 200
    assert report["duplicates_removed"] == 1


def test_clean_invalid_values_become_null_and_are_counted():
    df, report = run_clean([make_record(1, **{"Weighted Score": "150%", "Episodes": "0"})])
    row = df.iloc[0]
    assert pd.isna(row["average_score"])
    assert pd.isna(row["episodes"])
    assert report["invalid_values_set_to_null"]["scores_out_of_range"] == 1
    assert report["invalid_values_set_to_null"]["episodes_not_positive"] == 1


def test_clean_uses_romaji_when_no_english_title():
    df, _ = run_clean([make_record(1, English=None)])
    assert df.iloc[0]["title"] == "Romaji title"


def test_clean_release_date_of_movies_is_used_as_start_date():
    rec = make_record(1)
    del rec["fields"]["Start Date"]
    rec["fields"]["Release Date"] = "Aug 8, 2020"
    df, _ = run_clean([rec])
    assert df.iloc[0]["start_date"] == "2020-08-08"


def test_clean_derived_columns():
    df, _ = run_clean([
        make_record(1),                                  # finished, 24 x 24 = 576
        make_record(2, Status="Releasing", Episodes=None),  # still airing, no episode count
    ])
    first = df[df["anilist_id"] == 1].iloc[0]
    second = df[df["anilist_id"] == 2].iloc[0]
    assert first["is_finished"] == 1 and first["total_minutes"] == 576
    assert second["is_finished"] == 0 and pd.isna(second["total_minutes"])


def test_clean_missing_format_becomes_unknown():
    df, _ = run_clean([make_record(1, Format=None)])
    assert df.iloc[0]["format"] == "UNKNOWN"


def test_clean_report_has_null_counts_for_every_column():
    df, report = run_clean([make_record(1)])
    assert set(report["null_count_per_column"]) == set(cleaner.OUTPUT_COLUMNS)
    assert report["clean_rows"] == 1


def test_split_list_keeps_commas_inside_synonyms():
    raw = "Клинок, рассекающий демонов\nKimetsu no Yaiba"
    assert cleaner.split_list(raw, sep="\n") == ["Клинок, рассекающий демонов", "Kimetsu no Yaiba"]
