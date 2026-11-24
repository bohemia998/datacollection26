"""Unit tests for NumPy helpers of the cleaning stage."""
import numpy as np
import pandas as pd

from src.cleaner import classify_color_family, hsl_to_hex, normalize_text, parse_artist


def test_hsl_to_hex_primary_colours():
    result = hsl_to_hex(np.array([0, 120, 240]), np.array([100, 100, 100]), np.array([50, 50, 50]))
    assert list(result) == ["#ff0000", "#00ff00", "#0000ff"]


def test_color_family():
    h = pd.Series([0.0, 30.0, 30.0, 220.0, 100.0, np.nan])
    s = pd.Series([80.0, 80.0, 60.0, 70.0, 5.0, np.nan])
    l = pd.Series([50.0, 60.0, 25.0, 50.0, 50.0, np.nan])
    assert list(classify_color_family(h, s, l)) == ["Red", "Orange", "Brown", "Blue", "Neutral", "Unknown"]


def test_normalize_text():
    assert normalize_text("  Oil   on\tcanvas ") == "Oil on canvas"
    assert pd.isna(normalize_text("   "))


def test_parse_artist():
    parsed = parse_artist(pd.Series(["Claude Monet (French, 1840–1926)", "Unknown maker"]))
    assert parsed.loc[0, "nationality"] == "French"
    assert parsed.loc[0, "birth"] == 1840 and parsed.loc[0, "death"] == 1926
    assert pd.isna(parsed.loc[1, "birth"])
