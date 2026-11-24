"""
Stage 6 - Exploratory Data Analysis (EDA) and visualisation.

The data is read back FROM THE SQLITE DATABASE (not from the CSV), which also
proves that the database contains the expected processed data.

Research questions
  RQ1  How are the collected paintings distributed across eras, departments and places?
  RQ2  Which dominant colours prevail in each era (warm vs cool)?
  RQ3  Did saturation, lightness and colourfulness change over time?
  RQ4  Did paintings become bigger, and how are size and colour related?

Outputs
  figures/fig1 ... fig7 (*.png)
  outputs/eda_summary.md  and  outputs/eda_summary.json (numbers used in the report)

Run on its own:  python -m src.analysis
"""
from __future__ import annotations

import argparse
import sqlite3
from contextlib import closing
from typing import Any

import matplotlib

matplotlib.use("Agg")  # no window needed - figures are saved to files
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import seaborn as sns  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

from src import config  # noqa: E402
from src.cleaner import COLOR_FAMILY_ORDER, ERA_LABELS  # noqa: E402
from src.utils import load_json, save_json, utc_now_iso  # noqa: E402

logger = config.get_logger("analysis")

# Chart style: thin marks, recessive grid, text in neutral ink (never in series colours)
TEXT = "#0b0b0b"
TEXT_2 = "#52514e"
GRID = "#e4e3df"
SURFACE = "#fcfcfb"
BLUE = "#2a78d6"
ORANGE = "#eb6834"
# Colour families are drawn in the colour they name (the data IS colour)
FAMILY_COLORS = {
    "Red": "#c0392b", "Orange": "#e67e22", "Brown": "#7b4a2a", "Yellow": "#e3b62a",
    "Green": "#3f8f3f", "Cyan": "#2bb5b8", "Blue": "#2f5fb3", "Purple": "#7b4fa3",
    "Pink": "#d96aa0", "Neutral": "#9a9890", "Unknown": "#d9d8d2",
}
DIVERGING = LinearSegmentedColormap.from_list("blue_gray_red", [BLUE, "#f0efec", "#e34948"])


def set_style() -> None:
    sns.set_theme(style="whitegrid")
    plt.rcParams.update({
        "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
        "axes.edgecolor": GRID, "grid.color": GRID, "grid.linewidth": 0.8,
        "axes.labelcolor": TEXT_2, "xtick.color": TEXT_2, "ytick.color": TEXT_2,
        "text.color": TEXT, "axes.titleweight": "bold", "axes.titlesize": 13,
        "axes.titlecolor": TEXT, "axes.labelsize": 10.5, "font.size": 10,
        "legend.frameon": False, "figure.dpi": 110, "savefig.dpi": 150,
    })


def load_from_database() -> pd.DataFrame:
    query = """
        SELECT a.*, d.department_title
        FROM artworks AS a
        JOIN departments AS d ON d.department_pk = a.department_pk
    """
    with closing(sqlite3.connect(config.DB_PATH)) as connection:
        df = pd.read_sql_query(query, connection)
    df["era"] = pd.Categorical(df["era"], categories=ERA_LABELS, ordered=True)
    df["updated_at"] = pd.to_datetime(df["updated_at"], utc=True)
    for column in ("is_public_domain", "is_on_view", "is_colorful", "colorfulness_imputed"):
        df[column] = df[column].astype("boolean")
    return df


def save(fig: plt.Figure, name: str) -> str:
    path = config.FIGURES_DIR / name
    fig.tight_layout()
    fig.savefig(path, bbox_inches="tight")
    plt.close(fig)
    logger.info("Figure saved: figures/%s", name)
    return f"figures/{name}"


# --------------------------------------------------------------------------- #
# Figures
# --------------------------------------------------------------------------- #
def fig_era_distribution(df: pd.DataFrame) -> str:
    """RQ1: sample size per era next to the number of paintings available in the API."""
    sample = df["era"].value_counts().reindex(ERA_LABELS, fill_value=0)
    available = pd.Series(dtype=float)
    try:
        meta = load_json(config.COLLECTION_META_PATH)
        available = pd.Series({e["era"]: e["total_available"] for e in meta["eras"]}).reindex(ERA_LABELS)
    except (FileNotFoundError, KeyError):
        pass

    fig, axes = plt.subplots(1, 2, figsize=(12, 4.6))
    if available.notna().any():
        axes[0].bar(ERA_LABELS, available.fillna(0), color=BLUE, width=0.6)
        for x, value in enumerate(available.fillna(0)):
            axes[0].text(x, value, f"{int(value):,}", ha="center", va="bottom", fontsize=9, color=TEXT_2)
        axes[0].set_title("Paintings available in the AIC collection")
    else:
        axes[0].text(0.5, 0.5, "API totals not available", ha="center", transform=axes[0].transAxes)
    axes[0].set_xlabel("Era (by date_start)")
    axes[0].set_ylabel("Number of paintings (API pagination.total)")

    axes[1].bar(ERA_LABELS, sample, color=BLUE, width=0.6)
    for x, value in enumerate(sample):
        axes[1].text(x, value, str(int(value)), ha="center", va="bottom", fontsize=9, color=TEXT_2)
    axes[1].set_title("Paintings in the cleaned dataset (stratified sample)")
    axes[1].set_xlabel("Era (by date_start)")
    axes[1].set_ylabel("Number of paintings")
    for ax in axes:
        ax.tick_params(axis="x", rotation=25)
        ax.grid(axis="x", visible=False)
    return save(fig, "fig1_paintings_per_era.png")


def fig_color_family_by_era(df: pd.DataFrame) -> str:
    """RQ2: share of dominant colour families per era (from the pivot table)."""
    known = df[df["color_family"] != "Unknown"]
    pivot = pd.pivot_table(known, index="era", columns="color_family", values="artwork_id",
                           aggfunc="count", fill_value=0, observed=False)
    pivot = pivot[[c for c in COLOR_FAMILY_ORDER if c in pivot.columns]]
    share = pivot.div(pivot.sum(axis=1).replace(0, np.nan), axis=0) * 100

    fig, ax = plt.subplots(figsize=(12, 5.2))
    left = np.zeros(len(share))
    for family in share.columns:
        values = share[family].fillna(0).to_numpy()
        ax.barh(share.index.astype(str), values, left=left, color=FAMILY_COLORS[family],
                edgecolor=SURFACE, linewidth=2, label=family, height=0.65)
        for y, (start, width) in enumerate(zip(left, values)):
            if width >= 7:  # direct labels only where they fit
                ax.text(start + width / 2, y, f"{width:.0f}%", ha="center", va="center",
                        fontsize=8.5, color="white" if family not in ("Yellow", "Neutral") else TEXT)
        left += values
    ax.invert_yaxis()
    ax.set_xlim(0, 100)
    ax.set_xlabel("Share of paintings with a known dominant colour (%)")
    ax.set_ylabel("Era")
    ax.set_title("Dominant colour family of paintings by era")
    ax.legend(ncol=5, loc="upper center", bbox_to_anchor=(0.5, -0.14))
    ax.grid(axis="y", visible=False)
    return save(fig, "fig2_color_family_by_era.png")


def fig_color_timeline(df: pd.DataFrame) -> str:
    """RQ2/RQ3: every painting placed by year and hue, drawn in its own dominant colour."""
    data = df.dropna(subset=["color_h", "hex_color"])
    shown = data[data["date_start"] >= 1200]
    hidden = len(data) - len(shown)
    fig, ax = plt.subplots(figsize=(12, 5.2))
    ax.scatter(shown["date_start"], shown["color_h"], c=shown["hex_color"],
               s=18 + shown["color_s"].fillna(0) * 0.6, alpha=0.9,
               edgecolors=SURFACE, linewidths=0.6)
    ax.set_ylim(-5, 365)
    ax.set_yticks([0, 30, 60, 120, 180, 240, 300, 360])
    ax.set_yticklabels(["0 red", "30 orange", "60 yellow", "120 green", "180 cyan",
                        "240 blue", "300 magenta", "360 red"])
    note = f"; {hidden} paintings dated before 1200 not shown" if hidden else ""
    ax.set_xlabel(f"Year the painting was started (date_start)  -  dot size = saturation{note}")
    ax.set_ylabel("Hue of the dominant colour (degrees)")
    ax.set_title("Colour timeline: each dot is one painting, drawn in its dominant colour")
    return save(fig, "fig3_color_timeline.png")


def fig_saturation_lightness(df: pd.DataFrame) -> str:
    """RQ3: distribution of saturation and lightness per era (melted long format)."""
    long = df.melt(id_vars=["era"], value_vars=["color_s", "color_l"],
                   var_name="metric", value_name="value").dropna(subset=["value"])
    long["metric"] = long["metric"].map({"color_s": "Saturation", "color_l": "Lightness"})
    fig, ax = plt.subplots(figsize=(12, 5))
    sns.boxplot(data=long, x="era", y="value", hue="metric", order=ERA_LABELS,
                palette={"Saturation": BLUE, "Lightness": ORANGE}, width=0.6,
                fliersize=2, linewidth=1, ax=ax)
    ax.set_xlabel("Era")
    ax.set_ylabel("Value of the dominant colour (0-100)")
    ax.set_title("Saturation and lightness of the dominant colour by era")
    ax.legend(title=None, loc="upper left", bbox_to_anchor=(1.0, 1.0))
    ax.grid(axis="x", visible=False)
    return save(fig, "fig4_saturation_lightness_by_era.png")


def fig_colorfulness_by_department(df: pd.DataFrame) -> str:
    """RQ1/RQ3: mean colourfulness per department (top 10 by count)."""
    stats = (df.groupby("department_title")
               .agg(paintings=("artwork_id", "count"), mean_cf=("colorfulness", "mean"))
               .sort_values("paintings", ascending=False).head(10)
               .sort_values("mean_cf"))
    fig, ax = plt.subplots(figsize=(11, 5.2))
    ax.barh(stats.index, stats["mean_cf"], color=BLUE, height=0.6)
    for y, (value, count) in enumerate(zip(stats["mean_cf"], stats["paintings"])):
        ax.text(value, y, f"  {value:.1f}  (n={count})", va="center", fontsize=9, color=TEXT_2)
    ax.set_xlim(0, stats["mean_cf"].max() * 1.25)
    ax.set_xlabel("Mean colorfulness score (AIC image analysis)")
    ax.set_ylabel("")
    ax.set_title("Which museum departments hold the most colourful paintings?")
    ax.grid(axis="y", visible=False)
    return save(fig, "fig5_colorfulness_by_department.png")


def fig_size_by_era(df: pd.DataFrame) -> str:
    """RQ4: painting area per era (log scale)."""
    data = df.dropna(subset=["area_cm2"])
    data = data[data["area_cm2"] > 0]
    fig, ax = plt.subplots(figsize=(12, 5))
    sns.boxplot(data=data, x="era", y="area_cm2", order=ERA_LABELS, color=BLUE, width=0.55,
                fliersize=2, linewidth=1, ax=ax, boxprops={"alpha": 0.85})
    ax.set_yscale("log")
    medians = data.groupby("era", observed=False)["area_cm2"].median().reindex(ERA_LABELS)
    ax.set_xticks(range(len(ERA_LABELS)))
    ax.set_xticklabels([f"{era}\nmedian {m / 10000:.2f} m²" if pd.notna(m) else era
                        for era, m in zip(ERA_LABELS, medians)])
    ax.set_xlabel("Era")
    ax.set_ylabel("Area, height x width (cm², log scale)")
    ax.set_title("Did paintings get bigger over time?")
    ax.grid(axis="x", visible=False)
    return save(fig, "fig6_size_by_era.png")


def fig_correlation(df: pd.DataFrame) -> tuple[str, pd.DataFrame]:
    """Correlation (Spearman) between numeric features."""
    columns = {"date_start": "Year", "color_h": "Hue", "color_s": "Saturation",
               "color_l": "Lightness", "colorfulness": "Colorfulness",
               "log10_area": "log10(Area)", "aspect_ratio": "Aspect ratio"}
    corr = df[list(columns)].rename(columns=columns).corr(method="spearman").round(2)
    fig, ax = plt.subplots(figsize=(8, 6.5))
    mask = np.triu(np.ones_like(corr, dtype=bool), k=1)
    sns.heatmap(corr, mask=mask, cmap=DIVERGING, vmin=-1, vmax=1, annot=True, fmt=".2f",
                linewidths=2, linecolor=SURFACE, cbar_kws={"label": "Spearman correlation"},
                annot_kws={"color": TEXT, "fontsize": 9}, ax=ax)
    ax.set_title("Correlation between numeric features")
    ax.grid(False)
    return save(fig, "fig7_correlation_heatmap.png"), corr


# --------------------------------------------------------------------------- #
# Statistics + findings (computed, never typed by hand)
# --------------------------------------------------------------------------- #
def compute_statistics(df: pd.DataFrame, corr: pd.DataFrame) -> dict[str, Any]:
    numeric_cols = ["date_start", "color_h", "color_s", "color_l", "colorfulness",
                    "height_cm", "width_cm", "area_cm2", "aspect_ratio", "artwork_age_years"]
    categorical_cols = ["era", "department_title", "color_family", "color_temperature",
                        "orientation", "size_category", "medium_category", "artist_nationality",
                        "place_of_origin"]
    describe = df[numeric_cols].describe().T.round(2)
    categorical = {
        c: {"unique": int(df[c].nunique()), "top": str(df[c].mode().iat[0]),
            "top_count": int((df[c] == df[c].mode().iat[0]).sum()),
            "top5": {str(k): int(v) for k, v in df[c].value_counts().head(5).items()}}
        for c in categorical_cols
    }
    known = df[df["color_family"] != "Unknown"]
    by_era = known.groupby("era", observed=True).agg(
        with_color_data=("artwork_id", "count"),
        top_color=("color_family", lambda s: s.value_counts().idxmax()),
        top_color_share=("color_family", lambda s: round(s.value_counts(normalize=True).iat[0] * 100, 1)),
        warm_share=("color_temperature", lambda s: round((s == "Warm").mean() * 100, 1)),
        median_saturation=("color_s", "median"),
        median_lightness=("color_l", "median"),
    )
    by_era.insert(0, "paintings", df.groupby("era", observed=True)["artwork_id"].count())
    by_era["median_colorfulness"] = df.groupby("era", observed=True)["colorfulness"].median().round(2)
    by_era["median_area_m2"] = (df.groupby("era", observed=True)["area_cm2"].median() / 10000).round(3)
    by_era = by_era.reset_index()
    by_era["era"] = by_era["era"].astype(str)

    def corr_value(a: str, b: str) -> float:
        return float(corr.loc[a, b]) if a in corr.index and b in corr.columns else float("nan")

    first, last = by_era.iloc[0], by_era.iloc[-1]
    findings = [
        f"The cleaned dataset contains {len(df)} paintings from {df['department_title'].nunique()} "
        f"departments, created between {int(df['date_start'].min())} and {int(df['date_start'].max())}.",
        f"The most common dominant colour family overall is {categorical['color_family']['top']} "
        f"({categorical['color_family']['top_count']} paintings); "
        f"{(df['color_family'] == 'Unknown').sum()} paintings have no colour data.",
        f"Warm dominant colours make up {first['warm_share']}% of paintings in '{first['era']}' "
        f"and {last['warm_share']}% in '{last['era']}'.",
        f"Median saturation changes from {first['median_saturation']:.1f} ('{first['era']}') to "
        f"{last['median_saturation']:.1f} ('{last['era']}'); median lightness from "
        f"{first['median_lightness']:.1f} to {last['median_lightness']:.1f}.",
        f"Median colourfulness: {first['median_colorfulness']} in '{first['era']}' vs "
        f"{last['median_colorfulness']} in '{last['era']}'.",
        f"Median painting area grows from {first['median_area_m2']} m2 ('{first['era']}') to "
        f"{last['median_area_m2']} m2 ('{last['era']}').",
        f"Spearman correlation year vs saturation = {corr_value('Year', 'Saturation'):.2f}, "
        f"year vs lightness = {corr_value('Year', 'Lightness'):.2f}, "
        f"year vs log10(area) = {corr_value('Year', 'log10(Area)'):.2f}.",
        f"{df['is_public_domain'].mean() * 100:.1f}% of the paintings are in the public domain; "
        f"{df['is_on_view'].mean() * 100:.1f}% are currently on view in the museum.",
    ]
    return {
        "generated_at": utc_now_iso(),
        "shape": {"rows": int(df.shape[0]), "columns": int(df.shape[1])},
        "dtypes": {c: str(t) for c, t in df.dtypes.items()},
        "describe_numeric": describe.reset_index().rename(columns={"index": "column"}).to_dict(orient="records"),
        "categorical": categorical,
        "by_era": by_era.to_dict(orient="records"),
        "correlation_spearman": corr.to_dict(),
        "findings": findings,
    }


def write_markdown(stats: dict[str, Any], figures: list[str]) -> None:
    lines = ["# EDA summary", "", f"Generated: {stats['generated_at']}", "",
             f"Dataset shape: **{stats['shape']['rows']} rows x {stats['shape']['columns']} columns**",
             "", "## Descriptive statistics (numeric)", "",
             pd.DataFrame(stats["describe_numeric"]).to_markdown(index=False), "",
             "## Categorical columns", ""]
    for column, info in stats["categorical"].items():
        lines.append(f"- **{column}**: {info['unique']} unique values; top = {info['top']} "
                     f"({info['top_count']}); top-5 = {info['top5']}")
    lines += ["", "## Grouped analysis by era", "",
              pd.DataFrame(stats["by_era"]).to_markdown(index=False), "",
              "## Key findings", ""] + [f"{i}. {f}" for i, f in enumerate(stats["findings"], 1)]
    lines += ["", "## Figures", ""] + [f"- ![]({'../' + f})" for f in figures]
    (config.REPORTS_DIR / "eda_summary.md").write_text("\n".join(lines), encoding="utf-8")


def analyze() -> dict[str, Any]:
    config.ensure_directories()
    set_style()
    df = load_from_database()
    logger.info("EDA on %d rows x %d columns loaded from SQLite", *df.shape)
    figures = [
        fig_era_distribution(df),
        fig_color_family_by_era(df),
        fig_color_timeline(df),
        fig_saturation_lightness(df),
        fig_colorfulness_by_department(df),
        fig_size_by_era(df),
    ]
    corr_fig, corr = fig_correlation(df)
    figures.append(corr_fig)
    stats = compute_statistics(df, corr)
    stats["figures"] = figures
    save_json(stats, config.REPORTS_DIR / "eda_summary.json")
    write_markdown(stats, figures)
    for finding in stats["findings"]:
        logger.info("FINDING: %s", finding)
    return stats


def main() -> None:
    argparse.ArgumentParser(description="Exploratory data analysis and figures").parse_args()
    analyze()


if __name__ == "__main__":
    main()
