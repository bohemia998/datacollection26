"""Step 5 - analysis of the loaded data.

Reads the tables from data/output.db (not from the CSV, so it also checks that
the database really holds the data) and writes:

  reports/fig1_top_genres.png         10 most common genres
  reports/fig2_score_by_format.png    average score per format (TV, Movie, ...)
  reports/fig3_titles_by_year.png     how many popular titles came out each year
  reports/fig4_score_vs_popularity.png  is a more popular anime also rated higher?
  reports/fig5_top_studios.png        studios with the most titles
  reports/fig6_score_by_source.png    average score by source material (Manga, Original ...)
  reports/fig7_episodes_vs_popularity.png  do longer anime have more fans?
  reports/fig8_top_tags.png           10 most common tags
  reports/fig9_popularity_growth.png  biggest popularity gain between the last two daily snapshots
                                      (only when the database has 2 or more snapshots)
  reports/summary.md / summary.json   the key numbers in text form

Runs as the last task of the Airflow DAG, or alone:
    python -m src.analysis
"""
import argparse
import json
import logging
import sqlite3
from datetime import datetime, timezone

import matplotlib

matplotlib.use("Agg")  # no screen inside Airflow / Docker
import matplotlib.pyplot as plt
import pandas as pd

from src import config

log = logging.getLogger(__name__)

BLUE = "#2a78d6"
GREY = "#52514e"


def read_data(db_path):
    conn = sqlite3.connect(db_path)
    try:
        anime = pd.read_sql_query("SELECT * FROM anime", conn)
        genres = pd.read_sql_query(
            "SELECT g.name AS genre, a.average_score, a.popularity "
            "FROM anime_genres ag "
            "JOIN genres g ON g.genre_id = ag.genre_id "
            "JOIN anime a ON a.anilist_id = ag.anilist_id",
            conn,
        )
        snapshots = pd.read_sql_query(
            "SELECT snapshot_date, COUNT(*) AS titles FROM anime_history "
            "GROUP BY snapshot_date ORDER BY snapshot_date",
            conn,
        )
        try:  # a database made before the tags table existed has no anime_tags
            tags = pd.read_sql_query(
                "SELECT t.name AS tag FROM anime_tags at JOIN tags t ON t.tag_id = at.tag_id", conn)
        except (sqlite3.OperationalError, pd.errors.DatabaseError):
            tags = pd.DataFrame({"tag": []})
        history = pd.read_sql_query(
            "SELECT h.anilist_id, a.title, h.snapshot_date, h.popularity "
            "FROM anime_history h JOIN anime a ON a.anilist_id = h.anilist_id", conn)
    finally:
        conn.close()
    return anime, genres, snapshots, tags, history


def _save(fig, name):
    config.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    path = config.REPORTS_DIR / name
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)
    log.info("Chart saved: %s", path)
    return str(path)


def chart_top_genres(genres):
    counts = genres["genre"].value_counts().head(10).sort_values()
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.barh(counts.index, counts.values, color=BLUE)
    for y, value in enumerate(counts.values):
        ax.text(value, y, f" {value}", va="center", color=GREY, fontsize=9)
    ax.set_title("10 most common genres among popular anime")
    ax.set_xlabel("Number of titles")
    return _save(fig, "fig1_top_genres.png")


def chart_score_by_format(anime):
    stats = (anime.dropna(subset=["average_score"])
                  .groupby("format")["average_score"].agg(["mean", "count"])
                  .sort_values("mean"))
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.barh(stats.index, stats["mean"], color=BLUE)
    for y, (mean, count) in enumerate(zip(stats["mean"], stats["count"])):
        ax.text(mean, y, f" {mean:.1f}  (n={count})", va="center", color=GREY, fontsize=9)
    ax.set_xlim(0, 100)
    ax.set_title("Average score by format")
    ax.set_xlabel("Average score (0-100)")
    return _save(fig, "fig2_score_by_format.png")


def chart_titles_by_year(anime):
    years = anime["season_year"].dropna().astype(int).value_counts().sort_index()
    fig, ax = plt.subplots(figsize=(9, 4.5))
    ax.bar(years.index, years.values, color=BLUE, width=0.8)
    ax.set_title("Popular anime by release year")
    ax.set_xlabel("Year")
    ax.set_ylabel("Number of titles")
    return _save(fig, "fig3_titles_by_year.png")


def chart_score_vs_popularity(anime):
    data = anime.dropna(subset=["average_score", "popularity"])
    corr = data["popularity"].corr(data["average_score"], method="spearman")
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.scatter(data["popularity"], data["average_score"], s=18, alpha=0.6, color=BLUE)
    ax.set_xscale("log")
    ax.set_title(f"Score vs popularity (Spearman correlation = {corr:.2f})")
    ax.set_xlabel("Popularity (users who added the title, log scale)")
    ax.set_ylabel("Average score")
    return _save(fig, "fig4_score_vs_popularity.png"), corr


def chart_top_studios(anime):
    counts = anime["main_studio"].dropna().value_counts().head(10).sort_values()
    if counts.empty:
        return None
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.barh(counts.index, counts.values, color=BLUE)
    for y, value in enumerate(counts.values):
        ax.text(value, y, f" {value}", va="center", color=GREY, fontsize=9)
    ax.set_title("Studios with the most popular titles")
    ax.set_xlabel("Number of titles")
    return _save(fig, "fig5_top_studios.png")


def chart_score_by_source(anime):
    data = anime.dropna(subset=["average_score", "source"])
    stats = data.groupby("source")["average_score"].agg(["mean", "count"])
    stats = stats[stats["count"] >= 3].sort_values("mean")  # a mean of 1-2 titles is noise
    if stats.empty:
        return None
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.barh(stats.index, stats["mean"], color=BLUE)
    for y, (mean, count) in enumerate(zip(stats["mean"], stats["count"])):
        ax.text(mean, y, f" {mean:.1f}  (n={count})", va="center", color=GREY, fontsize=9)
    ax.set_xlim(0, 100)
    ax.set_title("Average score by source material (at least 3 titles)")
    ax.set_xlabel("Average score (0-100)")
    return _save(fig, "fig6_score_by_source.png")


def chart_episodes_vs_popularity(anime):
    data = anime.dropna(subset=["episodes", "popularity"])
    if data.empty:
        return None, float("nan")
    corr = data["episodes"].corr(data["popularity"], method="spearman")
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.scatter(data["episodes"], data["popularity"], s=18, alpha=0.6, color=BLUE)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_title(f"Episodes vs popularity (Spearman correlation = {corr:.2f})")
    ax.set_xlabel("Episodes (log scale)")
    ax.set_ylabel("Popularity (log scale)")
    return _save(fig, "fig7_episodes_vs_popularity.png"), corr


def chart_top_tags(tags):
    counts = tags["tag"].value_counts().head(10).sort_values()
    if counts.empty:
        return None
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.barh(counts.index, counts.values, color=BLUE)
    for y, value in enumerate(counts.values):
        ax.text(value, y, f" {value}", va="center", color=GREY, fontsize=9)
    ax.set_title("10 most common tags among popular anime")
    ax.set_xlabel("Number of titles")
    return _save(fig, "fig8_top_tags.png")


def chart_popularity_growth(history):
    """Needs two daily snapshots: compares the last two days and shows the biggest gains."""
    days = sorted(history["snapshot_date"].unique())
    if len(days) < 2:
        log.info("Growth chart skipped: only %d snapshot day(s) in anime_history, need 2", len(days))
        return None
    prev_day, last_day = days[-2], days[-1]
    prev = history[history["snapshot_date"] == prev_day].set_index("anilist_id")["popularity"]
    last = history[history["snapshot_date"] == last_day].set_index("anilist_id")
    gain = (last["popularity"] - prev.reindex(last.index)).dropna()
    top = last.loc[gain.sort_values(ascending=False).head(10).index, "title"]
    values = gain.loc[top.index]
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.barh(top.values[::-1], values.values[::-1], color=BLUE)
    ax.set_title(f"Biggest popularity gain, {prev_day} to {last_day}")
    ax.set_xlabel("New users who added the title")
    return _save(fig, "fig9_popularity_growth.png")


def summarize(anime, genres, snapshots, corr, tags, corr_episodes):
    scored = anime.dropna(subset=["average_score"])
    genre_stats = genres.dropna(subset=["average_score"]).groupby("genre")["average_score"].agg(["mean", "count"])
    genre_stats = genre_stats[genre_stats["count"] >= 10].sort_values("mean", ascending=False)
    top_rated = scored.sort_values("average_score", ascending=False).head(5)
    studio_counts = anime["main_studio"].dropna().value_counts()
    source_stats = scored.dropna(subset=["source"]).groupby("source")["average_score"].agg(["mean", "count"])
    source_stats = source_stats[source_stats["count"] >= 3].sort_values("mean", ascending=False)
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "titles": int(len(anime)),
        "titles_with_score": int(len(scored)),
        "mean_average_score": round(float(scored["average_score"].mean()), 1),
        "most_common_format": str(anime["format"].mode().iat[0]),
        "most_common_genre": str(genres["genre"].mode().iat[0]),
        "best_rated_genre_min10": (
            f"{genre_stats.index[0]} ({genre_stats['mean'].iat[0]:.1f})" if len(genre_stats) else None
        ),
        "year_range": [int(anime["season_year"].min()), int(anime["season_year"].max())],
        "spearman_popularity_vs_score": round(float(corr), 2),
        "spearman_episodes_vs_popularity": round(float(corr_episodes), 2),
        "top_studio": (
            f"{studio_counts.index[0]} ({studio_counts.iat[0]} titles)" if len(studio_counts) else None
        ),
        "best_rated_source_min3": (
            f"{source_stats.index[0]} ({source_stats['mean'].iat[0]:.1f})" if len(source_stats) else None
        ),
        "most_common_tag": str(tags["tag"].mode().iat[0]) if len(tags) else None,
        "finished_titles": int(anime["is_finished"].fillna(0).sum()),
        "total_watch_time_hours": round(float(anime["total_minutes"].sum()) / 60, 1),
        "history_snapshots": snapshots.to_dict(orient="records"),
        "top5_by_score": [
            {"title": t, "average_score": int(s)}
            for t, s in zip(top_rated["title"], top_rated["average_score"])
        ],
    }


def write_summary(summary, charts):
    config.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    (config.REPORTS_DIR / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    lines = [
        "# AniList pipeline - analysis summary", "",
        f"Generated: {summary['generated_at']}", "",
        f"- Titles in the database: **{summary['titles']}** ({summary['titles_with_score']} with a score)",
        f"- Mean average score: **{summary['mean_average_score']}**",
        f"- Most common format: **{summary['most_common_format']}**",
        f"- Most common genre: **{summary['most_common_genre']}**",
        f"- Best-rated genre (at least 10 titles): **{summary['best_rated_genre_min10']}**",
        f"- Release years: {summary['year_range'][0]}-{summary['year_range'][1]}",
        f"- Spearman correlation popularity vs score: **{summary['spearman_popularity_vs_score']}**",
        f"- Spearman correlation episodes vs popularity: **{summary['spearman_episodes_vs_popularity']}**",
        f"- Studio with the most titles: **{summary['top_studio']}**",
        f"- Best-rated source material (at least 3 titles): **{summary['best_rated_source_min3']}**",
        f"- Most common tag: **{summary['most_common_tag']}**",
        f"- Finished titles: **{summary['finished_titles']}**, total watch time of the collection: **{summary['total_watch_time_hours']} hours**",
        f"- Daily snapshots in anime_history: {len(summary['history_snapshots'])}",
        "", "## Top 5 by average score", "",
    ]
    lines += [f"{i}. {t['title']} - {t['average_score']}" for i, t in enumerate(summary["top5_by_score"], 1)]
    lines += ["", "## Charts", ""] + [f"![]({path.split('/')[-1]})" for path in charts]
    (config.REPORTS_DIR / "summary.md").write_text("\n".join(lines), encoding="utf-8")


def run(db_path=config.DB_PATH):
    anime, genres, snapshots, tags, history = read_data(db_path)
    log.info("Analysis on %d titles from %s", len(anime), db_path)
    charts = [chart_top_genres(genres), chart_score_by_format(anime), chart_titles_by_year(anime)]
    scatter, corr = chart_score_vs_popularity(anime)
    charts.append(scatter)
    ep_chart, corr_episodes = chart_episodes_vs_popularity(anime)
    charts += [chart_top_studios(anime), chart_score_by_source(anime), ep_chart,
               chart_top_tags(tags), chart_popularity_growth(history)]
    charts = [c for c in charts if c]  # skip charts that had no data
    summary = summarize(anime, genres, snapshots, corr, tags, corr_episodes)
    write_summary(summary, charts)
    for key in ("titles", "mean_average_score", "most_common_genre", "best_rated_genre_min10",
                "spearman_popularity_vs_score"):
        log.info("ANALYSIS | %s: %s", key, summary[key])
    log.info("ANALYSIS DONE: %d charts and summary in %s", len(charts), config.REPORTS_DIR)
    return str(config.REPORTS_DIR / "summary.md")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Charts and key numbers from the SQLite database")
    parser.add_argument("--db", default=str(config.DB_PATH))
    args = parser.parse_args()
    run(args.db)
