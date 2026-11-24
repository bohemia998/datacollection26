"""
Stage 7 - Pipeline verification and data quality.

Collects the record counts produced by every stage, checks that they are
consistent, explains every difference and confirms that the database holds
exactly the cleaned dataset. Results: outputs/pipeline_verification.{json,md}

Run on its own:  python -m src.verify
"""
from __future__ import annotations

import argparse
import sqlite3
from contextlib import closing
from typing import Any

import pandas as pd

from src import config
from src.utils import load_json, save_json, utc_now_iso

logger = config.get_logger("verify")


def _safe_load(path) -> dict[str, Any]:
    try:
        return load_json(path)
    except FileNotFoundError:
        return {}


def verify() -> dict[str, Any]:
    collection = _safe_load(config.COLLECTION_META_PATH)
    producer = _safe_load(config.PRODUCER_SUMMARY_PATH)
    consumer = _safe_load(config.CONSUMER_SUMMARY_PATH)
    validation = _safe_load(config.VALIDATION_SUMMARY_PATH)
    cleaning = _safe_load(config.CLEANING_SUMMARY_PATH)
    idempotency = _safe_load(config.REPORTS_DIR / "idempotency_test.json")

    clean_df = pd.read_csv(config.CLEAN_CSV_PATH)
    with closing(sqlite3.connect(config.DB_PATH)) as connection:
        db_count = connection.execute("SELECT COUNT(*) FROM artworks").fetchone()[0]
        db_ids = {row[0] for row in connection.execute("SELECT artwork_id FROM artworks")}
        duplicate_ids = connection.execute(
            "SELECT COUNT(*) FROM (SELECT artwork_id FROM artworks GROUP BY artwork_id "
            "HAVING COUNT(*) > 1)").fetchone()[0]
    clean_ids = set(clean_df["artwork_id"].astype(int))
    test_ids = set()
    for record in (load_json(config.TEST_RECORDS_PATH) if config.TEST_RECORDS_PATH.exists() else []):
        try:
            test_ids.add(int(record["artwork_id"]))
        except (TypeError, ValueError):
            pass  # e.g. the "ABC" id of TEST-4 can never be an integer id

    counts = {
        "collected_from_api": collection.get("total_records"),
        "published_to_kafka": producer.get("messages_published"),
        "consumed_from_kafka": consumer.get("messages_consumed"),
        "test_records_added": validation.get("test_records_added"),
        "validated_total": validation.get("records_validated"),
        "valid_records": validation.get("valid_records"),
        "invalid_records_total": validation.get("invalid_records_total"),
        "invalid_real_records": validation.get("invalid_real_records"),
        "invalid_test_records": validation.get("invalid_test_records"),
        "records_after_cleaning": cleaning.get("rows_out"),
        "records_stored_in_sqlite": db_count,
    }

    checks = [
        ("At least 200 records collected", (counts["collected_from_api"] or 0) >= 200),
        ("Every collected record was published to Kafka",
         counts["published_to_kafka"] == counts["collected_from_api"]),
        ("Every published message was consumed",
         counts["consumed_from_kafka"] == counts["published_to_kafka"]),
        ("At least 200 messages published and consumed",
         min(counts["published_to_kafka"] or 0, counts["consumed_from_kafka"] or 0) >= 200),
        ("Validated = consumed + test records",
         counts["validated_total"] == (counts["consumed_from_kafka"] or 0) + (counts["test_records_added"] or 0)),
        ("Valid + invalid = validated",
         (counts["valid_records"] or 0) + (counts["invalid_records_total"] or 0) == counts["validated_total"]),
        ("All test records detected as invalid",
         counts["invalid_test_records"] == counts["test_records_added"]),
        ("No test record reached the cleaned dataset",
         not (clean_ids & test_ids) and not clean_df["title"].astype(str).str.startswith("[TEST").any()),
        ("Stored records = cleaned records", db_count == counts["records_after_cleaning"]),
        ("Database contains exactly the cleaned artwork ids", db_ids == clean_ids),
        ("No duplicate artwork_id in the database", duplicate_ids == 0),
        ("Repeated loading creates no duplicates and changes nothing",
         bool(idempotency.get("passed"))),
    ]

    handling = cleaning.get("missing_handling", {})
    explanations = [
        f"API -> Kafka: {counts['collected_from_api']} collected vs {counts['published_to_kafka']} "
        f"published ({producer.get('messages_failed', 0)} failed deliveries).",
        f"Kafka producer -> consumer: {counts['published_to_kafka']} published vs "
        f"{counts['consumed_from_kafka']} consumed ({consumer.get('messages_failed', 0)} messages "
        f"could not be deserialised; stop reason: {consumer.get('stop_reason')}).",
        f"Validation: {counts['test_records_added']} deliberately invalid test records were added, "
        f"so {counts['validated_total']} records were validated. "
        f"{counts['invalid_real_records']} real records failed at least one rule and were "
        f"quarantined; all {counts['invalid_test_records']} test records were rejected.",
        f"Cleaning: {counts['valid_records']} valid -> {counts['records_after_cleaning']} clean "
        f"records ({cleaning.get('exact_duplicates_removed', 0)} exact duplicates, "
        f"{cleaning.get('id_duplicates_removed', 0)} repeated ids and "
        f"{handling.get('date_start_missing_rows_dropped', 0)} rows without a start year removed).",
        f"SQLite: {db_count} rows stored = {counts['records_after_cleaning']} cleaned records "
        f"(PRIMARY KEY on artwork_id + UPSERT).",
    ]

    result = {
        "verified_at": utc_now_iso(),
        "counts": counts,
        "checks": [{"check": name, "passed": bool(ok)} for name, ok in checks],
        "all_checks_passed": all(ok for _, ok in checks),
        "explanations": explanations,
    }
    save_json(result, config.REPORTS_DIR / "pipeline_verification.json")

    lines = ["# Pipeline verification", "", f"Verified: {result['verified_at']}", "",
             "## Record counts per stage", "", "| Stage | Records |", "|---|---:|"]
    lines += [f"| {k.replace('_', ' ')} | {v} |" for k, v in counts.items()]
    lines += ["", "## Checks", "", "| Check | Result |", "|---|---|"]
    lines += [f"| {c['check']} | {'PASS' if c['passed'] else 'FAIL'} |" for c in result["checks"]]
    lines += ["", "## Why the counts differ", ""] + [f"- {e}" for e in explanations]
    (config.REPORTS_DIR / "pipeline_verification.md").write_text("\n".join(lines), encoding="utf-8")

    logger.info("=" * 70)
    logger.info("PIPELINE VERIFICATION")
    for key, value in counts.items():
        logger.info("  %-28s %s", key, value)
    for check in result["checks"]:
        logger.info("  [%s] %s", "PASS" if check["passed"] else "FAIL", check["check"])
    logger.info("ALL CHECKS PASSED" if result["all_checks_passed"] else "SOME CHECKS FAILED")
    logger.info("=" * 70)
    return result


def main() -> None:
    argparse.ArgumentParser(description="Verify record counts across all stages").parse_args()
    verify()


if __name__ == "__main__":
    main()
