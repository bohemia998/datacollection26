"""
Stage 1 - Data collection from the Art Institute of Chicago (AIC) public API.

Endpoint : GET https://api.artic.edu/api/v1/artworks/search
Auth     : none (anonymous users are limited to 60 requests per minute)

The search endpoint accepts an Elasticsearch query. We pass the whole request
as one URL-encoded JSON string in the `params` parameter (the method
recommended in the API documentation):

    {
      "query":  {"bool": {"must": [
                    {"term":  {"artwork_type_id": 1}},              # paintings only
                    {"range": {"date_start": {"gte": 1500, "lt": 1700}}}
                ]}},
      "sort":   [{"id": "asc"}],      # stable order -> reproducible pages
      "fields": ["id", "title", ...], # only the columns we need
      "limit":  100,                  # records per page (API maximum)
      "page":   1
    }

One query is sent per historical era (stratified sampling), so the dataset
contains paintings from every period. The original responses are saved
unchanged to data/raw_artworks.json (and flattened to data/raw_data.csv)
before any cleaning happens.

Run on its own:  python -m src.api_client --records-per-era 200
"""
from __future__ import annotations

import argparse
import json
import math
import time
from typing import Any

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src import config
from src.utils import save_json, utc_now_iso

logger = config.get_logger("api_client")


class APICollectionError(RuntimeError):
    """Raised when the API did not return enough usable data."""


def build_session() -> requests.Session:
    """HTTP session with automatic retries for temporary errors (429 / 5xx)."""
    retry = Retry(
        total=config.API_MAX_RETRIES,
        backoff_factor=2,  # waits 2s, 4s, 8s between retries
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    session.headers.update(
        {"AIC-User-Agent": config.API_USER_AGENT, "Accept": "application/json"}
    )
    return session


def build_query(start_year: int | None, end_year: int | None) -> dict[str, Any]:
    """Elasticsearch query: paintings whose `date_start` lies in [start, end)."""
    must: list[dict[str, Any]] = [{"term": {"artwork_type_id": config.API_ARTWORK_TYPE_ID}}]
    year_range: dict[str, int] = {}
    if start_year is not None:
        year_range["gte"] = start_year
    if end_year is not None:
        year_range["lt"] = end_year
    if year_range:
        must.append({"range": {"date_start": year_range}})
    return {"bool": {"must": must}}


def fetch_page(
    session: requests.Session,
    query: dict[str, Any],
    page: int,
    limit: int,
    use_sort: bool = True,
) -> dict[str, Any]:
    """Request one page of search results and return the decoded JSON body.

    Raises requests.HTTPError for unsuccessful status codes and ValueError for
    responses that are not valid JSON or do not have the expected structure.
    """
    request_params: dict[str, Any] = {
        "query": query,
        "fields": config.API_FIELDS,
        "limit": limit,
        "page": page,
    }
    if use_sort:
        request_params["sort"] = [{"id": "asc"}]

    url = config.API_BASE_URL + config.API_ENDPOINT
    response = session.get(
        url,
        params={"params": json.dumps(request_params, separators=(",", ":"))},
        timeout=config.API_TIMEOUT_SEC,
    )
    if response.status_code != 200:
        raise requests.HTTPError(
            f"HTTP {response.status_code} for page {page}: {response.text[:200]}",
            response=response,
        )
    try:
        body = response.json()
    except ValueError as exc:
        raise ValueError(f"Response for page {page} is not valid JSON") from exc
    if not isinstance(body.get("data"), list) or "pagination" not in body:
        raise ValueError(f"Unexpected response structure for page {page}: keys={list(body)}")
    return body


def collect_era(
    session: requests.Session,
    era_name: str,
    start_year: int | None,
    end_year: int | None,
    records_per_era: int,
    state: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Collect up to `records_per_era` paintings for one era (several pages)."""
    query = build_query(start_year, end_year)
    limit = min(config.API_PAGE_LIMIT, records_per_era)
    pages_needed = math.ceil(records_per_era / limit)
    records: list[dict[str, Any]] = []
    era_meta: dict[str, Any] = {
        "era": era_name,
        "date_start_gte": start_year,
        "date_start_lt": end_year,
        "total_available": None,
        "pages_requested": 0,
        "records_collected": 0,
        "failed_pages": [],
    }

    for page in range(1, pages_needed + 1):
        era_meta["pages_requested"] += 1
        try:
            body = fetch_page(session, query, page, limit, use_sort=state["use_sort"])
        except requests.HTTPError as exc:
            # Fallback: if the server rejects the `sort` clause, retry once without it.
            if state["use_sort"] and exc.response is not None and exc.response.status_code in (400, 500):
                logger.warning("Server rejected sorted query (%s); retrying without sort.", exc)
                state["use_sort"] = False
                try:
                    body = fetch_page(session, query, page, limit, use_sort=False)
                except (requests.RequestException, ValueError) as exc2:
                    logger.error("[%s] page %d failed: %s", era_name, page, exc2)
                    era_meta["failed_pages"].append({"page": page, "error": str(exc2)})
                    continue
            else:
                logger.error("[%s] page %d failed: %s", era_name, page, exc)
                era_meta["failed_pages"].append({"page": page, "error": str(exc)})
                continue
        except (requests.Timeout, requests.ConnectionError) as exc:
            logger.error("[%s] page %d network error: %s", era_name, page, exc)
            era_meta["failed_pages"].append({"page": page, "error": str(exc)})
            continue
        except (requests.RequestException, ValueError) as exc:
            logger.error("[%s] page %d failed: %s", era_name, page, exc)
            era_meta["failed_pages"].append({"page": page, "error": str(exc)})
            continue
        finally:
            time.sleep(config.API_DELAY_SEC)  # be polite: <= 1 request per second

        page_records = body["data"]
        era_meta["total_available"] = body["pagination"].get("total")
        records.extend(page_records)
        logger.info(
            "[%s] page %d -> %d records (available in API: %s)",
            era_name, page, len(page_records), era_meta["total_available"],
        )
        if len(page_records) < limit:  # last page reached
            break

    records = records[:records_per_era]
    era_meta["records_collected"] = len(records)
    return records, era_meta


def flatten_for_csv(records: list[dict[str, Any]]) -> pd.DataFrame:
    """Flatten nested JSON (color, dimensions_detail) into a table for raw_data.csv."""
    frame = pd.json_normalize(records, sep="_")
    for column in frame.columns:
        # lists (e.g. dimensions_detail) are stored as JSON text in the CSV
        if frame[column].map(lambda v: isinstance(v, (list, dict))).any():
            frame[column] = frame[column].map(
                lambda v: json.dumps(v, ensure_ascii=False) if isinstance(v, (list, dict)) else v
            )
    return frame


def collect(records_per_era: int | None = None) -> list[dict[str, Any]]:
    """Run the full collection and save raw data. Returns the list of records."""
    config.ensure_directories()
    records_per_era = records_per_era or config.API_RECORDS_PER_ERA
    session = build_session()
    state = {"use_sort": True}
    started = utc_now_iso()
    all_records: list[dict[str, Any]] = []
    eras_meta: list[dict[str, Any]] = []

    logger.info(
        "Collecting paintings from %s%s (%d eras x up to %d records)",
        config.API_BASE_URL, config.API_ENDPOINT, len(config.ERA_STRATA), records_per_era,
    )
    for era_name, start_year, end_year in config.ERA_STRATA:
        era_records, era_meta = collect_era(
            session, era_name, start_year, end_year, records_per_era, state
        )
        for record in era_records:
            record["_collection_era"] = era_name  # which query returned the record
        all_records.extend(era_records)
        eras_meta.append(era_meta)

    metadata = {
        "source": "Art Institute of Chicago Public API",
        "documentation": "https://api.artic.edu/docs",
        "endpoint": config.API_BASE_URL + config.API_ENDPOINT,
        "method": "GET",
        "request_parameters": {
            "params.query": "bool.must = [term artwork_type_id=%d, range date_start per era]"
            % config.API_ARTWORK_TYPE_ID,
            "params.sort": [{"id": "asc"}] if state["use_sort"] else "not used",
            "params.fields": config.API_FIELDS,
            "params.limit": min(config.API_PAGE_LIMIT, records_per_era),
            "params.page": "1..N per era",
            "header AIC-User-Agent": config.API_USER_AGENT,
        },
        "records_per_era_requested": records_per_era,
        "started_at": started,
        "finished_at": utc_now_iso(),
        "eras": eras_meta,
        "total_records": len(all_records),
        "failed_pages_total": sum(len(e["failed_pages"]) for e in eras_meta),
    }

    if len(all_records) < config.MIN_RECORDS:
        save_json(metadata, config.COLLECTION_META_PATH)
        raise APICollectionError(
            f"Only {len(all_records)} records collected (minimum {config.MIN_RECORDS}). "
            "Check your internet connection and logs/pipeline.log."
        )

    # Preserve the original data exactly as received (never modified later).
    save_json(all_records, config.RAW_JSON_PATH)
    flatten_for_csv(all_records).to_csv(config.RAW_CSV_PATH, index=False, encoding="utf-8")
    save_json(metadata, config.COLLECTION_META_PATH)

    logger.info("Collected %d records in total", len(all_records))
    logger.info("Raw data saved: %s and %s", config.RAW_JSON_PATH.name, config.RAW_CSV_PATH.name)
    return all_records


def main() -> None:
    parser = argparse.ArgumentParser(description="Collect paintings from the AIC API")
    parser.add_argument(
        "--records-per-era", type=int, default=config.API_RECORDS_PER_ERA,
        help="max records per era (default: %(default)s)",
    )
    args = parser.parse_args()
    collect(args.records_per_era)


if __name__ == "__main__":
    main()
