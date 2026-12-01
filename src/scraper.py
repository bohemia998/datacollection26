"""Step 1 - scraping.

AniList (anilist.co) is a single-page application written in Vue. The HTML the
server sends is almost empty: the list of anime and every detail page are built
in the browser by JavaScript after GraphQL requests. That is why plain
requests + BeautifulSoup sees nothing and we need a real browser (Playwright).

How the scraper works
1. Open the "Popular anime" search page.
2. Scroll down again and again. Each scroll makes the site load the next batch
   of cards (infinite scroll). We wait until new cards actually appear instead
   of sleeping a fixed time.
3. Collect the links /anime/<id>/<slug>/ until we have TARGET_ITEMS ids.
4. Open each detail page, wait for the sidebar to be rendered and read every
   "label: value" pair from it (Format, Episodes, Studios, Genres ...).
5. Save everything as raw JSON. No cleaning here: raw data stays raw.
"""
import argparse
import json
import logging
import random
import re
import time
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import TimeoutError as PlaywrightTimeout
from playwright.sync_api import sync_playwright

from src import config

log = logging.getLogger(__name__)

ANIME_LINK_RE = re.compile(r"^/anime/(\d+)(?:/|$)")
CARD_LINKS_JS = "els => els.map(e => e.getAttribute('href'))"

# JavaScript run inside the detail page. It returns the title, description,
# tags and a dictionary of every sidebar field. Reading the sidebar as
# label/value pairs keeps the scraper working even if AniList adds or removes
# a field.
DETAIL_JS = """
() => {
    const text = el => (el ? el.innerText.trim() : null);
    const fields = {};
    document.querySelectorAll('.data-set').forEach(ds => {
        const label = text(ds.querySelector('.type'));
        const value = text(ds.querySelector('.value'));
        if (label) fields[label] = value;
    });
    const h1 = document.querySelector('.header .content h1') || document.querySelector('h1');
    const tags = Array.from(document.querySelectorAll('.tags .tag .name'))
        .map(t => t.innerText.trim()).filter(Boolean);
    return {
        title_h1: text(h1),
        description: text(document.querySelector('.header .description') ||
                          document.querySelector('.description')),
        tags: tags,
        fields: fields,
    };
}
"""


def _launch(playwright):
    kwargs = {"headless": config.HEADLESS}
    if config.CHROME_PATH:
        kwargs["executable_path"] = config.CHROME_PATH
    browser = playwright.chromium.launch(**kwargs)
    context = browser.new_context(
        user_agent=config.USER_AGENT,
        viewport={"width": 1366, "height": 900},
        locale="en-US",
    )
    context.set_default_timeout(config.PAGE_TIMEOUT_MS)
    return browser, context


def _anime_ids_on_page(page):
    """Return {id: href} for every /anime/<id>/ link currently in the DOM."""
    found = {}
    for href in page.eval_on_selector_all("a[href*='/anime/']", CARD_LINKS_JS):
        match = ANIME_LINK_RE.match(href or "")
        if match:
            found.setdefault(int(match.group(1)), href)
    return found


def collect_anime_links(page, target):
    """Scroll the search page until `target` unique anime links are loaded."""
    url = config.BASE_URL + config.SEARCH_PATH
    log.info("Opening search page %s", url)
    page.goto(url, wait_until="domcontentloaded")
    # The cards do not exist in the server HTML - wait until Vue renders them.
    page.wait_for_selector("a[href*='/anime/']", state="attached")

    links = {}
    no_growth = 0
    for scroll in range(1, config.MAX_SCROLLS + 1):
        links.update(_anime_ids_on_page(page))
        log.info("Scroll %d: %d unique anime links", scroll, len(links))
        if len(links) >= target:
            break

        cards_before = page.locator("a[href*='/anime/']").count()
        page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
        try:
            # Wait for the next batch instead of sleeping a fixed time.
            page.wait_for_function(
                "n => document.querySelectorAll(\"a[href*='/anime/']\").length > n",
                arg=cards_before,
                timeout=10_000,
            )
            no_growth = 0
        except PlaywrightTimeout:
            no_growth += 1
            log.warning("No new cards after scroll %d (%d/3)", scroll, no_growth)
            if no_growth >= 3:
                log.warning("Page stopped loading new cards, stopping scroll")
                break

    if len(links) < target:
        log.warning("Only %d links collected (target %d)", len(links), target)
    return dict(list(links.items())[:target])


def scrape_detail(page, anime_id, href, attempts=3):
    """Open one anime page and return its raw fields, or None after retries."""
    url = config.BASE_URL + href
    for attempt in range(1, attempts + 1):
        try:
            page.goto(url, wait_until="domcontentloaded")
            page.wait_for_selector(".data-set .value", state="attached")
            data = page.evaluate(DETAIL_JS)
            data.update(
                anilist_id=anime_id,
                url=url,
                scraped_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
            )
            return data
        except PlaywrightTimeout:
            log.warning("Timeout on %s (attempt %d/%d)", url, attempt, attempts)
            # a timeout usually means the site's rate limit (1-minute block) was hit
            time.sleep(30 * attempt)
    # Keep the HTML of the failed page so the selectors can be checked later.
    config.DEBUG_DIR.mkdir(parents=True, exist_ok=True)
    (config.DEBUG_DIR / f"failed_{anime_id}.html").write_text(page.content(), encoding="utf-8")
    log.error("Giving up on %s", url)
    return None


def scrape(output_path, target=config.TARGET_ITEMS):
    """Run the whole scrape and write raw JSON. Returns the output path."""
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    started = time.time()

    with sync_playwright() as p:
        browser, context = _launch(p)
        page = context.new_page()
        try:
            links = collect_anime_links(page, target)
            log.info("Collected %d links, now opening detail pages", len(links))

            records, failed = [], 0
            for i, (anime_id, href) in enumerate(links.items(), start=1):
                record = scrape_detail(page, anime_id, href)
                if record is None:
                    failed += 1
                else:
                    records.append(record)
                if i % 25 == 0 or i == len(links):
                    log.info("Detail pages: %d/%d done, %d failed", i, len(links), failed)
                time.sleep(random.uniform(*config.DELAY_RANGE))
        finally:
            context.close()
            browser.close()

    output_path.write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding="utf-8")
    log.info(
        "Scraping finished: %d records saved to %s in %.0f s (%d failed)",
        len(records), output_path, time.time() - started, failed,
    )
    if not records:
        raise RuntimeError("Scraper returned 0 records - check the selectors in data/debug/")
    return str(output_path)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Scrape anime from anilist.co")
    parser.add_argument("--output", default=str(config.RAW_DIR / "anime_raw.json"))
    parser.add_argument("--target", type=int, default=config.TARGET_ITEMS)
    args = parser.parse_args()
    scrape(args.output, args.target)
