#!/usr/bin/env python3
"""Scrape HeavyFetish catalogs into static JSON files under data/.

Data layout (committed by the GitHub Actions workflow):
  data/catalogs.json              list of catalogs: id, name, url, count
  data/catalog/<id>.json          one catalog: {id, name, items: [...]}
  data/meta/hf/<bucket>.json      shard of: item id -> {p: pageURL, c: [catalog ids], ...snapshot}
  data/search/hf/<key>.json       shard of unique videos for title search

The meta shards are keyed by the last two digits of the video number. The
search shards are keyed by the first two letters of each title word (common
stop words are skipped). Each search row is [video number, title, poster]. So
one search or play request reads only a small file.

Catalogs = the home page plus every category on heavyfetish.com/categories/.
There is no page limit: every run refreshes page 1 and 2 of every catalog and
then keeps crawling the older pages (page 3, 4, ...) until the end of each
category. A small state file (data/crawl-state.json) remembers the next page
of each catalog, so a run that stops at its time budget continues next run.
New items are added to the saved catalog; old items are kept, so a catalog
holds every video the site listed in that category. A video that belongs to
several categories (tags) stays in every one of them.
Video pages are NOT fetched here. Streams are resolved later, only for the
title the user clicks.
"""

from __future__ import annotations

import html as html_lib
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

SITE = "https://heavyfetish.com"
HOME_URL = f"{SITE}/"
CATEGORIES_URL = f"{SITE}/categories/"
# Newest pages refreshed on every run (keeps the top of every catalog fresh).
FRESH_PAGES = 2
# Seconds one run may spend on the older pages (page 3 and up).
CRAWL_BUDGET_S = int(os.environ.get("CRAWL_BUDGET_SECONDS", "660"))
CRAWL_STATE = DATA_STATE = None  # set after DATA is defined
MAX_WORKERS = 8
TIMEOUT = 25

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
CRAWL_STATE = DATA / "crawl-state.json"
CATALOG_DIR = DATA / "catalog"
META_DIR = DATA / "meta"
SEARCH_DIR = DATA / "search"
SITE_PREFIX = "hf"
SEARCH_KEY_LEN = 2
# Must stay the same as STOP_WORDS in worker/src/index.js.
STOP_WORDS = frozenset(
    "the a an and or of in on at to for with from by as is are was were be been "
    "being it its this that these those he she his her him they them their we our "
    "you your i me my not no but so if then than too very just can will do does "
    "did have has had what when where who how all any out up down off over under into".split()
)

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
# The site sits behind a bot check (Bunny Shield). It serves normal pages to
# requests that look like a browser navigation and answers with a challenge
# page (HTTP 200, "data-pow") otherwise. Send the full browser header set.
BASE_HEADERS = {
    "User-Agent": UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Upgrade-Insecure-Requests": "1",
    "Referer": f"{SITE}/",
}

ITEM_RE = re.compile(r'<div[^>]*class="[^"]*\bhf-video-item\b[^"]*"[^>]*>', re.S)


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update(BASE_HEADERS)
    return session


SESSION = make_session()


def log(message: str) -> None:
    print(message, flush=True)


def is_challenge(html: str) -> bool:
    return "data-pow" in html and "bunny-shield" in html


def fetch_html(url: str) -> str:
    response = SESSION.get(url, timeout=TIMEOUT)
    response.raise_for_status()
    text = response.text
    if is_challenge(text):
        raise RuntimeError(f"bot check page: {url}")
    if "hf-video-item" not in text and "list-categories" not in text:
        raise RuntimeError(f"unexpected page (blocked or changed?): {url}")
    return text


def clean_text(value: str) -> str:
    return re.sub(r"\s+", " ", html_lib.unescape(re.sub(r"<[^>]+>", " ", value or ""))).strip()


def parse_duration(text: str) -> int:
    parts = [p.strip() for p in (text or "").split(":") if p.strip().isdigit()]
    if not parts:
        return 0
    total = 0
    for part in parts:
        total = total * 60 + int(part)
    return total


def parse_views(text: str) -> int:
    match = re.search(r"([\d.,]+)\s*([KMB])?", (text or "").upper().replace(",", ""))
    if not match:
        return 0
    value = float(match.group(1))
    suffix = match.group(2)
    if suffix == "K":
        value *= 1_000
    elif suffix == "M":
        value *= 1_000_000
    elif suffix == "B":
        value *= 1_000_000_000
    return round_views(int(value))


def round_views(views: int) -> int:
    """Keep 3 significant digits so the stored data stays stable between runs."""
    if views < 1000:
        return views
    magnitude = 10 ** (len(str(views)) - 3)
    return int(round(views / magnitude) * magnitude)


def parse_listing(html: str) -> list[dict]:
    """Extract the video cards from a listing page (home or category page)."""
    starts = [m.start() for m in ITEM_RE.finditer(html)]
    items: list[dict] = []
    seen: set[str] = set()
    for index, start in enumerate(starts):
        end = starts[index + 1] if index + 1 < len(starts) else min(len(html), start + 6000)
        block = html[start:end]

        link = re.search(r'<a\s+href="([^"]+)"', block)
        if not link:
            continue
        page_url = html_lib.unescape(link.group(1))
        if "/videos/" not in page_url:
            continue

        title_match = re.search(r'<a\s[^>]*?title="([^"]*)"', block, re.S) or re.search(
            r'<strong[^>]*class="title"[^>]*>(.*?)</strong>', block, re.S
        )
        title = clean_text(title_match.group(1)) if title_match else ""
        if not title:
            continue

        video_id = None
        id_match = re.search(r'data-fav-video-id="(\d+)"', block)
        if id_match:
            video_id = int(id_match.group(1))
        else:
            preview = re.search(r'/(\d+)/\1_preview\.mp4/', block)
            if preview:
                video_id = int(preview.group(1))
            else:
                path_id = re.search(r"/videos/(\d+)/", page_url)
                if path_id:
                    video_id = int(path_id.group(1))
        if not video_id:
            continue

        item_id = f"hf-video-{video_id}"
        if item_id in seen:
            continue

        poster = ""
        webp = re.search(r'data-webp="([^"]+)"', block) or re.search(r'data-original="(https?://[^"]+)"', block)
        if webp:
            poster = html_lib.unescape(webp.group(1)).split("?")[0]
        if not poster:
            image = re.search(r'(https://heavyfetish\.com/contents/videos_screenshots/[^"\s]+?\.jpg)', block)
            if image:
                poster = html_lib.unescape(image.group(1))

        duration_match = re.search(r'class="duration"[^>]*>([^<]+)<', block)
        views_match = re.search(r'class="views"[^>]*>([^<]+)<', block)
        rating_match = re.search(r'class="rating[^"]*"[^>]*>\s*([\d.]+)%', block)

        seen.add(item_id)
        items.append(
            {
                "id": item_id,
                "title": title,
                "poster": poster,
                "background": poster,
                "duration": parse_duration(duration_match.group(1) if duration_match else ""),
                "views": parse_views(views_match.group(1) if views_match else ""),
                "rating": int(float(rating_match.group(1))) if rating_match else 0,
                "created": 0,
                "uploader": "",
                "pageURL": page_url,
            }
        )
    return items


def slug_from_url(url: str) -> str:
    slug = url.rstrip("/").rsplit("/", 1)[-1].lower()
    return re.sub(r"[^a-z0-9]+", "-", slug).strip("-")


def saved_category_catalogs() -> list[dict]:
    """Category catalogs from the last good run (data/catalogs.json)."""
    try:
        saved = json.loads((DATA / "catalogs.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    catalogs = []
    for entry in saved:
        if not isinstance(entry, dict):
            continue
        catalog_id, name, url = entry.get("id"), entry.get("name"), entry.get("url")
        if catalog_id and catalog_id != "hf-home" and name and url:
            catalogs.append({"id": catalog_id, "name": name, "url": url})
    return catalogs


def get_category_catalogs() -> list[dict]:
    """Catalogs = every category on heavyfetish.com/categories/."""
    html = ""
    for attempt in range(1, 4):
        try:
            html = fetch_html(CATEGORIES_URL)
            if "list-categories" in html:
                break
        except Exception as error:  # noqa: BLE001
            log(f"WARN categories page fetch failed (attempt {attempt}/3): {error}")
            html = ""
        if attempt < 3:
            time.sleep(10)

    catalogs: list[dict] = []
    seen: set[str] = set()
    for match in re.finditer(
        r'<a\s+class="item"\s+href="(https://heavyfetish\.com/categories/[a-z0-9-]+/)"\s+title="([^"]*)"',
        html,
    ):
        url = html_lib.unescape(match.group(1))
        name = clean_text(match.group(2))
        slug = slug_from_url(url)
        catalog_id = f"hf-cat-{slug}"
        if not slug or not name or catalog_id in seen:
            continue
        seen.add(catalog_id)
        catalogs.append({"id": catalog_id, "name": name, "url": url})

    if not catalogs:
        saved = saved_category_catalogs()
        if saved:
            log(f"WARN categories page unusable, using {len(saved)} category URLs from the last run")
            return saved
        raise RuntimeError("no categories found on categories page")
    return catalogs


def page_url(catalog: dict, page: int) -> str:
    """URL of one listing page (1 = the catalog URL itself)."""
    if page <= 1:
        return catalog["url"]
    if catalog["id"] == "hf-home":
        return f"{SITE}/{page}/"
    return f"{catalog['url'].rstrip('/')}/{page}/"


def last_page_number(html: str, catalog: dict) -> int:
    """Highest page number shown by the listing's pager (1 when no pager)."""
    if catalog["id"] == "hf-home":
        pattern = r'href="(?:https?://heavyfetish\.com)?/(\d+)/'
    else:
        path = catalog["url"].rstrip("/").split("heavyfetish.com/", 1)[-1].strip("/")
        pattern = r'href="(?:https?://heavyfetish\.com)?/' + re.escape(path) + r'/(\d+)/'
    return max((int(match) for match in re.findall(pattern, html)), default=1)


def load_crawl_state() -> dict:
    try:
        state = json.loads(CRAWL_STATE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"next": {}, "last": {}}
    if not isinstance(state, dict):
        return {"next": {}, "last": {}}
    return {
        "next": state.get("next") if isinstance(state.get("next"), dict) else {},
        "last": state.get("last") if isinstance(state.get("last"), dict) else {},
    }


def write_if_changed(path: Path, obj) -> bool:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"
    if path.exists() and path.read_text(encoding="utf-8") == text:
        return False
    path.write_text(text, encoding="utf-8")
    return True


def write_shards(directory: Path, shards: dict, wrap) -> int:
    """Write one JSON file per shard and delete shard files no longer used."""
    directory.mkdir(parents=True, exist_ok=True)
    names = set()
    written = 0
    for key, value in shards.items():
        name = f"{key}.json"
        names.add(name)
        if write_if_changed(directory / name, wrap(value)):
            written += 1
    for stale in directory.glob("*.json"):
        if stale.name not in names:
            stale.unlink()
            log(f"removed stale shard {stale.parent.name}/{stale.name}")
    return written


def meta_bucket(item_id: str) -> str:
    """Bucket for the meta shard: the last two digits of the video number."""
    match = re.search(r"(\d{2})$", item_id)
    return match.group(1) if match else "xx"


def meta_snapshot(item: dict) -> dict:
    """Compact item fields, used when the title is no longer in any catalog."""
    return {
        "t": item.get("title") or "",
        "o": item.get("poster") or "",
        "b": item.get("background") or "",
        "d": item.get("created") or 0,
        "r": item.get("duration") or 0,
        "v": item.get("views") or 0,
        "u": item.get("uploader") or "",
        "g": item.get("rating") or 0,
    }


def search_keys(title: str) -> set[str]:
    """Search shard keys for a title: first two letters of each content word."""
    words = re.split(r"[^a-z0-9]+", (title or "").lower())
    return {
        word[:SEARCH_KEY_LEN]
        for word in words
        if len(word) >= SEARCH_KEY_LEN and word not in STOP_WORDS
    }


def search_row(item: dict) -> list:
    """Compact search row: [video number, title, poster]."""
    number = item["id"].rsplit("-", 1)[-1]
    try:
        number = int(number)
    except ValueError:
        pass
    return [number, item["title"], item.get("poster") or ""]


def main() -> int:
    started = time.time()
    deadline = started + CRAWL_BUDGET_S
    catalogs = [{"id": "hf-home", "name": "Home", "url": HOME_URL}]
    catalogs += get_category_catalogs()
    by_id = {catalog["id"]: catalog for catalog in catalogs}

    state = load_crawl_state()
    next_page = {cid: state["next"].get(cid, FRESH_PAGES + 1) for cid in by_id}
    last_page = {cid: state["last"].get(cid, 0) for cid in by_id}
    failures = 0

    def run(job):
        catalog_id, url = job
        try:
            return job, fetch_html(url), None
        except Exception as error:  # noqa: BLE001
            return job, None, error

    # ---- 1. Fresh pages (1..FRESH_PAGES) of every catalog.
    fresh_jobs = [
        (catalog["id"], page_url(catalog, page))
        for catalog in catalogs
        for page in range(1, FRESH_PAGES + 1)
    ]
    fresh_items: dict[str, list[dict]] = {}
    fresh_pages_ok: dict[str, int] = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        results = list(pool.map(run, fresh_jobs))
    for (catalog_id, url), html, error in results:
        if error is not None:
            failures += 1
            log(f"WARN listing failed: {url}: {error}")
            continue
        fresh_pages_ok[catalog_id] = fresh_pages_ok.get(catalog_id, 0) + 1
        if url == page_url(by_id[catalog_id], 1):
            found_last = last_page_number(html, by_id[catalog_id])
            last_page[catalog_id] = max(last_page.get(catalog_id, 0), found_last)
        bucket = fresh_items.setdefault(catalog_id, [])
        seen = {item["id"] for item in bucket}
        for item in parse_listing(html):
            if item["id"] in seen:
                continue
            seen.add(item["id"])
            bucket.append(item)

    # ---- 2. Older pages (page 3 and up), one page per round for every open
    # catalog, until all catalogs are done or the time budget is used up.
    deep_items: dict[str, list[dict]] = {}
    deep_seen: dict[str, set] = {}
    prev_page_ids: dict[str, set] = {}
    failed_this_run: set[str] = set()
    rounds = 0

    while time.time() < deadline:
        jobs = []
        for catalog in catalogs:
            catalog_id = catalog["id"]
            if catalog_id in failed_this_run:
                continue
            nxt = next_page[catalog_id]
            if nxt == -1:
                continue
            if last_page.get(catalog_id) and nxt > last_page[catalog_id]:
                next_page[catalog_id] = -1
                continue
            jobs.append((catalog_id, page_url(catalog, nxt)))
        if not jobs:
            break
        rounds += 1
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            results = list(pool.map(run, jobs))
        for (catalog_id, url), html, error in results:
            page_no = next_page[catalog_id]
            if error is not None:
                message = str(error)
                if "404" in message or "410" in message:
                    next_page[catalog_id] = -1
                    log(f"crawl {catalog_id}: end of catalog before page {page_no}")
                else:
                    failures += 1
                    failed_this_run.add(catalog_id)
                    log(f"WARN crawl failed: {url}: {error}")
                continue
            items = parse_listing(html)
            ids = {item["id"] for item in items}
            # Empty page, or the same page again (the pager clamps at the end).
            if not items or ids == prev_page_ids.get(catalog_id):
                next_page[catalog_id] = -1
                log(f"crawl {catalog_id}: end of catalog at page {page_no}")
                continue
            prev_page_ids[catalog_id] = ids
            seen = deep_seen.setdefault(catalog_id, set())
            target = deep_items.setdefault(catalog_id, [])
            added = 0
            for item in items:
                if item["id"] in seen:
                    continue
                seen.add(item["id"])
                target.append(item)
                added += 1
            next_page[catalog_id] = page_no + 1
            if last_page.get(catalog_id) and page_no >= last_page[catalog_id]:
                next_page[catalog_id] = -1
            if added:
                log(f"crawl {catalog_id}: page {page_no} +{added} videos")
        if time.time() >= deadline:
            break

    log(f"crawl rounds this run: {rounds}, used {int(time.time() - started)}s")

    # ---- 3. Merge: fresh pages first, then the saved catalog, then the new
    # older pages. Nothing is dropped: a video with several tags stays in every
    # category catalog it was listed in.
    output_catalogs = []
    kept_ids = set()
    meta_shards: dict[str, dict] = {}
    search_items: dict[str, dict] = {}

    for catalog in catalogs:
        catalog_id = catalog["id"]
        target = CATALOG_DIR / f"{catalog_id}.json"
        old_items: list[dict] = []
        if target.exists():
            try:
                old_items = json.loads(target.read_text(encoding="utf-8")).get("items") or []
            except (OSError, ValueError):
                old_items = []
        fresh = fresh_items.get(catalog_id, [])
        if not fresh_pages_ok.get(catalog_id) and old_items:
            # Every fresh page failed: keep the previous catalog file untouched.
            log(f"WARN catalog {catalog_id} has no fresh data, keeping old file")
            items = old_items
        else:
            by_item = {}
            items = []
            for item in fresh + old_items + deep_items.get(catalog_id, []):
                if item["id"] in by_item:
                    continue
                by_item[item["id"]] = item
                items.append(item)
        if not items:
            continue

        write_if_changed(
            target,
            {"id": catalog_id, "name": catalog["name"], "url": catalog["url"], "items": items},
        )
        kept_ids.add(catalog_id)
        output_catalogs.append(
            {"id": catalog_id, "name": catalog["name"], "url": catalog["url"], "count": len(items)}
        )
        fresh_ids = {item["id"] for item in fresh}
        for item in items:
            bucket = meta_shards.setdefault(meta_bucket(item["id"]), {})
            entry = bucket.setdefault(item["id"], {"p": item["pageURL"], "c": []})
            if catalog_id not in entry["c"]:
                entry["c"].append(catalog_id)
            # Snapshot and search row only for the current listing pages: the
            # older crawled pages stay in the catalog with id, page URL and
            # catalog ids only, so the repository stays small.
            if item["id"] in fresh_ids:
                if "t" not in entry:
                    entry.update(meta_snapshot(item))
                search_items.setdefault(item["id"], item)

    # Keep meta entries of titles that left the listing pages after the viewer
    # loaded them, so their details and stream lookup still work.
    previous_meta_dir = META_DIR / SITE_PREFIX
    if previous_meta_dir.exists():
        for path in sorted(previous_meta_dir.glob("*.json")):
            try:
                previous = json.loads(path.read_text(encoding="utf-8")).get("items") or {}
            except (OSError, ValueError):
                continue
            bucket = meta_shards.setdefault(path.stem, {})
            for item_id, entry in previous.items():
                bucket.setdefault(item_id, entry)

    # Remove catalog files that are no longer listed.
    if CATALOG_DIR.exists():
        for stale in CATALOG_DIR.glob("*.json"):
            if stale.stem not in kept_ids:
                stale.unlink()
                log(f"removed stale catalog {stale.name}")

    search_shards: dict[str, list[list]] = {}
    for item in search_items.values():
        row = search_row(item)
        for key in search_keys(item.get("title") or ""):
            search_shards.setdefault(key, []).append(row)
    for rows in search_shards.values():
        rows.sort(key=lambda row: (str(row[0]), row[1]))

    meta_shards = {
        key: dict(sorted(items.items())) for key, items in sorted(meta_shards.items())
    }

    write_if_changed(DATA / "catalogs.json", output_catalogs)
    write_shards(META_DIR / SITE_PREFIX, meta_shards, lambda items: {"items": items})
    write_shards(SEARCH_DIR / SITE_PREFIX, search_shards, lambda items: {"items": items})

    # Save the crawl state so the next run continues at the next page.
    write_if_changed(
        CRAWL_STATE,
        {
            "next": {cid: next_page.get(cid, FRESH_PAGES + 1) for cid in by_id},
            "last": {cid: last_page.get(cid, 0) for cid in by_id},
        },
    )

    total = sum(c["count"] for c in output_catalogs)
    biggest = max((len(v) for v in search_shards.values()), default=0)
    log(
        f"OK {len(output_catalogs)} catalogs, {total} catalog entries, "
        f"{len(search_items)} unique videos, {len(search_shards)} search shards "
        f"(largest {biggest} items), {failures} failed page(s)"
    )
    return 0

if __name__ == "__main__":
    sys.exit(main())
