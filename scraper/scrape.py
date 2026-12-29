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
Each catalog fetches page 1 and page 2 of its listing (24 items per page).
Video pages are NOT fetched here. Streams are resolved later, only for the
title the user clicks.
"""

from __future__ import annotations

import html as html_lib
import json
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
PAGES_PER_CATALOG = 2
MAX_WORKERS = 6
TIMEOUT = 25

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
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


def page_urls(catalog: dict) -> list[str]:
    """Page 1..N URLs for a listing."""
    base = catalog["url"].rstrip("/")
    urls = [catalog["url"]]
    for page in range(2, PAGES_PER_CATALOG + 1):
        urls.append(f"{base}/{page}/")
    return urls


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
    home_urls = page_urls({"url": HOME_URL})
    catalogs = [{"id": "hf-home", "name": "Home", "url": HOME_URL}]
    catalogs += get_category_catalogs()

    # Home stays first; the genre catalogs are alphabetical.
    catalogs = catalogs[:1] + sorted(
        catalogs[1:], key=lambda entry: (entry["name"].casefold(), entry["id"])
    )

    # Fetch every listing page in a small thread pool.
    jobs = []
    for catalog in catalogs:
        urls = home_urls if catalog["id"] == "hf-home" else page_urls(catalog)
        for page_url in urls:
            jobs.append((catalog["id"], page_url))

    results: dict[tuple[str, str], list[dict]] = {}
    failures = 0

    def run(job):
        catalog_id, page_url = job
        try:
            return job, parse_listing(fetch_html(page_url)), None
        except Exception as error:  # noqa: BLE001
            return job, [], error

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        for (catalog_id, page_url), items, error in pool.map(run, jobs):
            if error is not None:
                failures += 1
                log(f"WARN listing failed: {page_url}: {error}")
                continue
            results[(catalog_id, page_url)] = items

    output_catalogs = []
    kept_ids = set()
    meta_shards: dict[str, dict] = {}
    search_items: dict[str, dict] = {}

    for catalog in catalogs:
        urls = home_urls if catalog["id"] == "hf-home" else page_urls(catalog)
        items: list[dict] = []
        seen: set[str] = set()
        ok_pages = 0
        for page_url in urls:
            if (catalog["id"], page_url) not in results:
                continue
            ok_pages += 1
            for item in results[(catalog["id"], page_url)]:
                if item["id"] in seen:
                    continue
                seen.add(item["id"])
                items.append(item)
        if not ok_pages:
            # Every page failed: keep the previous catalog file when there is one.
            log(f"WARN catalog {catalog['id']} has no fresh data, keeping old file")
            if (CATALOG_DIR / f"{catalog['id']}.json").exists():
                kept_ids.add(catalog["id"])
                try:
                    old = json.loads((CATALOG_DIR / f"{catalog['id']}.json").read_text(encoding="utf-8"))
                    output_catalogs.append(
                        {
                            "id": catalog["id"],
                            "name": catalog["name"],
                            "url": catalog["url"],
                            "count": len(old.get("items") or []),
                        }
                    )
                except (OSError, ValueError):
                    pass
            continue
        if not items:
            continue

        kept_ids.add(catalog["id"])
        write_if_changed(
            CATALOG_DIR / f"{catalog['id']}.json",
            {"id": catalog["id"], "name": catalog["name"], "url": catalog["url"], "items": items},
        )
        output_catalogs.append(
            {"id": catalog["id"], "name": catalog["name"], "url": catalog["url"], "count": len(items)}
        )
        for item in items:
            bucket = meta_shards.setdefault(meta_bucket(item["id"]), {})
            entry = bucket.setdefault(item["id"], {"p": item["pageURL"], "c": []})
            if catalog["id"] not in entry["c"]:
                entry["c"].append(catalog["id"])
            # Save the snapshot once, when the title is first seen.
            if "t" not in entry:
                entry.update(meta_snapshot(item))
            search_items.setdefault(item["id"], item)

    # The listings rotate fast: about 5% of the titles leave every catalog page
    # between two runs. Keep their meta entries so a title that is still on the
    # viewer's screen keeps its details and its stream lookup.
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
