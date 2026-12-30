# HeavyFetish addon for Nuvio

A free Stremio-protocol addon for [heavyfetish.com](https://heavyfetish.com). It gives Nuvio:

- **Catalogs**: the home page and every category on `heavyfetish.com/categories/`, listed alphabetically in the genre dropdown. There is no page limit: every run refreshes page 1 and 2 of each catalog and then crawls more older pages (state in `data/crawl-state.json`), so each catalog grows until it holds every video of that category. A video that is listed in several categories stays in every one of them.
- **Search**: by title, from the saved data in this repo (no live site search).
- **Streams**: every quality the video page offers. Resolved only for the clicked title.

It runs on a Cloudflare Worker (free plan). Catalog, meta and search data live in this GitHub repo (`data/`) and are updated by GitHub Actions.

## How it works

```
GitHub Actions (cron, every 15 min)
  scraper/scrape.py  ->  data/catalogs.json, data/catalog/*.json,
                         data/meta/hf/*.json, data/search/hf/*.json

Cloudflare Worker (worker/src/index.js)
  /manifest.json                     addon manifest
  /catalog/movie/<id>.json           reads data/catalog/<id>.json
  /catalog/movie/hf-search/search=  reads the search shard for the query
  /meta/movie/hf-video-<num>.json    reads data/meta/hf/<last2 digits>.json
  /stream/movie/hf-video-<num>.json  quality list (cached in data/streams/hf/)
  /play/hf-video-<num>/<height>p.mp4 resolves the video file and streams it
```

The Worker cron trigger (`[triggers] crons` in `worker/wrangler.toml`) asks GitHub to run the "Scrape catalogs" workflow, because GitHub's own schedule did not fire in this repository.

### Videos and stream links on heavyfetish.com

- heavyfetish.com is a KVS tube behind a bot check (Bunny Shield). Requests that look like a normal browser navigation get the page. Requests with only a User-Agent get a challenge page. The scraper and the Worker send the full browser header set.
- The video file links in the page (`/get_file/...`) are **bound to the IP address** that loaded the page. Another IP gets HTTP 410. So the Worker must load the video page itself, and the player cannot fetch that link directly.
- The Worker swaps the page link for the CDN address (`st15.heavyfetish.com/remote_control.php?...`, the target of the site's 302 redirect) and streams the video bytes for the player through `/play/...`. The CDN requires `Referer: https://heavyfetish.com/`; the Worker adds it.
- The CDN address is kept in Worker memory for 8 minutes and the video page for 10 minutes, so the range requests of one playback do not reload the page.
- The quality list (e.g. 1440p, 720p, 480p) is saved in `data/streams/hf/<last2 digits>.json` for 12 hours. So a repeat click returns quickly.

## Data layout

- `data/catalog/<id>.json`: kept items are never removed; new pages are appended, so the catalog keeps the full list of its category.
- `data/crawl-state.json`: next page to crawl and last page of every catalog.
- `data/catalogs.json`: `[{id, name, url, count}]`. Ids: `hf-home`, `hf-cat-<slug>`.
- `data/catalog/<id>.json`: `{id, name, url, items: [...]}`. Item fields: `id` (`hf-video-<number>`), `title`, `poster`, `background`, `duration` (seconds), `views`, `rating` (percent), `created`, `uploader`, `pageURL`.
- `data/meta/hf/<last two digits>.json`: `{items: {<id>: {p: pageURL, c: [catalog ids], t: title, o: poster, b: background, d: created, r: duration, v: views, u: uploader, g: rating}}}`. Entries are kept when a title leaves the catalog pages, so a title on the viewer's screen keeps its details and its stream lookup.
- `data/search/hf/<first two letters>.json`: `{items: [[video number, title, poster], ...]}`. One file per two-letter key of every title word (stop words skipped).
- `data/streams/hf/<last two digits>.json`: `{items: {<id>: {t: title, x: cache end (unix seconds), v: [[height, codec], ...]}}}`. Written by the Worker. `height` 0 means an unlabeled single file ("Auto").

## Catalog requests

- The Discover catalog sends `genre=<category>` to filter by category. The
  values `All`, `All Genres`, `Home`, `Default` and an empty genre show the
  Home catalog.
- The Worker reads the JSON files from GitHub raw first and from jsDelivr
  (`cdn.jsdelivr.net/gh/<repo>@<branch>/data`) as the fallback. A cached copy
  is used when both sources fail, so a short GitHub outage does not leave the
  catalogs empty.

## Repo secrets (Settings -> Secrets and variables -> Actions)

| Secret | Used by | What it needs |
| --- | --- | --- |
| `CLOUDFLARE_API_TOKEN` | Deploy Worker | Cloudflare API token with Workers Scripts: Edit |
| `CLOUDFLARE_ACCOUNT_ID` | Deploy Worker | Cloudflare account ID |
| `GH_DISPATCH_TOKEN` | Worker (cron dispatch + stream cache) | Fine-grained GitHub token for this repo with **Actions: read and write** and **Contents: read and write** |

The deploy workflow also stores `GH_DISPATCH_TOKEN` as a Worker secret. Without it the addon still works, but the cron trigger does nothing and the stream cache is not written to GitHub.

## Add to Nuvio

Use the Worker URL as the addon URL:

```
https://heavyfetish-nuvio.<your-subdomain>.workers.dev/manifest.json
```

## Local checks

```bash
node --check worker/src/index.js
python3 -m py_compile scraper/scrape.py
python scraper/scrape.py        # needs: pip install requests
```
