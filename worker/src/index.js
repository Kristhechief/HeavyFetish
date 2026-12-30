// HeavyFetish addon for Nuvio (Stremio addon protocol).
// Catalog + meta data comes from the JSON files the GitHub Actions scraper
// commits under data/. Streams are resolved live, for the clicked title only.
//
// heavyfetish.com is a KVS tube behind a bot check (Bunny Shield):
// - The site serves normal pages only to browser-like requests. Every request
//   this Worker makes to the site sends the full browser header set.
// - The video URLs in the player (`/get_file/...`) are bound to the IP address
//   that loaded the video page. Another IP gets HTTP 410. So the Worker loads
//   the page itself, swaps the link for its CDN address (`/remote_control.php`
//   on st15.heavyfetish.com, with the 302 followed inside the Worker) and
//   proxies the video bytes for the player through `/play/...`. The CDN needs
//   `Referer: https://heavyfetish.com/`, which the Worker adds.

const SITE = "https://heavyfetish.com";

// Shown before every catalog name, so the catalogs are easy to tell apart from
// other addons in Nuvio Discover and Search.
const ADDON_NAME = "HeavyFetish";

const PAGE_UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
  "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

// Browser navigation headers. Without them the site answers with the bot check
// page (HTTP 200, "data-pow").
const BROWSER_HEADERS = {
  "User-Agent": PAGE_UA,
  Accept: "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
  "Accept-Language": "en-US,en;q=0.9",
  "Sec-Fetch-Dest": "document",
  "Sec-Fetch-Mode": "navigate",
  "Sec-Fetch-Site": "none",
  "Upgrade-Insecure-Requests": "1",
};

const DATA_CACHE_MS = 120000; // in-isolate cache for data/*.json
const MAX_ITEMS_PER_RESPONSE = 500;
const SEARCH_PAGE_SIZE = 60;
const ID_RE = /^hf-video-\d+$/;
const CATALOG_ID_RE = /^hf-[a-z0-9-]+$/;
const SEARCH_CATALOG_RE = /^([a-z0-9]+)-search$/;
const ID_PARTS_RE = /^([a-z0-9]+)-video-(\d+)$/;
const SEARCH_KEY_LEN = 2;
// How long a saved quality list stays valid in the GitHub stream cache.
const STREAM_CACHE_TTL_S = 12 * 3600;
// In-memory caches inside one Worker isolate (per Cloudflare location).
const PLAY_CACHE_MS = 10 * 60 * 1000; // video page -> quality list
const CDN_URL_CACHE_MS = 8 * 60 * 1000; // get_file link -> CDN address
const PLAY_CACHE_MAX = 40;
const CDN_CACHE_MAX = 200;
// Must stay the same as STOP_WORDS in scraper/scrape.py.
const STOP_WORDS = new Set(
  (
    "the a an and or of in on at to for with from by as is are was were be been " +
    "being it its this that these those he she his her him they them their we our " +
    "you your i me my not no but so if then than too very just can will do does " +
    "did have has had what when where who how all any out up down off over under into"
  ).split(" ")
);

// Used for the manifest when GitHub raw is unreachable, so the addon still loads.
const FALLBACK_CATALOGS = [
  ["hf-home", "Home"],
  ["hf-cat-amateur", "Amateur"],
  ["hf-cat-anal", "Anal"],
  ["hf-cat-bbw-porn", "BBW"],
  ["hf-cat-bondage-porn", "Bondage"],
  ["hf-cat-deepthroat", "Deepthroat"],
  ["hf-cat-femdom", "Femdom"],
  ["hf-cat-humiliation-porn", "Humiliation"],
  ["hf-cat-latex-porn", "Latex"],
  ["hf-cat-lesbian", "Lesbian"],
  ["hf-cat-masochism-porn", "Masochism"],
  ["hf-cat-pain-porn", "Pain"],
  ["hf-cat-piss-porn", "Piss"],
  ["hf-cat-slave-porn", "Slave"],
  ["hf-cat-whipping-porn", "Whipping"],
];

// One search catalog per site. Nuvio's search screen sends
// /catalog/movie/<id>/search=<query>.json to each of these.
const SEARCH_CATALOGS = [
  {
    type: "movie",
    id: "hf-search",
    name: "HeavyFetish Search",
    extra: [{ name: "search", isRequired: true }, { name: "skip" }],
  },
];

const dataCache = new Map();
const playCache = new Map(); // video id -> {expires, variants}
const cdnUrlCache = new Map(); // "<id>:<height>" -> {expires, url}

export default {
  async fetch(request, env, ctx) {
    try {
      if (request.method === "OPTIONS") {
        return new Response(null, { status: 204, headers: corsHeaders() });
      }
      if (request.method !== "GET" && request.method !== "HEAD") {
        return json({ error: "method not allowed" }, 405);
      }

      const url = new URL(request.url);
      const segments = url.pathname
        .split("/")
        .filter(Boolean)
        .map(safeDecode);

      if (segments.length === 0) {
        return text("HeavyFetish addon for Nuvio. Manifest: /manifest.json\n");
      }
      if (segments.length === 1 && stripJson(segments[0]) === "manifest") {
        return handleManifest(env);
      }
      if (segments[0] === "catalog" && segments[1] === "movie" && segments[2]) {
        const catalogId = stripJson(segments[2]);
        const extra = segments[3] ? stripJson(segments[3]) : "";
        return handleCatalog(env, catalogId, extra);
      }
      if (segments[0] === "meta" && segments[1] === "movie" && segments[2]) {
        return handleMeta(env, stripJson(segments[2]));
      }
      if (segments[0] === "stream" && segments[1] === "movie" && segments[2]) {
        return handleStream(env, stripJson(segments[2]), url.origin, ctx);
      }
      if (segments[0] === "play" && segments[1]) {
        return handlePlay(env, stripJson(segments[1]), segments[2] || "", request);
      }
      if (segments[0] === "img") {
        return handleImage(request);
      }
      return json({ error: "not found" }, 404);
    } catch (error) {
      return json({ error: "internal error", detail: String((error && error.message) || error) }, 500);
    }
  },

  // Cron trigger (see [triggers] in wrangler.toml): start the GitHub Actions
  // scrape. GitHub's built-in schedule did not fire for this repository.
  async scheduled(event, env, ctx) {
    ctx.waitUntil(dispatchScrape(env));
  },
};

// Ask GitHub to run .github/workflows/scrape.yml on the data branch.
// Uses the Worker secret GH_DISPATCH_TOKEN (fine-grained GitHub token with
// "Actions: read and write" and "Contents: read and write" on this repo).
// Without the secret this is a no-op, so a missing secret never breaks the
// addon.
async function dispatchScrape(env) {
  if (!env.GH_DISPATCH_TOKEN || !env.GH_REPO) return;
  try {
    await fetch(
      `https://api.github.com/repos/${env.GH_REPO}/actions/workflows/scrape.yml/dispatches`,
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${env.GH_DISPATCH_TOKEN}`,
          Accept: "application/vnd.github+json",
          "User-Agent": "heavyfetish-nuvio-addon",
          "Content-Type": "application/json",
        },
        body: JSON.stringify({ ref: env.GH_BRANCH || "main" }),
      }
    );
  } catch {
    // Next cron tick tries again.
  }
}

// ---------------------------------------------------------------- handlers

async function handleManifest(env) {
  const catalogs = await getCatalogs(env);
  const home = catalogs.find((c) => c.id === "hf-home") || { id: "hf-home", name: "Home" };
  const manifest = {
    id: "community.heavyfetish.catalogs",
    version: "1.3.0",
    name: "HeavyFetish",
    description: "HeavyFetish catalogs by category, plus title search, with video sources in each available quality.",
    types: ["movie"],
    idPrefixes: ["hf-video-"],
    resources: [
      "catalog",
      { name: "meta", types: ["movie"], idPrefixes: ["hf-video-"] },
      { name: "stream", types: ["movie"], idPrefixes: ["hf-video-"] },
    ],
    // One catalog in Nuvio Discover, named after the site. Its genre filter
    // lists the site categories, so Discover shows: Movies / HeavyFetish / Anal.
    // A genre is the plain category name ("Anal", "Latex", ...).
    catalogs: [
      {
        type: "movie",
        id: home.id,
        name: ADDON_NAME,
        extra: [{ name: "genre", options: genreOptions(catalogs) }, { name: "skip" }],
        extraSupported: ["genre", "skip"],
      },
      ...SEARCH_CATALOGS,
    ],
  };
  return json(manifest, 200, 60);
}

// Category names shown in the Discover genre dropdown (every category except Home).
function genreOptions(catalogs) {
  return catalogs
    .filter((catalog) => catalog.id !== "hf-home")
    .map((catalog) => catalog.name)
    .sort((a, b) => {
      const x = String(a).toLowerCase();
      const y = String(b).toLowerCase();
      return x < y ? -1 : x > y ? 1 : 0;
    });
}

async function handleCatalog(env, catalogId, extra) {
  if (!CATALOG_ID_RE.test(catalogId)) return json({ metas: [] }, 200, 0);
  const searchMatch = catalogId.match(SEARCH_CATALOG_RE);
  if (searchMatch) return handleSearch(env, searchMatch[1], extra);

  const { skip, genre } = parseExtras(extra);
  let catalog = await getCatalog(env, catalogId);
  // Nuvio can send "All" / "All Genres" for the unfiltered list.
  if (genre && !/^(all|all genres|home|default)$/i.test(genre)) {
    // A genre filter is a site category: serve that category's catalog instead.
    const catalogs = await getCatalogs(env);
    const wanted = genre.toLowerCase();
    const match = catalogs.find(
      (c) => c.id !== "hf-home" && String(c.name || "").toLowerCase() === wanted
    );
    if (match) catalog = await getCatalog(env, match.id);
    else return json({ metas: [] }, 200, 0);
  }
  if (!catalog || !Array.isArray(catalog.items)) return json({ metas: [] }, 200, 30);

  const items = catalog.items.slice(skip, skip + MAX_ITEMS_PER_RESPONSE);
  return json({ metas: items.map(toMeta) }, 200, 120);
}

// Search reads the title index shards the scraper builds from the catalog data
// (data/search/<site>/<key>.json). It never fetches pages from the site. A
// search reads only the shard for the first two letters of the first content
// word in the query. Each row is [video number, title, poster]. Streams are
// still resolved only when the user opens one result.
async function handleSearch(env, site, extra) {
  const { skip, search } = parseExtras(extra);
  const query = (search || "").trim();
  if (!query) return json({ metas: [] }, 200, 0);

  const allTokens = tokenize(query);
  const contentTokens = allTokens.filter(
    (token) => token.length >= SEARCH_KEY_LEN && !STOP_WORDS.has(token)
  );
  if (!contentTokens.length) return json({ metas: [] }, 200, 0);

  const key = contentTokens[0].slice(0, SEARCH_KEY_LEN);
  const data = await getSearchData(env, site, key);
  const rows = (data && Array.isArray(data.items) && data.items) || [];
  if (!rows.length) return json({ metas: [] }, 200, 60);

  // One regex pair per token: the token must start a word in the title. A
  // one-letter token only matches a whole one-letter word.
  const matchers = allTokens.map((token) => {
    const esc = escapeRegExp(token);
    const prefix = token.length >= 2 ? "" : "(?:[^a-z0-9]|$)";
    return {
      re: new RegExp(`(?:^|[^a-z0-9])${esc}${prefix}`),
      wholeRe: new RegExp(`(?:^|[^a-z0-9])${esc}(?:[^a-z0-9]|$)`),
    };
  });
  const wholeQuery = allTokens.join(" ");
  const scored = [];

  for (const row of rows) {
    const title = (row && row[1]) || "";
    if (!title) continue;
    const lower = title.toLowerCase();

    let score = 0;
    let matches = true;
    for (const { re, wholeRe } of matchers) {
      if (!re.test(lower)) {
        matches = false;
        break;
      }
      // A whole-word match ranks higher than a prefix match.
      score += wholeRe.test(lower) ? 3 : 1;
    }
    if (!matches) continue;

    if (lower === wholeQuery) score += 100;
    else if (lower.includes(wholeQuery)) score += 20;
    else if (lower.startsWith(wholeQuery)) score += 10;
    scored.push({ row, score });
  }

  scored.sort((a, b) => b.score - a.score);
  const metas = scored.slice(skip, skip + SEARCH_PAGE_SIZE).map(({ row }) => ({
    id: `${site}-video-${row[0]}`,
    type: "movie",
    name: row[1],
    poster: imageProxy(row[2]) || undefined,
    posterShape: "landscape",
  }));
  return json({ metas }, 200, 60);
}

async function handleMeta(env, id) {
  if (!ID_RE.test(id)) return json({ error: "bad id" }, 400);
  const entry = await getIndexEntry(env, id);
  if (!entry || !entry.p) return json({ error: "not found" }, 404);

  let item = null;
  for (const catalogId of entry.c || []) {
    const catalog = await getCatalog(env, catalogId);
    const found = catalog && catalog.items && catalog.items.find((i) => i.id === id);
    if (found) {
      item = found;
      break;
    }
  }
  if (!item && (entry.t || entry.o)) {
    // The title left every catalog page after the viewer loaded it: use the
    // snapshot saved in the meta entry.
    item = {
      title: entry.t || "",
      poster: entry.o || "",
      background: entry.b || "",
      created: entry.d || 0,
      duration: entry.r || 0,
      views: entry.v || 0,
      rating: entry.g || 0,
      uploader: entry.u || "",
      pageURL: entry.p,
    };
  }
  if (!item) return json({ error: "not found" }, 404);

  const catalogs = await getCatalogs(env);
  const names = new Map(catalogs.map((c) => [c.id, c.name]));
  const genres = (entry.c || []).map((cid) => names.get(cid)).filter(Boolean);

  const meta = {
    id,
    type: "movie",
    name: item.title,
    poster: imageProxy(item.poster) || undefined,
    background: imageProxy(item.background) || undefined,
    description: summaryText(item),
    runtime: item.duration ? runtimeText(item.duration) : undefined,
    genres: genres.length ? genres : undefined,
    links: item.pageURL
      ? [{ name: "Open on HeavyFetish", category: "HeavyFetish", url: item.pageURL }]
      : undefined,
  };
  return json({ meta }, 200, 300);
}

async function handleStream(env, id, origin, ctx) {
  if (!ID_RE.test(id)) return json({ streams: [] }, 200, 0);
  const now = Math.floor(Date.now() / 1000);

  // Fast path: quality list that was resolved before (saved in
  // data/streams/hf/<bucket>.json in the GitHub repo).
  const cached = await getStreamCache(env, id);
  const cachedVariants = variantsFromCache(cached, now);
  if (cachedVariants.length) {
    return json({ streams: streamsFromVariants(cachedVariants, cached.t || id, id, origin) }, 200, 0);
  }

  const entry = await getIndexEntry(env, id);
  if (!entry || !entry.p) return json({ streams: [] }, 200, 0);

  const page = await loadVideoPage(entry.p);
  if (!page) return json({ streams: [] }, 200, 0);

  const variants = page.variants;
  const pageTitle = page.title || (cached && cached.t) || id;
  const streams = streamsFromVariants(variants, pageTitle, id, origin);

  // Save the quality list to the GitHub cache for the next click.
  const entryToSave = {
    t: pageTitle,
    x: now + STREAM_CACHE_TTL_S,
    v: variants.map((variant) => [variant.height, variant.codec]),
  };
  const task = saveStreamCache(env, id, entryToSave);
  if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(task);
  else await task;
  return json({ streams }, 200, 0);
}

// Height 0 = the one unlabeled file of an older video ("Auto").
function qualityLabel(height) {
  return height ? `${height}p` : "Auto";
}

function qualityKey(height) {
  return height ? `${height}p` : "auto";
}

// Stream URLs point at this Worker (`/play/<id>/<height>p.mp4`). The Worker
// resolves the IP-bound file link and streams the video from the CDN for the
// player. See the comment at the top of this file.
function streamsFromVariants(variants, title, id, origin) {
  const fileName = safeFileName(title);
  return variants.map((variant) => ({
    name: "HeavyFetish",
    title: `${qualityLabel(variant.height)} · ${variant.codec}`,
    url: `${origin}/play/${id}/${qualityKey(variant.height)}.mp4`,
    behaviorHints: {
      bingeGroup: `heavyfetish-${variant.codec}-${qualityKey(variant.height)}`,
      filename: `${fileName}.${qualityKey(variant.height)}.mp4`,
      proxyHeaders: {
        request: { Referer: `${SITE}/` },
      },
    },
  }));
}

function variantsFromCache(entry, now) {
  if (!entry || typeof entry.x !== "number" || entry.x <= now) return [];
  if (!Array.isArray(entry.v)) return [];
  const variants = [];
  for (const row of entry.v) {
    if (!Array.isArray(row) || row.length < 2) continue;
    const height = Number(row[0]);
    if (!height) continue;
    variants.push({ height, codec: String(row[1] || "H.264") });
  }
  return variants;
}

// Cache shard: data/streams/<site>/<last two digits>.json
function streamShardInfo(env, id) {
  const parts = id.match(ID_PARTS_RE);
  if (!parts) return null;
  const digits = parts[2];
  if (digits.length < 2) return null;
  return { site: parts[1], bucket: digits.slice(-2) };
}

async function getStreamCache(env, id) {
  const info = streamShardInfo(env, id);
  if (!info) return null;
  try {
    const shard = await fetchData(env, `streams/${info.site}/${info.bucket}.json`);
    return (shard && shard.items && shard.items[id]) || null;
  } catch {
    return null;
  }
}

// Save one resolved stream entry in the GitHub repo (data/streams/...). Uses the
// GH_DISPATCH_TOKEN secret, which needs "Contents: read and write". Without a
// token, or when GitHub refuses, this is a silent no-op.
async function saveStreamCache(env, id, entry) {
  const token = env.GH_DISPATCH_TOKEN;
  const info = streamShardInfo(env, id);
  if (!token || !env.GH_REPO || !info) return;
  const branch = env.GH_BRANCH || "main";
  const path = `data/streams/${info.site}/${info.bucket}.json`;
  const apiUrl = `https://api.github.com/repos/${env.GH_REPO}/contents/${path}`;
  const headers = {
    Authorization: `Bearer ${token}`,
    Accept: "application/vnd.github+json",
    "User-Agent": "heavyfetish-nuvio-addon",
    "X-GitHub-Api-Version": "2022-11-28",
  };
  const dataUrl = `${dataBase(env)}/streams/${info.site}/${info.bucket}.json`;

  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      // Read the current shard and its sha (needed for the update).
      const current = await fetch(`${apiUrl}?ref=${encodeURIComponent(branch)}`, { headers });
      let sha;
      let shard = { items: {} };
      if (current.ok) {
        const body = await current.json();
        sha = body.sha;
        if (typeof body.content !== "string") return; // too big to read reliably: do not overwrite it
        const text = decodeBase64Utf8(body.content);
        try {
          const parsed = JSON.parse(text);
          if (parsed && typeof parsed.items === "object" && parsed.items) shard = parsed;
        } catch {
          shard = { items: {} };
        }
      } else if (current.status !== 404) {
        return; // 403 (token has no contents write), 5xx: try again on the next click
      }

      const existing = shard.items[id];
      // Never overwrite a fresher entry with an older one.
      if (existing && typeof existing.x === "number" && existing.x >= entry.x) return;
      shard.items[id] = entry;

      const payload = {
        message: `Cache streams for ${id}`,
        content: encodeBase64Utf8(JSON.stringify(shard) + "\n"),
        branch,
      };
      if (sha) payload.sha = sha;
      const put = await fetch(apiUrl, {
        method: "PUT",
        headers: { ...headers, "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      if (put.ok) {
        dataCache.set(dataUrl, { data: shard, expires: Date.now() + DATA_CACHE_MS });
        return;
      }
      // 409/422 = the file changed while we read it (scrape or another click).
      if (put.status !== 409 && put.status !== 422) return;
    } catch {
      // Network error: try again.
    }
  }
}

function encodeBase64Utf8(value) {
  const bytes = new TextEncoder().encode(value);
  let binary = "";
  const chunk = 0x8000;
  for (let i = 0; i < bytes.length; i += chunk) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunk));
  }
  return btoa(binary);
}

function decodeBase64Utf8(value) {
  const binary = atob(String(value).replace(/\s+/g, ""));
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return new TextDecoder().decode(bytes);
}

// ------------------------------------------------------- stream resolution

// Fetch the video page and read the player settings (flashvars).
async function fetchVideoPage(pageUrl) {
  const response = await fetch(pageUrl, {
    headers: { ...BROWSER_HEADERS, Referer: `${SITE}/` },
    redirect: "follow",
  });
  if (!response.ok) return null;
  const html = await response.text();
  if (html.includes("data-pow") && html.includes("bunny-shield")) return null; // bot check page
  const variants = extractVariants(html);
  if (!variants.length) return null;
  return { html, title: extractVideoTitle(html), variants };
}

// Cached video page read for one Worker isolate. Pass fresh=true to skip the
// cache (see handlePlay: the /get_file links depend on the fetching IP).
async function loadVideoPage(pageUrl, fresh = false) {
  const now = Date.now();
  const hit = playCache.get(pageUrl);
  if (!fresh && hit && hit.expires > now) return hit;
  let page = null;
  try {
    page = await fetchVideoPage(pageUrl);
  } catch {
    page = null;
  }
  if (!page) return null;
  const value = { expires: now + PLAY_CACHE_MS, pageUrl, title: page.title, variants: page.variants };
  if (playCache.size >= PLAY_CACHE_MAX) playCache.delete(playCache.keys().next().value);
  playCache.set(pageUrl, value);
  return value;
}

// Read the video URL(s) from the KVS player settings.
// `video_url` is the base quality, `video_alt_url`, `video_alt_url2`,
// `video_alt_url3` are the other qualities. Each has a `..._text` label with
// the height ("480p", "720p", "1440p", ...). The heights are read from the
// labels; a missing label falls back to a hint in the URL or to the order.
function extractVariants(html) {
  const start = html.indexOf("var flashvars = {");
  if (start === -1) return [];
  const end = html.indexOf("kt_player(", start);
  const block = html.slice(start, end === -1 ? start + 8000 : end);
  const values = {};
  const pairRe = /([A-Za-z0-9_]+)\s*:\s*'([^']*)'/g;
  let match;
  while ((match = pairRe.exec(block))) values[match[1]] = match[2];

  const keys = ["video_url", "video_alt_url", "video_alt_url2", "video_alt_url3", "video_url_av1", "video_alt_url_av1"];
  const found = [];
  for (const key of keys) {
    const raw = values[key];
    if (!raw || !/^https?:\/\//.test(raw)) continue;
    const url = decodeEntities(raw);
    const text = values[`${key}_text`] || "";
    let height = 0;
    const heightMatch = String(text).match(/(\d{3,4})\s*p/i);
    if (heightMatch) height = Number(heightMatch[1]);
    else if (/4k/i.test(text)) height = 2160;
    if (!height) {
      const urlHint = url.match(/(?:^|[_\-\/])(\d{3,4})p(?:[_.\-\/]|$)/i);
      if (urlHint) height = Number(urlHint[1]);
    }
    found.push({ height, url, key });
  }
  // Older videos have one file and no height label. Keep it as "Auto". When
  // several files have no label, use the player order (best quality first).
  const unknown = found.filter((variant) => !variant.height);
  if (unknown.length > 1) {
    const orderHeights = [1080, 720, 480, 360, 240];
    unknown.forEach((variant, index) => {
      variant.height = orderHeights[index] || 240;
    });
  }
  const byHeight = new Map();
  for (const variant of found) {
    if (byHeight.has(variant.height)) continue;
    byHeight.set(variant.height, { height: variant.height, codec: "H.264", url: variant.url, key: variant.key });
  }
  return [...byHeight.values()].sort((a, b) => b.height - a.height);
}

// Turn the page's IP-bound `/get_file/...` link into the CDN address. The site
// answers 302 to `st15.heavyfetish.com/remote_control.php?...`; the CDN then
// serves the file when the Referer header is sent.
async function resolveCdnUrl(id, variant) {
  const key = `${id}:${variant.height}`;
  const now = Date.now();
  const hit = cdnUrlCache.get(key);
  if (hit && hit.expires > now) return hit.url;

  const response = await fetch(variant.url, {
    headers: { "User-Agent": PAGE_UA, Referer: `${SITE}/` },
    redirect: "manual",
  });
  let url = null;
  if (response.status >= 300 && response.status < 400) {
    url = response.headers.get("location");
  } else if (response.ok) {
    url = variant.url;
  }
  if (!url) return null;
  try {
    url = new URL(url, SITE).href;
  } catch {
    return null;
  }
  if (cdnUrlCache.size >= CDN_CACHE_MAX) cdnUrlCache.delete(cdnUrlCache.keys().next().value);
  cdnUrlCache.set(key, { expires: now + CDN_URL_CACHE_MS, url });
  return url;
}

// Proxy one video request for the player. Resolves the video page, gets the
// CDN address, and streams the answer (including Range requests) back.
async function handlePlay(env, id, qualityPart, request) {
  if (!ID_RE.test(id)) return text("bad id", 404);
  const qualityText = String(qualityPart).replace(/\.mp4$/i, "");
  const heightMatch = qualityText.match(/^(\d{3,4})p$/i);
  if (!heightMatch && qualityText.toLowerCase() !== "auto") return text("bad quality", 400);
  const height = heightMatch ? Number(heightMatch[1]) : 0;

  const entry = await getIndexEntry(env, id);
  if (!entry || !entry.p) return text("not found", 404);
  let page = await loadVideoPage(entry.p);
  if (!page) return text("video page not available", 502);

  const range = request.headers.get("range");
  const cacheKey = `${id}:${height}`;
  let lastError = "stream unavailable";
  for (let attempt = 0; attempt < 3; attempt++) {
    // A cached page holds /get_file links tied to the IP that loaded it. If
    // that link or the saved CDN address stops working, read the page again
    // and resolve from the fresh links in this same request.
    if (attempt > 0) {
      cdnUrlCache.delete(cacheKey);
      page = await loadVideoPage(entry.p, true);
      if (!page) {
        lastError = "video page not available";
        continue;
      }
    }
    const variant = page.variants.find((v) => v.height === height);
    if (!variant) return text("quality not available", 404);

    let cdnUrl = null;
    try {
      cdnUrl = await resolveCdnUrl(id, variant);
    } catch {
      cdnUrl = null;
    }
    if (!cdnUrl) {
      cdnUrlCache.delete(cacheKey);
      lastError = "cdn address not available";
      continue;
    }

    const headers = { "User-Agent": PAGE_UA, Referer: `${SITE}/` };
    if (range) headers.Range = range;
    let upstream;
    try {
      upstream = await fetch(cdnUrl, { headers, redirect: "follow" });
    } catch {
      upstream = null;
    }
    if (upstream && (upstream.ok || upstream.status === 206)) {
      const responseHeaders = new Headers({
        ...corsHeaders(),
        "content-type": upstream.headers.get("content-type") || "video/mp4",
        "accept-ranges": upstream.headers.get("accept-ranges") || "bytes",
        "cache-control": "no-store",
      });
      for (const name of ["content-length", "content-range"]) {
        const value = upstream.headers.get(name);
        if (value) responseHeaders.set(name, value);
      }
      const body = request.method === "HEAD" ? null : upstream.body;
      return new Response(body, { status: upstream.status, headers: responseHeaders });
    }
    // The saved CDN address may have expired: drop it and resolve again.
    cdnUrlCache.delete(cacheKey);
    lastError = "stream unavailable";
    if (upstream) {
      try {
        await upstream.body?.cancel();
      } catch {
        // ignore
      }
    }
  }
  return text(lastError, 502);
}

// ------------------------------------------------------------- data access

function dataBase(env) {
  if (env.DATA_BASE) return env.DATA_BASE.replace(/\/+$/, "");
  return `https://raw.githubusercontent.com/${env.GH_REPO}/${env.GH_BRANCH || "main"}/data`;
}

// GitHub raw is the first source. The jsDelivr copy of the same repo is the
// fallback, so one failed or slow raw request does not leave a catalog empty.
function dataBases(env) {
  if (env.DATA_BASE) return [env.DATA_BASE.replace(/\/+$/, "")];
  const branch = env.GH_BRANCH || "main";
  return [
    `https://raw.githubusercontent.com/${env.GH_REPO}/${branch}/data`,
    `https://cdn.jsdelivr.net/gh/${env.GH_REPO}@${branch}/data`,
  ];
}

async function fetchData(env, path) {
  const url = `${dataBase(env)}/${path}`;
  const now = Date.now();
  const hit = dataCache.get(url);
  if (hit && hit.expires > now) return hit.data;

  let lastError = null;
  for (const base of dataBases(env)) {
    try {
      const response = await fetch(`${base}/${path}`, {
        headers: { "User-Agent": "heavyfetish-nuvio-addon" },
      });
      if (!response.ok) throw new Error(`data fetch failed: ${response.status} ${path}`);
      const data = await response.json();
      if (dataCache.size > 100) {
        for (const [key, value] of dataCache) {
          if (value.expires <= now) dataCache.delete(key);
        }
      }
      dataCache.set(url, { data, expires: now + DATA_CACHE_MS });
      return data;
    } catch (error) {
      lastError = error;
    }
  }
  // An old copy is better than an empty catalog.
  if (hit) return hit.data;
  throw lastError || new Error(`data fetch failed: ${path}`);
}

async function getCatalogs(env) {
  try {
    const catalogs = await fetchData(env, "catalogs.json");
    if (Array.isArray(catalogs) && catalogs.length) return catalogs;
  } catch {
    // fall through to the built-in list
  }
  return FALLBACK_CATALOGS.map(([id, name]) => ({ id, name }));
}

async function getCatalog(env, catalogId) {
  try {
    return await fetchData(env, `catalog/${catalogId}.json`);
  } catch {
    return null;
  }
}

async function getSearchData(env, site, key) {
  try {
    return await fetchData(env, `search/${site}/${key}.json`);
  } catch {
    return null;
  }
}

async function getIndexEntry(env, id) {
  const parts = id.match(ID_PARTS_RE);
  if (!parts) return null;
  const digits = parts[2];
  if (digits.length < 2) return null;
  const bucket = digits.slice(-2);
  try {
    const shard = await fetchData(env, `meta/${parts[1]}/${bucket}.json`);
    return (shard && shard.items && shard.items[id]) || null;
  } catch {
    return null;
  }
}

// ------------------------------------------------------------------ helpers

// Posters are served through this Worker: heavyfetish.com puts its images
// behind the Bunny Shield bot check, so a player or mobile app that loads them
// directly gets a slow challenge or no image. The Worker sends the browser
// headers, caches the image at the Cloudflare edge and returns it fast.
const IMAGE_PROXY_BASE = "https://heavyfetish-nuvio.krisfetish.workers.dev";
const IMAGE_PATH_RE = /^https:\/\/heavyfetish\.com\/contents\/videos_screenshots\/[A-Za-z0-9_\/.-]+\.(?:jpe?g|webp|png)$/i;

function imageProxy(url) {
  if (typeof url !== "string" || !url) return url;
  if (!IMAGE_PATH_RE.test(url)) return url;
  return `${IMAGE_PROXY_BASE}/img?u=${encodeURIComponent(url)}`;
}

const IMAGE_HEADERS = {
  "User-Agent": PAGE_UA,
  Accept: "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
  "Accept-Language": "en-US,en;q=0.9",
  Referer: `${SITE}/`,
  "Sec-Fetch-Dest": "image",
  "Sec-Fetch-Mode": "no-cors",
  "Sec-Fetch-Site": "same-origin",
};

async function handleImage(request) {
  const url = new URL(request.url);
  const target = url.searchParams.get("u") || "";
  if (!IMAGE_PATH_RE.test(target)) return text("bad image", 400);
  const cache = caches.default;
  const cacheKey = new Request(`${url.origin}/img?u=${encodeURIComponent(target)}`, { method: "GET" });
  try {
    const hit = await cache.match(cacheKey);
    if (hit) return hit;
  } catch {
    // cache not available: fetch directly
  }
  let upstream = null;
  try {
    upstream = await fetch(target, {
      headers: IMAGE_HEADERS,
      cf: { cacheEverything: true, cacheTtl: 604800 },
    });
  } catch {
    upstream = null;
  }
  const type = upstream ? upstream.headers.get("content-type") || "" : "";
  if (!upstream || !upstream.ok || !/^image\//i.test(type)) {
    // Let the client try the original address if the fetch failed.
    return Response.redirect(target, 302);
  }
  const headers = new Headers();
  headers.set("Content-Type", type);
  headers.set("Cache-Control", "public, max-age=604800, immutable");
  headers.set("Access-Control-Allow-Origin", "*");
  const response = new Response(upstream.body, { status: 200, headers });
  try {
    await cache.put(cacheKey, response.clone());
  } catch {
    // ignore cache write errors
  }
  return response;
}

function toMeta(item) {
  return {
    id: item.id,
    type: "movie",
    name: item.title,
    poster: imageProxy(item.poster) || undefined,
    posterShape: "landscape",
    background: imageProxy(item.background) || undefined,
    runtime: item.duration ? runtimeText(item.duration) : undefined,
    description: summaryText(item),
  };
}

function escapeRegExp(value) {
  return String(value).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function tokenize(value) {
  return String(value || "")
    .normalize("NFKD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .split(/[^a-z0-9]+/)
    .filter(Boolean);
}

function parseExtras(extra) {
  let skip = 0;
  let search = "";
  let genre = "";
  if (extra) {
    for (const part of extra.split("&")) {
      const eq = part.indexOf("=");
      const rawKey = eq === -1 ? part : part.slice(0, eq);
      const rawValue = eq === -1 ? "" : part.slice(eq + 1);
      if (safeDecode(rawKey) === "skip") {
        const parsed = parseInt(safeDecode(rawValue), 10);
        if (Number.isFinite(parsed) && parsed > 0) skip = parsed;
      } else if (safeDecode(rawKey) === "search") {
        search = safeDecode(rawValue.replace(/\+/g, " "));
      } else if (safeDecode(rawKey) === "genre") {
        genre = safeDecode(rawValue.replace(/\+/g, " ")).trim();
      }
    }
  }
  return { skip, search, genre };
}

function summaryText(item) {
  const parts = [];
  if (item.rating) parts.push(`${item.rating}%`);
  if (item.views) parts.push(`${formatViews(item.views)} views`);
  if (item.duration) parts.push(formatDuration(item.duration));
  if (item.uploader) parts.push(item.uploader);
  return parts.join(" · ");
}

function formatViews(views) {
  if (views >= 1e9) return `${(views / 1e9).toFixed(1)}B`;
  if (views >= 1e6) return `${(views / 1e6).toFixed(1)}M`;
  if (views >= 1e3) return `${(views / 1e3).toFixed(1)}K`;
  return String(views);
}

function formatDuration(seconds) {
  const total = Math.max(0, Math.floor(seconds));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  if (h > 0) return `${h}:${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
  return `${m}:${String(s).padStart(2, "0")}`;
}

function runtimeText(seconds) {
  const minutes = Math.max(1, Math.round(seconds / 60));
  return `${minutes} min`;
}

function extractVideoTitle(html) {
  const flash = html.match(/video_title\s*:\s*'([^']*)'/);
  if (flash) return decodeEntities(flash[1]).trim();
  const og =
    html.match(/<meta[^>]+property="og:title"[^>]+content="([^"]*)"/i) ||
    html.match(/<meta[^>]+content="([^"]*)"[^>]+property="og:title"/i);
  if (og) return decodeEntities(og[1]).trim();
  const match = html.match(/<title>([^<]*)<\/title>/i);
  if (!match) return "";
  return decodeEntities(match[1]).replace(/\s*\|\s*HeavyFetish\s*$/i, "").trim();
}

function safeFileName(name) {
  return String(name)
    .replace(/[\\/:*?"<>|\u0000-\u001f]+/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 80) || "video";
}

function decodeEntities(text) {
  return String(text)
    .replace(/&#x([0-9a-f]+);/gi, (_, hex) => String.fromCodePoint(parseInt(hex, 16)))
    .replace(/&#(\d+);/g, (_, dec) => String.fromCodePoint(parseInt(dec, 10)))
    .replace(/&amp;/g, "&")
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">");
}

function safeDecode(value) {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

function stripJson(segment) {
  return segment.endsWith(".json") ? segment.slice(0, -5) : segment;
}

function corsHeaders() {
  return {
    "access-control-allow-origin": "*",
    "access-control-allow-methods": "GET, HEAD, OPTIONS",
    "access-control-allow-headers": "*",
  };
}

function json(body, status = 200, maxAge = 0) {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      ...corsHeaders(),
      "content-type": "application/json; charset=utf-8",
      "cache-control": maxAge > 0 ? `public, max-age=${maxAge}` : "no-store",
    },
  });
}

function text(body, status = 200) {
  return new Response(body, {
    status,
    headers: { ...corsHeaders(), "content-type": "text/plain; charset=utf-8" },
  });
}
