# Changelog

All notable changes to the Supply Chain Risk Intelligence Dashboard are documented here.

---

## [Unreleased] — Zero-keyword baseline fetch returns full article set

### Fixed

- **Only ~10 articles returned on a zero-keyword force refresh** — three
  compounding limits caused this:

  1. `MAX_PER_ENTITY = 20` was used for the baseline even though it spans all
     7 feed groups (~30+ feeds). With hundreds of scoring candidates, only the
     top 20 entered gate filtering. After the ≥2-signal baseline gate roughly
     half survived, producing 8–12 articles. Fixed by adding `MAX_PER_BASELINE
     = 200` and passing it as `max_results` when `etype == "baseline"` in both
     `_live_fetch` and `_filter_db_articles`.

  2. `is_relevant_for_baseline` required ≥2 disruption signals — appropriate
     when the baseline is one of several entities (prevents noise from
     drowning out entity-specific results) but too strict when the user enters
     zero keywords and the baseline is the *only* entity. Added a `strict`
     boolean parameter (default `True`); both fetch paths detect the
     baseline-only case and pass `strict=False`, lowering the threshold to ≥1
     signal.

  3. `MAX_FINAL = 15` capped the output before the above two fixes could have
     any effect. Raised to `25`.

---

## [Unreleased] — Ollama Backend + LLM-Driven Entity Filtering

### Changed

- **Switched default LLM backend to Ollama** (`.env` `LLM_BACKEND=ollama`,
  `LLM_RATE_LIMIT_SECONDS=0`). Gemini free tier is capped at 15 RPM; Ollama
  runs locally with no rate limit, enabling far higher classification
  throughput per worker cycle.

- **LLM batch size now scales with backend** (`app.py` `_run_llm_batch`,
  `worker.py`). When `LLM_RATE_LIMIT_SECONDS=0` (Ollama), each worker cycle
  classifies up to 50 articles instead of 15. When rate limit > 0 (Gemini),
  batch stays at 15 to avoid hitting the API cap.

- **DB cache path uses LLM entity matching instead of keyword Gate C**
  (`app.py` `_filter_db_articles`). Previously, cached articles were filtered
  by whether entity keywords appeared literally in the raw article text (Gate
  C). Now, if an article has been LLM-classified, the filter checks the LLM's
  extracted `affected_entities`, `affected_industries`, and `affected_regions`
  fields against the user's entity keywords. This catches semantic matches that
  keyword Gate C misses — e.g. an article about "Apple halting iPhone
  production" surfaces under a Foxconn supplier profile even if "foxconn"
  doesn't appear in the text. Unclassified articles still fall back to Gate C.

- **`affected_entities` added to LLM classification response** (`app.py`
  `_db_row_to_article`). The field was stored in the DB but not included in
  the article dict returned to the frontend or used in filtering. Required for
  the LLM entity matching above.

---

## [v9] — LLM Classification + Background Worker + SQLite Persistence

### Added

- **`schema.sql`** — SQLite schema for the `articles` table. Stores article
  content, gate pass/fail flags, keyword scores, LLM classification results
  (disruption type, severity, affected entities/industries/regions, summary),
  and a deduplication cluster ID column for future use.

- **`db.py`** — SQLite helper module. `init_db()` creates the schema on
  startup. `insert_article()` uses `INSERT OR IGNORE` so the same URL is never
  double-stored. `get_recent_articles()` returns gate-passed articles for the
  cache query path. `get_unclassified()` feeds the LLM batch loop.
  `mark_classified()` writes all LLM result fields back to the row.

- **`llm.py`** — LLM abstraction layer. Supports Gemini Flash (default, free
  tier 15 RPM) and a local Ollama instance. Backend is selected via
  `LLM_BACKEND` env var — no code change needed to swap. Shared
  `_build_prompt()` instructs the model to return a fixed JSON schema
  (disruption type, severity, affected industries/regions, one-sentence
  summary). `is_configured()` guard prevents silent failures when no API key
  is set. `_validate()` coerces any off-schema severity strings to `LOW`.

- **`worker.py`** — Standalone pipeline script. `run_pipeline()` lazy-imports
  from `app.py` to avoid circular import errors at module load time. Can be
  run manually (`python worker.py`) or called by APScheduler. Fetches baseline
  RSS, stores new gate-B-passed articles, then runs up to 15 LLM
  classifications per cycle with configurable rate limiting.

- **`POST /analyze/refresh`** endpoint — Forces a live RSS fetch for the
  submitted entity profile, bypassing the DB cache. Returns the same JSON
  shape as `/analyze`. Used when the analyst needs data fresher than
  `CACHE_MAX_AGE_HOURS`.

- **`GET /status`** endpoint — Returns DB article count, scheduler state, LLM
  backend name, and whether the API key is configured. Useful for health
  checks and debugging.

- **APScheduler background worker** (in `app.py`) — Starts on Flask startup
  (guarded against Werkzeug reloader double-start). Calls
  `run_baseline_pipeline()` every `WORKER_INTERVAL_MINUTES` (default 30 min).
  Keeps the DB cache warm so subsequent `/analyze` calls are fast.

- **Phase 3 regional RSS feeds** — Added to fill geopolitical and materials
  coverage gaps:
  - Economic Times (`economictimes.indiatimes.com`) → `geopolitics`: South
    Asia trade/policy; covers India manufacturing and pharma API supply chain.
  - Hindu Business Line (`thehindubusinessline.com`) → `commodities`: South
    Asia agricultural and commodity pricing.
  - Yonhap News (`en.yna.co.kr`) → `manufacturing`: South Korea
    semiconductor, shipbuilding, and electronics official wire.
  - Global Times (`globaltimes.cn`) → `geopolitics`: China-perspective
    coverage of trade and industrial policy (counterbalances Western sources).
  - MercoPress (`en.mercopress.com`) → `geopolitics`: Latin America mining,
    agriculture, and critical minerals (lithium triangle, copper, soy).
  - Mining Weekly (`miningweekly.com`) → new `materials` category: Africa
    critical minerals (cobalt, platinum, rare earths) — previously no feed
    covered this. `ENTITY_FEED_MAP` updated to include `materials` under
    `material` and `baseline` entity types.
  - Euractiv (`euractiv.com`) → `geopolitics`: EU regulatory coverage (CBAM,
    ESG, export controls) that directly affects supply chain compliance.

- **`python-dotenv`** dependency — Loads `.env` automatically on startup so
  `GEMINI_API_KEY` and other env vars don't need to be exported manually.

### Changed

- **`POST /analyze` — fast cache path** — Now queries SQLite first. If
  gate-passed articles from the last `CACHE_MAX_AGE_HOURS` (default 2 h)
  exist, Gate C filtering is applied in-memory and results are returned in
  <100ms. Falls back to live RSS fetch (original 10-30s path) only when the
  cache is cold or empty. Live-fetched results are stored in the DB for future
  cache hits.

- **LLM severity promotion** — When an article has been LLM-classified and the
  LLM assigns a higher severity than the keyword heuristic, `impact_level` is
  promoted in the response. Keyword scoring remains the fallback when LLM data
  is not yet available.

- **`CACHE_MAX_AGE_HOURS` constant** (default 2) — Controls how old the DB
  cache can be before a live fetch is triggered. Configurable via env var.

- **`requirements.txt`** — Added `apscheduler>=3.10`, `requests>=2.31`,
  `python-dotenv>=1.0`.

- **`templates/index.html`** — Added AI badge (purple, brain icon) on LLM-
  classified articles. Replaces article description with LLM one-sentence
  summary when available. Shows affected regions inline. Added `Force Refresh`
  button that calls `/analyze/refresh`. Analyze button passes `forceRefresh`
  flag. Cache/Live provenance shown next to the timestamp in the results header.

### Fixed

- **Windows cp1252 console encoding** — Replaced Unicode `→` arrow characters
  in `db.py` and `app.py` print statements with ASCII `->` to prevent
  `UnicodeEncodeError` on Windows terminals with non-UTF-8 codepage.

- **RSS fetch hanging indefinitely** — `feedparser.parse()` has no built-in
  timeout; any unresponsive feed blocked the entire request thread. Fixed by
  calling `socket.setdefaulttimeout(RSS_TIMEOUT)` (default 8 s) at startup so
  every network call across the process is capped. `RSS_TIMEOUT` and
  `RSS_WORKERS` env vars (already in `.env`) are now actually wired up.

- **Serial RSS fetching causing 60–150 s response times** — Feeds were fetched
  one-by-one. With 30+ feeds across 5 entity types each taking 1–3 s, a cold
  request could take over a minute. Replaced the serial loop with a
  `ThreadPoolExecutor` (`RSS_WORKERS=12` threads). All feeds for an entity type
  now run in parallel; total fetch time drops to roughly `max(feed_times)`
  instead of `sum(feed_times)` — typically 8–15 s on a cold cache.

---

## [Unreleased] — Precision Filter Bug Fixes + RSS Feed Overhaul

### Changed — RSS Sources (`app.py` `RSS_FEEDS` / `ENTITY_FEED_MAP`)

#### Removed
- **Bloomberg Markets** (`feeds.bloomberg.com/markets/news.rss`) — Bloomberg
  discontinued public RSS feeds around 2021; the endpoint returns nothing useful.
- **Financial Times** (`ft.com/rss/home`) — Paywalled. RSS returns headline only,
  no description text, so keyword matching against the body always scores 0.
- **Wall Street Journal** (`wsj.com/xml/rss/3_7085.xml`) — Same paywall issue as FT;
  description field is empty, making all gate checks fail silently.
- **Metal Bulletin** (`metalbulletin.com/rss`) — Rebranded to Fastmarkets in 2019;
  the old URL 404s and feedparser returns an empty feed silently.

#### Replaced / Added
- **South China Morning Post** (`scmp.com/rss/5/feed`) — Added to `geopolitics`.
  Fills the Asia-Pacific gap left by removing Bloomberg/FT/WSJ; strong China and
  Southeast Asia trade coverage that directly overlaps with the default ENTITY_ALIASES.
- **Nikkei Asia** (`asia.nikkei.com/rss/feed/nar`) — Added to `geopolitics`.
  Primary English-language source for Japan, South Korea, and Taiwan supply chain
  and semiconductor news — the regions most heavily represented in ENTITY_ALIASES.
- **Fastmarkets** (`fastmarkets.com/rss`) — Added to `commodities`.
  Direct replacement for the defunct Metal Bulletin URL; same publisher, post-rebrand
  URL covering metals, battery materials, and critical minerals.
- **Argus Media** (`argusmedia.com/rss/news`) — Added to `commodities`.
  Covers energy commodities (LNG, crude, coal) and petrochemicals with a supply-chain
  disruption angle that OilPrice.com misses.
- **Natural Gas Intelligence** (`naturalgasintel.com/feed/`) — Added to `commodities`.
  Fills LNG/pipeline supply chain gap; `SUPPLY_CHAIN_KEYWORDS` includes "lng" and
  "natural gas" but no previous feed targeted them directly.
- **EE Times** (`eetimes.com/feed/`) — Added to `manufacturing`.
  Chip-industry news covering foundry capacity, fab disruptions, and component
  shortages. Semiconductor Digest alone was insufficient for entities like TSMC/Samsung.
- **Semiconductor Engineering** (`semiengineering.com/feed/`) — Added to `manufacturing`.
  Deep technical supply chain coverage: packaging, advanced nodes, yield issues —
  the kind of early-warning signals that precede formal shortage announcements.
- **Electronic Design** (`electronicdesign.com/rss/content/news`) — Added to `manufacturing`.
  Broader component and electronics manufacturing coverage complementing the two
  semiconductor-specific feeds above.
- **NASA Earth Observatory — Natural Hazards** (`earthobservatory.nasa.gov/feeds/natural-hazards.rss`)
  Added to `climate`. Previous climate feeds were all acute-disaster response sources
  (ReliefWeb, GDACS); NASA provides earlier-stage hazard alerts before a disaster is
  formally declared — useful for agricultural and energy supply chain risk.
- **US Drought Monitor** (`drought.gov/news/feed`) — Added to `climate`.
  Slow-onset drought risk affects grain, fertiliser, and water-intensive manufacturing
  supply chains. None of the previous four climate feeds covered this signal type.
- **New `pharma` feed group** — Added three feeds (`fiercepharma.com`,
  `pharmaceutical-technology.com`, `drugchannels.net`). The keywords "pharma" and
  "active ingredient" appear in `SUPPLY_CHAIN_KEYWORDS` but no feed group targeted
  pharmaceutical supply chains; any pharma entity was silently falling back to generic
  manufacturing feeds with low keyword overlap.
- **`ENTITY_FEED_MAP` updated** — `pharma` group added to `supplier`, `material`,
  `facility`, and `baseline` entity types so the new feeds are actually queried.

### Fixed
- **`MIN_HITS` threshold too strict** (`app.py:50`)
  Lowered from `3` to `1`. The pre-fetch score gate was silently dropping relevant
  articles that only scored 1–2 (e.g. an article mentioning "Foxconn" + "Zhengzhou"
  scored 2 and never reached Gate B/C). Gates B and C now handle precision filtering.

- **`MAX_PER_ENTITY` candidate buffer too small** (`app.py:48`)
  Raised from `5` to `20`. With `MIN_HITS=1`, more articles become score-eligible, but
  the old cap of 5 meant the gates rarely had enough material to find genuinely relevant
  results. `MAX_FINAL=15` still limits the total output.

- **Short entity names (≤2 chars) silently dropped** (`app.py:441`)
  `_tokenise` required `len(w) >= 3`, so company names like "LG", "BP", "3M" produced
  zero tokens and the entity was skipped with "insufficient signal". Changed to
  `len(w) >= 2`.

- **No word-boundary protection for short entity keywords** (`app.py:290`)
  Added `_kw_in_text()` helper. Short keywords (≤3 chars) now use `\b...\b` regex
  matching to prevent "lg" matching inside "flag", "algae", etc. Applied in both the
  fetch scorer and Gate C.

- **Alias expansion via substring matching injected wrong aliases** (`app.py:474`)
  `token in alias_key` is a substring check. The token "port" (from e.g. "Port of
  Hamburg") satisfied `"port" in "shanghai port"` and `"port" in "busan port"`, adding
  Shanghai/Busan aliases to an unrelated entity's keyword set. Added `len(token) < 5`
  guard to the token-based fallback; the phrase-match path is unaffected.

- **`near_entity()` only checked first occurrence of long disruption signals** (`app.py:318`)
  `t.find(signal)` returns only the first match position. If an entity keyword appeared
  near a later occurrence of the signal, the proximity check failed and the article was
  downgraded from HIGH → MEDIUM/LOW. Replaced with `re.finditer(re.escape(signal), t)`
  to check all occurrences.

- **Gate A blocked valid entity-specific articles** (`app.py:400`)
  `is_relevant_for_entity()` required Gate A (supply-chain vocabulary), Gate B
  (disruption signal), and Gate C (entity keyword) to all pass. Niche but relevant
  articles (e.g. "TSMC operations suspended") could fail Gate A while passing B and C.
  Gate A removed from entity-specific checks — Gate C already confirms domain relevance.
  Gate A is still enforced for the Global Baseline.

---

## [v8] — Precision Filtering

### Fixed
- Supplier aliases no longer include generic material words (e.g. "semiconductor",
  "chip", "foundry" removed from TSMC/Samsung alias lists to prevent unrelated articles
  matching via broad commodity terms).
- `POSITIVE_ONLY_SIGNALS` expanded with award ceremonies, government grants, policy
  welcomes, and partnership announcements to better exclude non-risk news.
- `classify_impact()` now performs a proximity check: CRITICAL/HIGH are only assigned
  when a disruption signal appears within 120 characters of an entity keyword.
- JSON output always overwrites the daily file instead of appending, preventing stale
  article accumulation across runs.

---

## [v7] — Entity-Specific Filtering (Gate C)

### Added
- Gate C: articles must contain at least one entity-specific keyword to be counted under
  that entity. Prevents generic supply-chain articles (e.g. "Bangladesh airfreight
  rates") from matching unrelated entities.
- Alias expansion via `ENTITY_ALIASES` and `_expand_with_aliases()` for richer keyword
  matching (e.g. "tsmc" expands to "taiwan semiconductor", "hsinchu fab", etc.).
- `_best_category()` re-attributes articles to the entity with the strongest keyword
  match after deduplication.

---

## [v6] — Baseline

Initial tracked version. Basic RSS fetching with supply-chain keyword and disruption
signal filtering, no entity-specific gates.
