"""
app.py — Supply Chain Risk Intelligence Dashboard  (v9 — LLM + Background Worker)
===================================================================================

New in v9 (over v8):
────────────────────
1. SQLITE PERSISTENCE
   Every article that passes gate filters is stored in data/articles.db.
   Articles are never re-fetched if the URL already exists in the DB.

2. FAST CACHE PATH
   POST /analyze checks the DB first. If articles from the last
   CACHE_MAX_AGE_HOURS hours exist, they are returned immediately (<100ms).
   Falls back to live RSS fetch when the cache is cold or stale.

3. BACKGROUND WORKER (APScheduler)
   A background thread fetches the global baseline feeds every
   WORKER_INTERVAL_MINUTES (default 30) and stores new articles in the DB.
   This keeps the cache warm between user-triggered analyses.

4. LLM CLASSIFICATION (Gemini Flash / Ollama)
   Gate-passed articles are sent to an LLM for structured classification:
   disruption type, severity, affected industries/regions, and a one-line
   summary. Results are stored in the DB and surfaced in the API response.
   Set GEMINI_API_KEY in .env and LLM_BACKEND=gemini to enable.

5. PHASE 3 REGIONAL RSS FEEDS
   South Asia (Economic Times, Hindu Business Line), East Asia (Yonhap),
   Latin America (MercoPress), Africa (Mining Weekly), Europe (Euractiv),
   and China perspective (Global Times) added for broader geopolitical
   and materials coverage.

6. POST /analyze/refresh
   Triggers an immediate live fetch for the submitted entity profile and
   re-populates the DB cache, bypassing the cache-age check.
"""

import os
import re
import json
import time
import socket
import hashlib
import unicodedata
import feedparser

from concurrent.futures import ThreadPoolExecutor
from flask import Flask, render_template, request, jsonify
from datetime import datetime, timedelta
from pathlib import Path

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass  # python-dotenv is optional; env vars can be set another way

import db

app = Flask(__name__)
app.secret_key = "scri-2024-key"

# Initialise SQLite on startup
db.init_db()


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 1 — GLOBAL CONSTANTS
# ══════════════════════════════════════════════════════════════════════════════

DAYS_BACK            = 14   # look-back window for RSS and DB queries
MAX_PER_ENTITY       = 20   # candidate buffer per user-defined entity
MAX_PER_BASELINE     = 200  # larger pool for the global baseline (spans all feeds)
MAX_FINAL            = 25   # max articles in final response
MIN_HITS             = 1    # minimum keyword score to admit a candidate
CACHE_MAX_AGE_HOURS  = int(os.getenv("CACHE_MAX_AGE_HOURS", "2"))
RSS_TIMEOUT          = int(os.getenv("RSS_TIMEOUT",  "8"))   # seconds per feed
RSS_WORKERS          = int(os.getenv("RSS_WORKERS",  "12"))  # parallel feed threads

# Apply socket timeout globally so feedparser never hangs indefinitely
socket.setdefaulttimeout(RSS_TIMEOUT)

DATA_DIR = Path("data/news")
DATA_DIR.mkdir(parents=True, exist_ok=True)


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 2 — RSS FEED REGISTRY
# ══════════════════════════════════════════════════════════════════════════════

RSS_FEEDS = {
    "logistics": [
        "https://www.freightwaves.com/news/feed",
        "https://www.supplychaindive.com/feeds/news/",
        "https://www.joc.com/rss/all",
        "https://lloydslist.maritimeintelligence.informa.com/rss",
        "https://www.maritimeexecutive.com/rss",
        "https://splash247.com/feed/",
        "https://theloadstar.com/feed/",
        "https://www.hellenicshippingnews.com/feed/",
        "https://www.tradewindsnews.com/rss",
    ],
    "geopolitics": [
        "https://feeds.reuters.com/reuters/businessNews",
        # Bloomberg RSS discontinued ~2021; FT and WSJ paywalled (empty descriptions).
        # Replaced with open Asia-Pacific sources.
        "https://www.scmp.com/rss/5/feed",
        "https://asia.nikkei.com/rss/feed/nar",
        "https://rss.dw.com/rdf/rss-en-bus",
        "https://www.aljazeera.com/xml/rss/all.xml",
        "https://feeds.bbci.co.uk/news/business/rss.xml",
        # Phase 3: South Asia, East Asia, Latin America, Europe
        "https://economictimes.indiatimes.com/rssfeedstopstories.cms",
        "https://www.globaltimes.cn/rss",
        "https://en.mercopress.com/rss",
        "https://www.euractiv.com/sections/economy-jobs/feed/",
    ],
    "commodities": [
        "https://www.agrimoney.com/rss.xml",
        "https://oilprice.com/rss/main",
        "https://www.mining.com/feed/",
        # Metal Bulletin rebranded to Fastmarkets in 2019; old URL dead.
        "https://www.fastmarkets.com/rss",
        "https://www.worldgrain.com/rss",
        "https://www.agriculture.com/rss/news_rss.xml",
        "https://www.icis.com/explore/resources/news/rss/",
        "https://www.steelorbis.com/steel-news/rss.xml",
        "https://www.argusmedia.com/rss/news",
        "https://www.naturalgasintel.com/feed/",
        # Phase 3: South Asia commodities
        "https://www.thehindubusinessline.com/economy/feeder/default.rss",
    ],
    "manufacturing": [
        "https://www.industryweek.com/rss",
        "https://www.manufacturingglobal.com/rss.xml",
        "https://www.supplychainbrain.com/rss/latest",
        "https://www.logisticsmgmt.com/rss",
        "https://www.industrytoday.com/feed/",
        "https://semiconductordigest.com/feed/",
        "https://www.just-auto.com/rss",
        # Semiconductor gap: added dedicated EDA/chip-design news sources.
        "https://www.eetimes.com/feed/",
        "https://www.semiengineering.com/feed/",
        "https://www.electronicdesign.com/rss/content/news",
        # Phase 3: South Korea (shipbuilding, electronics, semiconductors)
        "https://en.yna.co.kr/RSS/news.xml",
    ],
    "climate": [
        "https://reliefweb.int/disasters/rss.xml",
        "https://www.preventionweb.net/news/rss.xml",
        "https://www.who.int/rss-feeds/news-english.xml",
        "https://www.gdacs.org/xml/rss.xml",
        # Added slow-onset risk sources (drought, long-range hazards).
        "https://www.earthobservatory.nasa.gov/feeds/natural-hazards.rss",
        "https://www.drought.gov/news/feed",
    ],
    # pharma referenced in SUPPLY_CHAIN_KEYWORDS but had no dedicated feeds.
    "pharma": [
        "https://www.fiercepharma.com/rss/xml",
        "https://www.pharmaceutical-technology.com/feed/",
        "https://www.drugchannels.net/feeds/posts/default",
    ],
    # Phase 3: Africa critical minerals (cobalt, platinum, rare earths)
    "materials": [
        "https://www.miningweekly.com/page/rss-feeds",
    ],
}

ENTITY_FEED_MAP = {
    "supplier":  ["manufacturing", "geopolitics", "logistics", "pharma"],
    "material":  ["commodities",   "geopolitics", "climate",   "pharma", "materials"],
    "logistics": ["logistics",     "geopolitics"],
    "facility":  ["manufacturing", "climate",     "logistics", "pharma"],
    "baseline":  ["logistics", "geopolitics", "commodities", "manufacturing",
                  "climate", "pharma", "materials"],
}


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 3 — KNOWN ENTITY ALIASES
# ══════════════════════════════════════════════════════════════════════════════

ENTITY_ALIASES = {
    # ── Suppliers ────────────────────────────────────────────────────────────
    # Aliases use company name + country/location ONLY — no generic material
    # words (chip, semiconductor, foundry) to prevent broad false matches.
    "tsmc":                  ["tsmc", "taiwan semiconductor manufacturing",
                              "taiwan semiconductor", "taiwan chip", "hsinchu fab",
                              "taiwan foundry"],
    "foxconn":               ["foxconn", "hon hai", "foxconn technology",
                              "foxconn industrial", "zhengzhou foxconn"],
    "samsung semiconductor": ["samsung semiconductor", "samsung foundry",
                              "samsung electronics memory", "samsung hbm",
                              "hwaseong fab", "pyeongtaek fab"],

    # ── Materials ────────────────────────────────────────────────────────────
    "rare earth metals":     ["rare earth", "rare-earth", "neodymium", "dysprosium",
                              "cobalt", "lithium", "gallium", "germanium",
                              "critical mineral", "critical minerals"],
    "silicon wafers":        ["silicon wafer", "polysilicon", "siltronic",
                              "shin-etsu", "sumco", "wafer supply"],

    # ── Ports / logistics ────────────────────────────────────────────────────
    "shanghai port":         ["shanghai port", "port of shanghai", "yangshan",
                              "waigaoqiao", "shanghai container"],
    "busan port":            ["busan port", "port of busan", "pusan port",
                              "busan terminal"],

    # ── Countries / regions ──────────────────────────────────────────────────
    "taiwan":                ["taiwan", "taipei", "strait of taiwan",
                              "taiwan strait", "cross-strait"],
    "china":                 ["china", "chinese", "prc", "beijing", "shenzhen",
                              "guangdong", "guangzhou"],
    "south korea":           ["south korea", "south korean", "seoul", "korea semiconductor"],
    "japan":                 ["japan", "japanese", "tokyo", "osaka", "japan supply"],
    "india":                 ["india", "indian", "bangalore", "bengaluru", "india manufacturing"],
    "germany":               ["germany", "german", "munich", "deutschland", "germany logistics"],

    # ── Logistics routes ─────────────────────────────────────────────────────
    "maersk":                ["maersk", "a.p. moller", "ap moller"],
    "hapag-lloyd":           ["hapag-lloyd", "hapag lloyd", "hapag"],
    "asia-europe":           ["asia-europe", "asia europe", "suez canal", "red sea",
                              "indian ocean route", "malacca strait",
                              "strait of malacca", "europe asia shipping"],
    "asia-us":               ["asia-us", "asia us", "transpacific", "trans-pacific",
                              "long beach port", "los angeles port", "seattle port",
                              "pacific shipping"],
}


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 4 — DISRUPTION SIGNAL TAXONOMY
# ══════════════════════════════════════════════════════════════════════════════

CRITICAL_SIGNALS = [
    "halt", "shut down", "shutdown", "suspended", "closure", "closed",
    "blockade", "force majeure", "emergency", "grounded", "seized",
    "sanctions", "export ban", "import ban", "embargo", "war", "invasion",
    "military action", "coup", "nationalised", "nationalized",
    "strike", "work stoppage", "lockout",
    "explosion", "fire", "dam break", "chemical spill",
    "bankruptcy", "insolvency", "liquidation", "defaulted",
    "pandemic", "quarantine lockdown",
]

HIGH_SIGNALS = [
    "disruption", "congestion", "port closure", "canal closure", "vessel delay",
    "rerouted", "diverted", "piracy", "hijacked", "grounding", "aground",
    "flood", "earthquake", "typhoon", "cyclone", "hurricane", "tornado",
    "wildfire", "drought", "freeze", "heatwave", "tsunami", "landslide",
    "tariff", "trade war", "trade dispute", "anti-dumping", "quota",
    "export restriction", "import restriction",
    "shortage", "delay", "backlog", "stockout", "rationing", "allocation",
    "price surge", "price spike", "soaring", "surging", "price crisis",
    "recall", "product ban", "safety halt", "compliance failure",
    "protest", "unrest", "labour shortage", "worker shortage",
    "cyber attack", "ransomware", "system outage", "data breach",
    "power outage", "blackout", "grid failure", "fuel shortage",
    "outbreak", "epidemic", "quarantine", "border closure",
]

MEDIUM_SIGNALS = [
    "risk", "concern", "warning", "tension", "alert", "monitor",
    "slowdown", "pressure", "decline", "volatility", "uncertainty",
    "investigation", "fine", "penalty", "review", "scrutiny",
    "inflation", "cost increase", "energy crisis",
    "capacity crunch", "equipment shortage", "driver shortage",
    "crop failure", "water shortage", "heat stress",
]

DISRUPTION_SIGNALS_ANY = list(dict.fromkeys(
    CRITICAL_SIGNALS + HIGH_SIGNALS + MEDIUM_SIGNALS + [
        "supply chain", "disruption", "shortage", "delay", "conflict",
        "diverted", "divert", "reroute", "rerouted", "cancelled", "reversed",
        "crises", "crisis", "affected", "impacted", "halted",
    ]
))

SUPPLY_CHAIN_KEYWORDS = [
    "supply chain", "port", "shipping", "freight", "logistics", "cargo",
    "vessel", "manufacturing", "factory", "plant", "warehouse",
    "semiconductor", "lithium", "rare earth", "commodity",
    "trade", "import", "export", "tariff", "sanctions",
    "shortage", "disruption", "delay", "mining", "refinery",
    "assembly", "production", "container", "maritime", "tanker",
    "carrier", "rail", "trucking", "customs",
    "fertilizer", "fertiliser", "wheat", "grain", "soybeans",
    "diesel", "fuel oil", "cobalt", "nickel", "copper",
    "aluminium", "aluminum", "steel", "polysilicon", "palladium",
    "phosphate", "potash", "lng", "crude oil", "natural gas",
    "semiconductor fab", "foundry", "wafer", "chip", "battery",
    "ev battery", "active ingredient", "pharma",
]

POSITIVE_ONLY_SIGNALS = [
    # Growth / records
    "record growth", "record revenue", "record export", "record production",
    "record shipment", "best quarter",
    # Awards / recognition
    "receives award", "wins award", "awarded the", "achievement award",
    "startup of the year", "company of the year", "award for",
    # Grants / government investment
    "awarded grant", "awarded funding", "awards grant", "awards funding",
    "letter of intent", "signs loi", "proposed award", "chips award",
    # Partnerships / agreements
    "new contract", "agreement signed", "signs agreement", "signs distribution",
    "distribution agreement", "partnership agreement", "collaboration agreement",
    "multi-year agreement", "deepens collaboration", "deepen collaboration",
    # Expansion / investment
    "expansion", "inaugurates", "milestone", "new facility", "opens new",
    "celebrates", "investment in", "optimise operations", "enhance production",
    "capacity increase", "launches new", "boosts output", "groundbreaking",
    "ribbon cutting", "new plant", "new hub",
    # Policy welcomes / industry statements
    "welcomed the", "welcomes the", "pleased to announce", "proud to announce",
    "today announced", "today welcomed", "important next step",
    "tech sovereignty", "industrial reality", "ambition into",
    # Positive outlook
    "ready to adapt", "demonstrates ability", "optimistic", "poised for growth",
]


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 5 — FILTER FUNCTIONS
# ══════════════════════════════════════════════════════════════════════════════

def _contains_signal(text: str, signal: str) -> bool:
    if len(signal) <= 5:
        return bool(re.search(r'\b' + re.escape(signal) + r'\b', text))
    return signal in text


def _kw_in_text(kw: str, text: str) -> bool:
    if len(kw) <= 3:
        return bool(re.search(r'\b' + re.escape(kw) + r'\b', text))
    return kw in text


def classify_impact(text: str, entity_kws: set = None) -> str:
    t = text.lower()

    if entity_kws:
        def near_entity(signal: str) -> bool:
            if len(signal) <= 5:
                matches = [m.start() for m in re.finditer(r'\b' + re.escape(signal) + r'\b', t)]
            else:
                matches = [m.start() for m in re.finditer(re.escape(signal), t)]
            for idx in matches:
                window = t[max(0, idx - 120): idx + 120 + len(signal)]
                if any(kw in window for kw in entity_kws):
                    return True
            return False

        if any(near_entity(s) for s in CRITICAL_SIGNALS): return "CRITICAL"
        if any(near_entity(s) for s in HIGH_SIGNALS):     return "HIGH"
        if any(_contains_signal(t, s) for s in MEDIUM_SIGNALS): return "MEDIUM"
        return "LOW"
    else:
        if any(_contains_signal(t, s) for s in CRITICAL_SIGNALS): return "CRITICAL"
        if any(_contains_signal(t, s) for s in HIGH_SIGNALS):     return "HIGH"
        if any(_contains_signal(t, s) for s in MEDIUM_SIGNALS):   return "MEDIUM"
        return "LOW"


def has_disruption_signal(text: str) -> bool:
    t = text.lower()
    return any(_contains_signal(t, s) for s in DISRUPTION_SIGNALS_ANY)


def is_positive_only(article: dict) -> bool:
    text = (article.get("title", "") + " " + article.get("description", "")).lower()
    has_positive   = any(s in text for s in POSITIVE_ONLY_SIGNALS)
    has_disruption = has_disruption_signal(text)
    return has_positive and not has_disruption


def article_matches_entity(article: dict, entity_keywords: set) -> bool:
    text = (article.get("title", "") + " " + article.get("description", "")).lower()
    single_kw = {kw for kw in entity_keywords if " " not in kw}
    phrase_kw = {kw for kw in entity_keywords if " " in kw}
    if any(_kw_in_text(kw, text) for kw in single_kw):
        return True
    if any(ph in text for ph in phrase_kw):
        return True
    return False


def is_relevant_for_entity(article: dict, entity_kws: set) -> bool:
    text = (article.get("title", "") + " " + article.get("description", "")).lower()
    gate_b = has_disruption_signal(text)
    gate_c = article_matches_entity(article, entity_kws)
    return gate_b and gate_c


def is_relevant_for_baseline(article: dict, strict: bool = True) -> bool:
    """
    strict=True  (default, used when user has defined entities): requires ≥2
                 disruption signals to avoid noise in the global baseline row.
    strict=False (used when baseline is the only entity, i.e. zero keywords
                 entered): requires only ≥1 signal so the user sees a full
                 set of articles rather than the 8-10 that survive the double
                 filter against a 20-article candidate pool.
    """
    text = (article.get("title", "") + " " + article.get("description", "")).lower()
    if not any(kw in text for kw in SUPPLY_CHAIN_KEYWORDS):
        return False
    signal_count = sum(1 for s in DISRUPTION_SIGNALS_ANY if s in text)
    return signal_count >= (2 if strict else 1)


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 6 — ENTITY KEYWORD BUILDER
# ══════════════════════════════════════════════════════════════════════════════

_STOPWORDS = {
    "a","an","the","of","in","on","at","to","for","and","or","but",
    "is","are","was","were","be","been","by","from","with","as",
    "its","it","this","that","these","those","we","our","my","your",
    "no","not","also","than","more","very","just","only","both",
    "global", "international", "new", "latest", "update", "report",
    "company", "group", "corp", "inc", "ltd", "co",
}


def _tokenise(text: str) -> list:
    words = re.sub(r"[^a-z0-9\s]", " ", text.lower()).split()
    return [w for w in words if len(w) >= 2 and w not in _STOPWORDS]


def _clean(val) -> str:
    return val.strip() if isinstance(val, str) else ""


def _expand_with_aliases(tokens: set, phrases: list) -> set:
    expanded = set(tokens)
    all_text = " ".join(phrases).lower()
    for alias_key, alias_list in ENTITY_ALIASES.items():
        if alias_key in all_text:
            expanded.update(alias_list)
    for token in tokens:
        if len(token) < 5:
            continue
        for alias_key, alias_list in ENTITY_ALIASES.items():
            if token in alias_key or alias_key in token:
                expanded.update(alias_list)
    return expanded


def entity_keywords(entity_type: str, fields: dict) -> set | None:
    tokens = set()
    raw_phrases = []

    if entity_type == "supplier":
        name     = _clean(fields.get("name",     ""))
        material = _clean(fields.get("material", ""))
        location = _clean(fields.get("location", ""))
        raw_phrases = [name, material, location]

    elif entity_type == "material":
        commodity = _clean(fields.get("commodity", ""))
        region    = _clean(fields.get("region",    ""))
        if not commodity or len(_tokenise(commodity)) == 0:
            return None
        raw_phrases = [commodity, region]

    elif entity_type == "logistics":
        port    = _clean(fields.get("port",    ""))
        carrier = _clean(fields.get("carrier", ""))
        route   = _clean(fields.get("route",   ""))
        raw_phrases = [port, carrier, route]

    elif entity_type == "facility":
        name     = _clean(fields.get("name",     ""))
        location = _clean(fields.get("location", ""))
        raw_phrases = [name, location]

    else:
        return None

    for phrase in raw_phrases:
        tokens.update(_tokenise(phrase))

    for phrase in raw_phrases:
        cleaned = phrase.lower().strip()
        if cleaned and " " in cleaned:
            tokens.add(cleaned)

    if not tokens:
        return None

    if entity_type == "supplier":
        name_loc_phrases = [raw_phrases[0], raw_phrases[2]]
        tokens = _expand_with_aliases(tokens, name_loc_phrases)
    else:
        tokens = _expand_with_aliases(tokens, raw_phrases)

    return tokens


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 7 — RSS FETCHER
# ══════════════════════════════════════════════════════════════════════════════

def _article_id(title: str, url: str = "") -> str:
    cleaned = re.sub(r"[^a-z0-9]", "", (title + url).lower())
    return hashlib.md5(cleaned.encode()).hexdigest()


def _parse_published(entry) -> datetime | None:
    if hasattr(entry, "published_parsed") and entry.published_parsed:
        try:
            return datetime(*entry.published_parsed[:6])
        except Exception:
            pass
    return None


def _fetch_one_feed(args: tuple) -> list:
    """Fetch and score a single RSS feed. Runs inside a ThreadPoolExecutor worker."""
    feed_url, group, single_kw, phrase_kw, cutoff, keywords = args
    try:
        feed        = feedparser.parse(feed_url)
        source_name = feed.feed.get("title", feed_url.split("/")[2])
        results     = []

        for entry in feed.entries:
            title   = entry.get("title",   "") or ""
            summary = (entry.get("summary", "")
                       or entry.get("description", "") or "")
            text    = (title + " " + summary).lower()

            score  = sum(1 for kw in single_kw if _kw_in_text(kw, text))
            score += sum(2 for ph in phrase_kw if ph in text)
            if score < MIN_HITS:
                continue

            pub_dt = _parse_published(entry) or datetime.utcnow()
            if pub_dt < cutoff:
                continue

            results.append({
                "title":        title,
                "description":  summary[:350],
                "source":       source_name,
                "publishedAt":  pub_dt.isoformat(),
                "url":          entry.get("link", "#"),
                "urlToImage":   "",
                "impact_level": classify_impact(title + " " + summary, keywords),
                "_api":         "RSS",
                "_score":       score,
                "_feed_group":  group,
            })
        return results
    except Exception as exc:
        print(f"[RSS] {feed_url}: {exc}")
        return []


def fetch_rss_for_entity(keywords: set, entity_type: str,
                         max_results: int = MAX_PER_ENTITY) -> list:
    cutoff      = datetime.utcnow() - timedelta(days=DAYS_BACK)
    feed_groups = ENTITY_FEED_MAP.get(entity_type, ENTITY_FEED_MAP["baseline"])

    single_kw = {kw for kw in keywords if " " not in kw}
    phrase_kw = {kw for kw in keywords if " " in kw}

    # Build one task per feed URL across all groups for this entity type
    tasks = [
        (url, group, single_kw, phrase_kw, cutoff, keywords)
        for group in feed_groups
        for url in RSS_FEEDS.get(group, [])
    ]

    candidates = []
    # RSS_WORKERS threads run in parallel; socket timeout caps each feed at RSS_TIMEOUT s
    with ThreadPoolExecutor(max_workers=RSS_WORKERS) as pool:
        for batch in pool.map(_fetch_one_feed, tasks):
            candidates.extend(batch)

    candidates.sort(key=lambda a: -a["_score"])
    result = candidates[:max_results]
    print(f"[RSS:{entity_type}] {len(tasks)} feeds -> "
          f"{len(result)} articles (from {len(candidates)} candidates)")
    return result


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 8 — _best_category
# ══════════════════════════════════════════════════════════════════════════════

def _best_category(article: dict, fetched_under: str,
                   entity_label_keywords: dict) -> str:
    text = (article.get("title", "") + " " + article.get("description", "")).lower()

    def score(kws: set) -> int:
        s  = sum(1 for kw in kws if " " not in kw and kw in text)
        s += sum(2 for kw in kws if " " in kw     and kw in text)
        return s

    best_label = fetched_under
    best_score = score(entity_label_keywords.get(fetched_under, set()))

    for label, kws in entity_label_keywords.items():
        if label == fetched_under:
            continue
        s = score(kws)
        if s > best_score + 1:
            best_score = s
            best_label = label

    return best_label


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 9 — RISK SCORER
# ══════════════════════════════════════════════════════════════════════════════

def compute_risk(articles: list) -> dict:
    levels = [a.get("impact_level", "LOW") for a in articles]
    score  = (levels.count("CRITICAL") * 10 +
              levels.count("HIGH")     *  5 +
              levels.count("MEDIUM")   *  2 +
              levels.count("LOW")      *  1)

    if score >= 15:
        return dict(level="CRITICAL", color="#DC2626", bg="#FEF2F2",
                    message="⚠️ Immediate action required — Severe disruptions detected across multiple nodes")
    if score >= 8:
        return dict(level="HIGH",     color="#EA580C", bg="#FFF7ED",
                    message="🔴 Elevated risk — Active monitoring and contingency planning strongly recommended")
    if score >= 4:
        return dict(level="MEDIUM",   color="#D97706", bg="#FFFBEB",
                    message="🟡 Moderate disruptions possible — Watch key suppliers and logistics partners")
    return     dict(level="LOW",      color="#059669", bg="#ECFDF5",
                    message="🟢 Stable conditions — Continue routine supply chain monitoring")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 10 — JSON PERSISTENCE
# ══════════════════════════════════════════════════════════════════════════════

def slugify(text: str) -> str:
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()
    text = re.sub(r"[^\w\s-]", "", text).strip().lower()
    return re.sub(r"\s+", "_", text)


def save_to_json(client_name, profile, articles, risk, breakdown, stats):
    slug     = slugify(client_name) or "unknown_client"
    today    = datetime.utcnow().strftime("%Y-%m-%d")
    out_dir  = DATA_DIR / slug
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{today}.json"

    existing_runs = []
    if out_path.exists():
        try:
            with open(out_path, "r", encoding="utf-8") as f:
                existing = json.load(f)
            existing_runs = existing.get("runs", [])
        except Exception:
            existing_runs = []

    existing_runs.append({
        "timestamp":      datetime.utcnow().isoformat(),
        "overall_risk":   risk["level"],
        "articles_added": len(articles),
        "breakdown":      breakdown,
    })

    payload = {
        "client_name": client_name,
        "client_slug": slug,
        "profile":     profile,
        "created_at":  datetime.utcnow().isoformat(),
        "runs":        existing_runs,
        "stats":       stats,
        "articles":    articles,
    }

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    print(f"[JSON] Overwritten → {out_path}  ({len(articles)} articles, "
          f"{len(existing_runs)} total runs today)")
    return str(out_path)


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 11 — DATABASE INTEGRATION HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def _db_row_to_article(row: dict) -> dict:
    """Convert a DB row to the article dict format the frontend expects."""
    article = {
        "title":        row.get("title", ""),
        "description":  row.get("description") or "",
        "source":       row.get("source_feed") or "",
        "publishedAt":  row.get("published_at") or "",
        "url":          row.get("url") or "#",
        "urlToImage":   "",
        "impact_level": row.get("impact_level") or "LOW",
        "_api":         "RSS",
        "_score":       row.get("keyword_score") or 0,
        "_feed_group":  row.get("feed_category") or "",
    }

    # Attach LLM classification if available and article was deemed relevant
    if row.get("llm_classified") and row.get("is_supply_chain_relevant"):
        article["llm_classification"] = {
            "disruption_type":     row.get("disruption_type"),
            "severity":            row.get("severity"),
            "affected_entities":   json.loads(row.get("affected_entities")   or "[]"),
            "affected_industries": json.loads(row.get("affected_industries") or "[]"),
            "affected_regions":    json.loads(row.get("affected_regions")    or "[]"),
            "summary":             row.get("llm_summary"),
        }
        # Promote impact_level if the LLM assessed higher severity
        llm_sev = row.get("severity")
        levels  = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]
        current = article["impact_level"]
        if llm_sev and llm_sev in levels and current in levels:
            if levels.index(llm_sev) > levels.index(current):
                article["impact_level"] = llm_sev

    return article


def _store_articles_batch(articles: list):
    """Persist a list of live-fetched articles in the DB (skips duplicates)."""
    stored = 0
    for article in articles:
        url = article.get("url", "")
        if not url or url == "#" or db.article_exists(url):
            continue

        text   = (article.get("title", "") + " " + article.get("description", "")).lower()
        gate_b = has_disruption_signal(text)

        db.insert_article({
            "id":             _article_id(article.get("title", ""), url),
            "title":          article.get("title", ""),
            "description":    article.get("description", ""),
            "url":            url,
            "source_feed":    article.get("source", ""),
            "feed_category":  article.get("_feed_group", ""),
            "published_at":   article.get("publishedAt", datetime.utcnow().isoformat()),
            "raw_text":       text,
            "gate_b_passed":  int(gate_b),
            "gate_c_passed":  1,
            "keyword_score":  article.get("_score", 0),
            "matched_keywords": json.dumps([]),
            "entity_name":    article.get("category", ""),
            "impact_level":   article.get("impact_level", "LOW"),
        })
        stored += 1
    print(f"[DB] Stored {stored} articles from live fetch")


def _filter_db_articles(cached_rows: list, entity_list: list) -> tuple[list, dict]:
    """
    Apply entity filtering against DB-cached articles.
    Returns (all_articles, breakdown) in the same shape as the live-fetch path.
    """
    entity_label_kws = {label: kws for label, kws, _ in entity_list}
    seen_ids         = set()
    all_articles     = []
    breakdown        = {}

    baseline_only = len(entity_list) == 1 and entity_list[0][2] == "baseline"

    for label, kws, etype in entity_list:
        new_for_label = []
        for row in cached_rows:
            article = _db_row_to_article(row)

            if is_positive_only(article):
                continue

            if etype == "baseline":
                passes = is_relevant_for_baseline(article, strict=not baseline_only)
            else:
                llm = article.get("llm_classification")
                if llm and llm.get("severity") not in (None, "NONE"):
                    # LLM classified this article — match against LLM-extracted fields
                    # rather than raw keyword Gate C. Catches cases like "Apple halts
                    # iPhone production" matching a Foxconn supplier profile even if
                    # "foxconn" doesn't appear literally in the article text.
                    llm_context = " ".join(
                        llm.get("affected_entities",   []) +
                        llm.get("affected_industries", []) +
                        llm.get("affected_regions",    [])
                    ).lower()
                    passes = article_matches_entity(
                        {"title": llm_context,
                         "description": article["title"] + " " + article["description"]},
                        kws
                    )
                else:
                    # Not yet classified — fall back to keyword Gate C
                    passes = is_relevant_for_entity(article, kws)

            if passes:
                aid = row["id"]
                if aid not in seen_ids:
                    seen_ids.add(aid)
                    article["category"] = _best_category(article, label, entity_label_kws)
                    all_articles.append(article)
                    new_for_label.append(article)

        breakdown[label] = len(new_for_label)
        status = f"✓ {len(new_for_label)} articles" if new_for_label else "— no disruption signals"
        print(f"  {label}: {status} (cache)")

    return all_articles, breakdown


def _live_fetch(entity_list: list) -> tuple[list, dict]:
    """
    Live RSS fetch (the original synchronous path).
    Returns (all_articles, breakdown).
    """
    entity_label_kws = {label: kws for label, kws, _ in entity_list}
    seen_ids         = set()
    all_articles     = []
    breakdown        = {}

    # When the user entered zero keywords the only entity is the baseline.
    # Loosen the baseline gate to ≥1 signal (instead of ≥2) so results aren't
    # doubly filtered against a small candidate pool.
    baseline_only = len(entity_list) == 1 and entity_list[0][2] == "baseline"

    for label, kws, etype in entity_list:
        max_r = MAX_PER_BASELINE if etype == "baseline" else MAX_PER_ENTITY
        raw   = fetch_rss_for_entity(kws, etype, max_results=max_r)

        if etype == "baseline":
            filtered = [a for a in raw
                        if is_relevant_for_baseline(a, strict=not baseline_only)
                        and not is_positive_only(a)]
        else:
            filtered = [a for a in raw
                        if is_relevant_for_entity(a, kws) and not is_positive_only(a)]

        rejected = len(raw) - len(filtered)
        if rejected:
            print(f"  [{label}] Rejected {rejected} articles (entity keyword not found)")

        new_for_label = []
        for a in filtered:
            aid = _article_id(a["title"], a.get("url", ""))
            if aid not in seen_ids:
                seen_ids.add(aid)
                a["category"] = _best_category(a, label, entity_label_kws)
                all_articles.append(a)
                new_for_label.append(a)

        breakdown[label] = len(new_for_label)
        status = f"✓ {len(new_for_label)} articles" if new_for_label else "— no disruption signals"
        print(f"  {label}: {status}")

    return all_articles, breakdown


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 12 — BACKGROUND WORKER
# ══════════════════════════════════════════════════════════════════════════════

def run_baseline_pipeline():
    """
    Periodic job (called by APScheduler every WORKER_INTERVAL_MINUTES).
    Fetches all baseline RSS feeds, stores gate-B-passed articles in SQLite,
    and runs a batch of LLM classifications on unprocessed articles.
    """
    print(f"[Worker] Baseline pipeline — {datetime.utcnow().isoformat()}")

    baseline_kws = {
        "supply chain", "disruption", "shortage", "logistics",
        "freight", "port", "shipping", "sanctions", "tariff",
        "semiconductor", "rare earth", "taiwan", "china", "korea",
        "shanghai", "busan", "india", "germany",
    }

    try:
        raw = fetch_rss_for_entity(baseline_kws, "baseline", max_results=200)
    except Exception as exc:
        print(f"[Worker] RSS fetch error: {exc}")
        return

    new_count = 0
    for article in raw:
        url = article.get("url", "")
        if not url or url == "#" or db.article_exists(url):
            continue

        text   = (article.get("title", "") + " " + article.get("description", "")).lower()
        gate_b = has_disruption_signal(text)

        db.insert_article({
            "id":             _article_id(article.get("title", ""), url),
            "title":          article.get("title", ""),
            "description":    article.get("description", ""),
            "url":            url,
            "source_feed":    article.get("source", ""),
            "feed_category":  article.get("_feed_group", ""),
            "published_at":   article.get("publishedAt", datetime.utcnow().isoformat()),
            "raw_text":       text,
            "gate_b_passed":  int(gate_b),
            "gate_c_passed":  0,
            "keyword_score":  article.get("_score", 0),
            "matched_keywords": json.dumps([]),
            "entity_name":    "baseline",
            "impact_level":   article.get("impact_level", "LOW"),
        })
        new_count += 1

    print(f"[Worker] Stored {new_count} new baseline articles (DB total: {db.article_count()})")
    _run_llm_batch()


def _run_llm_batch():
    """Classify unclassified gate-passed articles. Batch size scales with backend."""
    try:
        import llm as llm_module
    except ImportError:
        return

    if not llm_module.is_configured():
        return

    rate_limit   = float(os.getenv("LLM_RATE_LIMIT_SECONDS", "0"))
    # Ollama has no rate limit — process up to 50 per cycle; Gemini free tier: keep at 15
    batch_limit  = 15 if rate_limit > 0 else 50
    unclassified = db.get_unclassified(limit=batch_limit)
    classified   = 0

    for row in unclassified:
        try:
            result = llm_module.classify_article(row["title"], row.get("description") or "")
            db.mark_classified(row["id"], result)
            classified += 1
            if rate_limit > 0:
                time.sleep(rate_limit)
        except Exception as exc:
            print(f"[LLM] Failed for {row['id'][:8]}...: {exc}")

    if classified:
        print(f"[LLM] Classified {classified} articles")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 13 — FLASK ROUTES
# ══════════════════════════════════════════════════════════════════════════════

@app.route("/")
def index():
    return render_template("index.html")


def _build_entity_list(data: dict) -> tuple[list, list]:
    tier1     = data.get("tier1_suppliers", [])
    raw_mats  = data.get("raw_materials",   [])
    log_nodes = data.get("logistics_nodes", [])
    own_facs  = data.get("own_facilities",  [])

    entity_list = []
    skipped     = []

    def _add(label, etype, fields):
        kws = entity_keywords(etype, fields)
        if kws:
            entity_list.append((label, kws, etype))
        else:
            skipped.append(label)
            print(f"[Skip] {label} — insufficient signal")

    for i, s in enumerate(tier1):
        _add(f"Supplier: {_clean(s.get('name','')) or _clean(s.get('material','')) or f'#{i+1}'}",
             "supplier", s)
    for i, m in enumerate(raw_mats):
        _add(f"Material: {_clean(m.get('commodity','')) or f'#{i+1}'}",
             "material", m)
    for i, n in enumerate(log_nodes):
        _add(f"Logistics: {_clean(n.get('port','')) or _clean(n.get('carrier','')) or _clean(n.get('route','')) or f'#{i+1}'}",
             "logistics", n)
    for i, f in enumerate(own_facs):
        _add(f"Facility: {_clean(f.get('name','')) or _clean(f.get('location','')) or f'#{i+1}'}",
             "facility", f)

    baseline_kws = {
        "supply chain", "disruption", "shortage", "logistics",
        "freight", "port", "shipping", "sanctions", "tariff",
        "semiconductor", "rare earth", "taiwan", "china", "korea",
        "shanghai", "busan", "india", "germany",
    }
    entity_list.append(("Global Baseline", baseline_kws, "baseline"))
    return entity_list, skipped, tier1, raw_mats, log_nodes, own_facs


def _run_analysis(entity_list: list, force_live: bool = False) -> tuple[list, dict, bool]:
    """
    Core analysis: try DB cache first, fall back to live RSS fetch.
    Returns (all_articles, breakdown, served_from_cache).
    """
    served_from_cache = False

    if not force_live:
        cache_cutoff = (datetime.utcnow() - timedelta(hours=CACHE_MAX_AGE_HOURS)).isoformat()
        cached_rows  = db.get_recent_articles(cutoff=cache_cutoff, limit=500)
        if cached_rows:
            print(f"[Analyze] DB cache hit — {len(cached_rows)} articles")
            all_articles, breakdown = _filter_db_articles(cached_rows, entity_list)
            if all_articles:
                served_from_cache = True
                return all_articles, breakdown, served_from_cache

    # Live fetch (cold cache or force_live)
    print(f"[Analyze] {'Force refresh' if force_live else 'Cache miss'} — live RSS fetch")
    all_articles, breakdown = _live_fetch(entity_list)
    _store_articles_batch(all_articles)
    return all_articles, breakdown, served_from_cache


def _build_response(client_name, all_articles, breakdown, skipped,
                    tier1, raw_mats, log_nodes, own_facs,
                    served_from_cache, profile):
    impact_order = {"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2, "LOW": 3}
    all_articles.sort(key=lambda a: (
        impact_order.get(a.get("impact_level", "LOW"), 9),
        -(int(datetime.fromisoformat(
            a["publishedAt"].replace("Z", "+00:00")
        ).timestamp()) if a.get("publishedAt") else 0)
    ))

    final  = all_articles[:MAX_FINAL]
    risk   = compute_risk(final)
    levels = [a.get("impact_level") for a in final]

    stats = {
        "total_articles":        len(final),
        "critical_alerts":       levels.count("CRITICAL"),
        "high_alerts":           levels.count("HIGH"),
        "medium_alerts":         levels.count("MEDIUM"),
        "low_alerts":            levels.count("LOW"),
        "suppliers_count":       len(tier1),
        "materials_count":       len(raw_mats),
        "logistics_nodes_count": len(log_nodes),
        "facilities_count":      len(own_facs),
        "entities_scanned":      len(all_articles),
        "entities_skipped":      len(skipped),
        "served_from":           "cache" if served_from_cache else "live",
        "db_article_count":      db.article_count(),
    }

    saved_path = save_to_json(client_name, profile, final, risk, breakdown, stats)

    return jsonify({
        "status":             "success",
        "client_name":        client_name,
        "overall_risk":       risk["level"],
        "risk_color":         risk["color"],
        "risk_bg_light":      risk["bg"],
        "risk_message":       risk["message"],
        "news":               final,
        "query_breakdown":    breakdown,
        "saved_to":           saved_path,
        "analysis_timestamp": datetime.now().strftime("%B %d, %Y at %I:%M %p"),
        "stats":              stats,
        "skipped_entities":   skipped,
    })


@app.route("/analyze", methods=["POST"])
def analyze():
    """
    POST /analyze — returns risk-scored supply chain intelligence.

    Fast path (<100ms): if the DB has articles from the last CACHE_MAX_AGE_HOURS,
    they are filtered and returned immediately.

    Slow path (10-30s): if the cache is cold, live RSS feeds are scanned,
    results are stored in the DB, and returned.
    """
    try:
        data        = request.json
        client_name = data.get("client_name", "Unknown Client").strip()
        entity_list, skipped, tier1, raw_mats, log_nodes, own_facs = _build_entity_list(data)

        print(f"\n[Analyze] {client_name} — "
              f"{len(entity_list)} entities active, {len(skipped)} skipped")

        all_articles, breakdown, served_from_cache = _run_analysis(entity_list, force_live=False)
        profile = dict(tier1_suppliers=tier1, raw_materials=raw_mats,
                       logistics_nodes=log_nodes, own_facilities=own_facs)

        return _build_response(client_name, all_articles, breakdown, skipped,
                                tier1, raw_mats, log_nodes, own_facs,
                                served_from_cache, profile)

    except Exception as exc:
        import traceback
        traceback.print_exc()
        return jsonify({"status": "error", "message": str(exc)}), 500


@app.route("/analyze/refresh", methods=["POST"])
def analyze_refresh():
    """
    POST /analyze/refresh — forces a live RSS fetch for the given profile,
    bypassing the DB cache. Use when you need fresh data immediately.
    """
    try:
        data        = request.json
        client_name = data.get("client_name", "Unknown Client").strip()
        entity_list, skipped, tier1, raw_mats, log_nodes, own_facs = _build_entity_list(data)

        print(f"\n[Refresh] {client_name} — forced live fetch")

        all_articles, breakdown, served_from_cache = _run_analysis(entity_list, force_live=True)
        profile = dict(tier1_suppliers=tier1, raw_materials=raw_mats,
                       logistics_nodes=log_nodes, own_facilities=own_facs)

        return _build_response(client_name, all_articles, breakdown, skipped,
                                tier1, raw_mats, log_nodes, own_facs,
                                served_from_cache, profile)

    except Exception as exc:
        import traceback
        traceback.print_exc()
        return jsonify({"status": "error", "message": str(exc)}), 500


@app.route("/status")
def status():
    """Health/status endpoint — shows DB stats and scheduler state."""
    return jsonify({
        "status":           "ok",
        "db_article_count": db.article_count(),
        "db_path":          str(db.DB_PATH),
        "scheduler":        "running" if _scheduler and _scheduler.running else "not started",
        "llm_backend":      os.getenv("LLM_BACKEND", "gemini"),
        "llm_configured":   _llm_configured(),
    })


def _llm_configured() -> bool:
    try:
        import llm as llm_module
        return llm_module.is_configured()
    except ImportError:
        return False


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 14 — BACKGROUND SCHEDULER STARTUP
# ══════════════════════════════════════════════════════════════════════════════

_scheduler = None

try:
    from apscheduler.schedulers.background import BackgroundScheduler

    # Don't start a second scheduler when Flask debug mode launches the reloader
    if not (app.debug and os.environ.get("WERKZEUG_RUN_MAIN") != "true"):
        _interval  = int(os.getenv("WORKER_INTERVAL_MINUTES", "30"))
        _scheduler = BackgroundScheduler(daemon=True)
        _scheduler.add_job(
            run_baseline_pipeline,
            "interval",
            minutes=_interval,
            id="baseline_pipeline",
            replace_existing=True,
        )
        _scheduler.start()
        print(f"[Scheduler] Background pipeline started - every {_interval} min")

except ImportError:
    print("[Scheduler] apscheduler not installed — background worker disabled. "
          "Run: pip install apscheduler")


if __name__ == "__main__":
    port  = int(os.getenv("PORT", 5000))
    debug = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    app.run(debug=debug, host="0.0.0.0", port=port)
