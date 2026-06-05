-- schema.sql — Supply Chain Risk Intelligence Dashboard
-- Run once at startup via db.init_db()

CREATE TABLE IF NOT EXISTS articles (
    id               TEXT PRIMARY KEY,       -- MD5(title+url)
    title            TEXT NOT NULL,
    description      TEXT,
    url              TEXT UNIQUE,
    source_feed      TEXT,                   -- RSS feed title
    feed_category    TEXT,                   -- logistics/geopolitics/commodities/etc.
    published_at     DATETIME,
    fetched_at       DATETIME DEFAULT (datetime('now')),
    raw_text         TEXT,                   -- lowercased title+description

    -- Gate results (existing keyword logic)
    gate_b_passed    INTEGER DEFAULT 0,      -- 1 = disruption signal present
    gate_c_passed    INTEGER DEFAULT 0,      -- 1 = entity keyword matched
    keyword_score    REAL    DEFAULT 0,
    matched_keywords TEXT,                   -- JSON array

    -- LLM classification (nullable until classified)
    llm_classified          INTEGER DEFAULT 0,
    is_supply_chain_relevant INTEGER,
    disruption_type         TEXT,            -- tariff/natural_disaster/strike/shortage/…
    severity                TEXT,            -- CRITICAL/HIGH/MEDIUM/LOW/NONE
    affected_entities       TEXT,            -- JSON array
    affected_industries     TEXT,            -- JSON array
    affected_regions        TEXT,            -- JSON array
    llm_summary             TEXT,            -- one-sentence impact summary
    llm_raw_response        TEXT,            -- full JSON for debugging

    -- Deduplication
    dedup_cluster_id TEXT,                   -- articles about same event share this

    -- Entity context
    entity_name  TEXT,                       -- which entity label this was stored under
    impact_level TEXT                        -- CRITICAL/HIGH/MEDIUM/LOW
);

CREATE INDEX IF NOT EXISTS idx_articles_published ON articles(published_at DESC);
CREATE INDEX IF NOT EXISTS idx_articles_gate_b    ON articles(gate_b_passed);
CREATE INDEX IF NOT EXISTS idx_articles_llm       ON articles(llm_classified);
CREATE INDEX IF NOT EXISTS idx_articles_entity    ON articles(entity_name);
