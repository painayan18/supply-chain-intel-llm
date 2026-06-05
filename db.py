"""
db.py — SQLite helpers for the Supply Chain Risk Intelligence Dashboard.
"""

import sqlite3
import json
import os
from pathlib import Path
from contextlib import contextmanager

DB_PATH = Path(os.getenv("DB_PATH", "data/articles.db"))
_SCHEMA = Path(__file__).parent / "schema.sql"


def init_db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with _conn() as c:
        c.executescript(_SCHEMA.read_text(encoding="utf-8"))
    print(f"[DB] Initialised -> {DB_PATH}")


@contextmanager
def _conn():
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")   # concurrent reads while writing
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ── Writes ────────────────────────────────────────────────────────────────────

def article_exists(url: str) -> bool:
    with _conn() as c:
        return c.execute("SELECT 1 FROM articles WHERE url=?", (url,)).fetchone() is not None


def insert_article(record: dict):
    with _conn() as c:
        c.execute("""
            INSERT OR IGNORE INTO articles (
                id, title, description, url, source_feed, feed_category,
                published_at, raw_text,
                gate_b_passed, gate_c_passed, keyword_score, matched_keywords,
                entity_name, impact_level
            ) VALUES (
                :id, :title, :description, :url, :source_feed, :feed_category,
                :published_at, :raw_text,
                :gate_b_passed, :gate_c_passed, :keyword_score, :matched_keywords,
                :entity_name, :impact_level
            )
        """, record)


def mark_classified(article_id: str, result: dict):
    with _conn() as c:
        c.execute("""
            UPDATE articles SET
                llm_classified           = 1,
                is_supply_chain_relevant = :relevant,
                disruption_type          = :dtype,
                severity                 = :severity,
                affected_entities        = :entities,
                affected_industries      = :industries,
                affected_regions         = :regions,
                llm_summary              = :summary,
                llm_raw_response         = :raw
            WHERE id = :id
        """, {
            "id":         article_id,
            "relevant":   int(bool(result.get("is_supply_chain_relevant"))),
            "dtype":      result.get("disruption_type"),
            "severity":   result.get("severity"),
            "entities":   json.dumps(result.get("affected_entities",  [])),
            "industries": json.dumps(result.get("affected_industries", [])),
            "regions":    json.dumps(result.get("affected_regions",   [])),
            "summary":    result.get("summary"),
            "raw":        json.dumps(result),
        })


# ── Reads ─────────────────────────────────────────────────────────────────────

def get_recent_articles(cutoff: str, limit: int = 1000) -> list[dict]:
    """Return gate-passed articles published after `cutoff` (ISO datetime string)."""
    with _conn() as c:
        rows = c.execute("""
            SELECT * FROM articles
            WHERE published_at >= ?
              AND (gate_b_passed = 1 OR gate_c_passed = 1)
            ORDER BY published_at DESC
            LIMIT ?
        """, (cutoff, limit)).fetchall()
    return [dict(r) for r in rows]


def get_unclassified(limit: int = 20) -> list[dict]:
    """Return gate-passed articles that have not yet been sent to the LLM."""
    with _conn() as c:
        rows = c.execute("""
            SELECT * FROM articles
            WHERE llm_classified = 0
              AND (gate_b_passed = 1 OR gate_c_passed = 1)
            ORDER BY published_at DESC
            LIMIT ?
        """, (limit,)).fetchall()
    return [dict(r) for r in rows]


def article_count() -> int:
    with _conn() as c:
        return c.execute("SELECT COUNT(*) FROM articles").fetchone()[0]
