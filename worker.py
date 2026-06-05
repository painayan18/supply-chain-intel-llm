"""
worker.py — Standalone pipeline runner.

Can be executed directly for a one-shot manual run:
    python worker.py

APScheduler in app.py calls run_pipeline() on a configurable interval.
Uses lazy imports of app-level functions to avoid circular import issues
at module load time.
"""

import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def run_pipeline():
    """
    Full pipeline:
      1. Fetch RSS for the global baseline keyword set
      2. Run Gate B (disruption signal check)
      3. Store new gate-passed articles in SQLite
      4. Send unclassified articles to the LLM (rate-limited)

    This function is safe to call from APScheduler or CLI.
    Lazy imports prevent circular dependency when app.py imports this module.
    """
    # Lazy imports — app.py is fully loaded by the time this runs
    from app import (
        fetch_rss_for_entity,
        has_disruption_signal,
        _article_id,
    )
    import db
    import llm as llm_module
    import json
    import os
    import time
    from datetime import datetime

    logger.info("Pipeline run started")

    baseline_kws = {
        "supply chain", "disruption", "shortage", "logistics",
        "freight", "port", "shipping", "sanctions", "tariff",
        "semiconductor", "rare earth", "taiwan", "china", "korea",
        "shanghai", "busan", "india", "germany",
    }

    try:
        raw = fetch_rss_for_entity(baseline_kws, "baseline", max_results=200)
    except Exception as exc:
        logger.error(f"RSS fetch failed: {exc}")
        return

    new_count = 0
    for article in raw:
        url = article.get("url", "")
        if not url or url == "#":
            continue
        if db.article_exists(url):
            continue

        text = (article.get("title", "") + " " + article.get("description", "")).lower()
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

    logger.info(f"Stored {new_count} new articles")

    # LLM classification batch
    if not llm_module.is_configured():
        logger.info("LLM not configured (no API key) — skipping classification")
        return

    rate_limit   = float(os.getenv("LLM_RATE_LIMIT_SECONDS", "0"))
    batch_limit  = 15 if rate_limit > 0 else 50
    unclassified = db.get_unclassified(limit=batch_limit)
    classified = 0

    for row in unclassified:
        try:
            result = llm_module.classify_article(row["title"], row.get("description") or "")
            db.mark_classified(row["id"], result)
            classified += 1
            if rate_limit > 0:
                time.sleep(rate_limit)
        except Exception as exc:
            logger.warning(f"LLM failed for {row['id'][:8]}…: {exc}")

    if classified:
        logger.info(f"Classified {classified} articles via LLM")

    logger.info("Pipeline run complete")


if __name__ == "__main__":
    run_pipeline()
