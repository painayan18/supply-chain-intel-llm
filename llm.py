"""
llm.py — LLM abstraction layer for article classification.

Supports two backends, switchable via the LLM_BACKEND env var:
  - "gemini"  → Gemini Flash (free tier: 15 RPM)
  - "ollama"  → local Ollama instance

To swap from Gemini to Ollama:
    LLM_BACKEND=ollama
    OLLAMA_MODEL=llama3.1:8b
No code changes needed.
"""

import os
import json
import requests

# ── Configuration ─────────────────────────────────────────────────────────────
LLM_BACKEND     = os.getenv("LLM_BACKEND",      "gemini")
GEMINI_API_KEY  = os.getenv("GEMINI_API_KEY",   "")
GEMINI_MODEL    = "gemini-2.0-flash"
OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL",  "http://localhost:11434")
OLLAMA_MODEL    = os.getenv("OLLAMA_MODEL",     "llama3.1:8b")


# ── Public interface ──────────────────────────────────────────────────────────

def classify_article(title: str, description: str) -> dict:
    """
    Send article to configured LLM backend and return structured classification.

    Returns a dict with keys:
        is_supply_chain_relevant, disruption_type, severity,
        affected_entities, affected_industries, affected_regions, summary
    """
    if not title and not description:
        return _empty_result()

    if LLM_BACKEND == "gemini":
        return _classify_gemini(title, description)
    elif LLM_BACKEND == "ollama":
        return _classify_ollama(title, description)
    else:
        raise ValueError(f"Unknown LLM_BACKEND: {LLM_BACKEND!r}. Set to 'gemini' or 'ollama'.")


def is_configured() -> bool:
    """Return True if the current backend has the credentials it needs."""
    if LLM_BACKEND == "gemini":
        return bool(GEMINI_API_KEY and GEMINI_API_KEY != "your_key_here")
    if LLM_BACKEND == "ollama":
        return True  # Ollama needs no API key
    return False


# ── Prompt ────────────────────────────────────────────────────────────────────

def _build_prompt(title: str, description: str) -> str:
    return f"""You are a supply chain risk analyst. Analyze this news article and respond ONLY with a JSON object, no other text.

Article title: {title}
Article text: {description}

Respond with this exact JSON structure:
{{
  "is_supply_chain_relevant": true/false,
  "disruption_type": "one of: tariff, sanction, natural_disaster, strike, shortage, port_closure, conflict, regulatory, cyber, pandemic, infrastructure_failure, financial, other, none",
  "severity": "one of: CRITICAL, HIGH, MEDIUM, LOW, NONE",
  "affected_entities": ["list of specific company or facility names mentioned"],
  "affected_industries": ["list of industries: semiconductor, automotive, steel, energy, pharma, logistics, agriculture, construction, electronics, chemicals"],
  "affected_regions": ["list of countries or regions affected"],
  "summary": "One sentence summarizing the supply chain impact"
}}

Rules:
- Only include industries explicitly mentioned or directly implied by the article.
- Only list entities (companies, ports, facilities) actually named in the article.
- If not supply-chain relevant: set is_supply_chain_relevant=false, severity=NONE, leave arrays empty, summary="Not supply chain relevant."
- Severity guide: CRITICAL=operations halted; HIGH=significant active disruption; MEDIUM=risk/warning; LOW=minor/indirect."""


# ── Gemini backend ────────────────────────────────────────────────────────────

def _classify_gemini(title: str, description: str) -> dict:
    if not GEMINI_API_KEY or GEMINI_API_KEY == "your_key_here":
        raise RuntimeError("GEMINI_API_KEY not set. Add it to .env or set LLM_BACKEND=ollama.")

    url = (f"https://generativelanguage.googleapis.com/v1beta/models/"
           f"{GEMINI_MODEL}:generateContent?key={GEMINI_API_KEY}")
    payload = {
        "contents": [{"parts": [{"text": _build_prompt(title, description)}]}],
        "generationConfig": {
            "temperature": 0.1,
            "responseMimeType": "application/json",
        },
    }
    resp = requests.post(url, json=payload, timeout=30)
    resp.raise_for_status()
    text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
    return _safe_parse(text)


# ── Ollama backend ────────────────────────────────────────────────────────────

def _classify_ollama(title: str, description: str) -> dict:
    url = f"{OLLAMA_BASE_URL}/api/generate"
    payload = {
        "model":  OLLAMA_MODEL,
        "prompt": _build_prompt(title, description),
        "stream": False,
        "format": "json",
    }
    resp = requests.post(url, json=payload, timeout=120)
    resp.raise_for_status()
    text = resp.json()["response"]
    return _safe_parse(text)


# ── Helpers ───────────────────────────────────────────────────────────────────

def _safe_parse(text: str) -> dict:
    try:
        result = json.loads(text)
        return _validate(result)
    except (json.JSONDecodeError, KeyError, TypeError) as e:
        raise ValueError(f"LLM returned unparseable JSON: {e}\nRaw: {text[:300]}")


def _validate(result: dict) -> dict:
    valid_severities = {"CRITICAL", "HIGH", "MEDIUM", "LOW", "NONE"}
    if result.get("severity") not in valid_severities:
        result["severity"] = "LOW"
    for key in ("affected_entities", "affected_industries", "affected_regions"):
        if not isinstance(result.get(key), list):
            result[key] = []
    if "is_supply_chain_relevant" not in result:
        result["is_supply_chain_relevant"] = False
    if "summary" not in result:
        result["summary"] = ""
    return result


def _empty_result() -> dict:
    return {
        "is_supply_chain_relevant": False,
        "disruption_type": "none",
        "severity": "NONE",
        "affected_entities": [],
        "affected_industries": [],
        "affected_regions": [],
        "summary": "",
    }
