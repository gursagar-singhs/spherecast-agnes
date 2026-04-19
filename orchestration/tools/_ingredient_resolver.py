"""
Shared ingredient-name resolver used by the deterministic tools.

Design goals
------------
- Replace the brittle ``LOWER(Name) = LOWER(?)`` exact match in
  supplier_alternatives, substitution_walker, and bom_impact with a staged
  resolver: exact → curated synonym → fuzzy (canonical names only).
- Do NOT pull from ``SKU_To_Canonical.ExtractedName`` for the fuzzy cache;
  that table contains upstream mapping errors (e.g. "vitamin d3 cholecalciferol"
  rows pointing at canonical Id=10 "Vitamin C"). Matching against it would
  amplify those errors into every downstream query.
- Return a structured result; never raise. Tools decide how to handle a
  low-confidence or failed resolution.

Return shape
------------
    {
        "canonical_id": int | None,
        "canonical_name": str | None,
        "match_method": "exact" | "synonym" | "fuzzy" | "unresolved",
        "confidence": float,         # 0.0–1.0
        "resolution_failed": bool,   # True when canonical_id is None
        "query": str,                # what the caller asked for
    }
"""
from __future__ import annotations

import logging
import sqlite3
from pathlib import Path
from typing import Optional

logger = logging.getLogger("agnes.ingredient_resolver")

# rapidfuzz is a required dep in requirements.txt.
try:
    from rapidfuzz import fuzz, process as fuzz_process
    _HAS_RAPIDFUZZ = True
except ImportError:  # pragma: no cover — defensive only
    _HAS_RAPIDFUZZ = False

# Curated common-name → canonical-name synonyms.
#
# Target values MUST match a real Ingredient_Canonical.Name in the shipped
# db_enriched.sqlite (case-insensitive). Keep this list short and curated;
# for broader coverage let the fuzzy fallback do the work.
_SYNONYMS: dict[str, str] = {
    # Vitamins — the DB stores e.g. "Vitamin D" / "Vitamin C" not the INCI names.
    "vitamin c": "Vitamin C",
    "ascorbic acid": "Vitamin C",
    "l-ascorbic acid": "Vitamin C",
    "vitamin d": "Vitamin D",
    "vitamin d3": "Vitamin D",
    "cholecalciferol": "Vitamin D",
    "vitamin d2": "Vitamin D",
    "ergocalciferol": "Vitamin D",
    "vitamin b12": "vitamin B12",
    "cyanocobalamin": "vitamin B12",
    "methylcobalamin": "vitamin B12",
    "vitamin b6": "Vitamin B6",
    "pyridoxine": "Vitamin B6",
    "vitamin e": "VITAMIN E",
    "vitamin k": "VITAMIN K",
    "vitamin k1": "VITAMIN K1",
    "vitamin k2": "Vitamin K2",
    # Excipients
    "mcc": "Cellulose",
    "microcrystalline cellulose": "Cellulose",
    "cellulose": "Cellulose",
    "silica": "SILICON DIOXIDE",
    "silicon dioxide": "SILICON DIOXIDE",
    "magnesium stearate": "MAGNESIUM STEARATE",
    "mag stearate": "MAGNESIUM STEARATE",
    "veg mag stearate": "Vegetable Magnesium Stearate",
    "vegetable magnesium stearate": "Vegetable Magnesium Stearate",
    "stearic acid": "stearic acid",
}

_FUZZY_ACCEPT = 85      # score floor for automatic acceptance (0–100)
_FUZZY_MAX_CONF = 0.85  # cap on reported confidence for fuzzy matches


def _normalize(s: str) -> str:
    return (s or "").strip().lower()


def _load_canonicals(db_path: Path) -> list[tuple[int, str]]:
    """Return [(Id, Name)] for every canonical ingredient.

    Deliberately does NOT union SKU_To_Canonical.ExtractedName — that
    column contains upstream mapping drift that would poison the fuzzy
    index.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute("SELECT Id, Name FROM Ingredient_Canonical").fetchall()
    finally:
        conn.close()
    return rows


def _unresolved(query: str) -> dict:
    return {
        "canonical_id": None,
        "canonical_name": None,
        "match_method": "unresolved",
        "confidence": 0.0,
        "resolution_failed": True,
        "query": query,
    }


def resolve(ingredient_name: str, db_path: Path) -> dict:
    """Resolve a free-form ingredient name to a canonical row.

    Never raises. Callers should check ``resolution_failed`` and either
    short-circuit (return empty payload so ``when:`` gates skip downstream
    nodes) or surface the failure in their output.
    """
    if not ingredient_name or not ingredient_name.strip():
        return _unresolved(ingredient_name or "")

    query = ingredient_name.strip()
    q_norm = _normalize(query)

    try:
        canonicals = _load_canonicals(db_path)
    except sqlite3.Error as exc:
        logger.warning("ingredient resolver: canonical load failed: %s", exc)
        return _unresolved(query)

    if not canonicals:
        return _unresolved(query)

    # Build lookup structures once
    by_lower_name = {_normalize(name): (cid, name) for cid, name in canonicals}
    names = [name for _, name in canonicals]

    # 1. Exact (case-insensitive) match
    if q_norm in by_lower_name:
        cid, name = by_lower_name[q_norm]
        return {
            "canonical_id": cid,
            "canonical_name": name,
            "match_method": "exact",
            "confidence": 1.0,
            "resolution_failed": False,
            "query": query,
        }

    # 2. Curated synonym map — exact hit on the synonym target
    syn_target = _SYNONYMS.get(q_norm)
    if syn_target:
        syn_norm = _normalize(syn_target)
        if syn_norm in by_lower_name:
            cid, name = by_lower_name[syn_norm]
            return {
                "canonical_id": cid,
                "canonical_name": name,
                "match_method": "synonym",
                "confidence": 0.95,
                "resolution_failed": False,
                "query": query,
            }

    # 3. RapidFuzz against canonical names only.
    # Try both the original query and the synonym target (if any); take the
    # better score. This handles cases where the synonym target itself is not
    # a literal canonical Name (e.g. "cholecalciferol" → "Vitamin D" via
    # token-set-ratio; "microcrystalline cellulose" → "Cellulose").
    if not _HAS_RAPIDFUZZ:
        logger.warning("ingredient resolver: rapidfuzz unavailable, skipping fuzzy match")
        return _unresolved(query)

    candidates_to_try: list[str] = [query]
    if syn_target and syn_target.lower() != q_norm:
        candidates_to_try.append(syn_target)

    best_match: tuple[str, float] | None = None  # (matched_name, raw_score)
    for cand in candidates_to_try:
        hit = fuzz_process.extractOne(cand, names, scorer=fuzz.token_set_ratio)
        if hit is None:
            continue
        matched_name, raw_score, _ = hit
        if best_match is None or raw_score > best_match[1]:
            best_match = (matched_name, raw_score)

    if best_match is None or best_match[1] < _FUZZY_ACCEPT:
        return _unresolved(query)

    matched_name, raw_score = best_match
    cid = next((c for c, n in canonicals if n == matched_name), None)
    if cid is None:
        return _unresolved(query)

    confidence = min(raw_score / 100.0 * _FUZZY_MAX_CONF, _FUZZY_MAX_CONF)
    # Synonym-assisted fuzzy gets a clearer label
    method = "synonym+fuzzy" if syn_target else "fuzzy"
    return {
        "canonical_id": cid,
        "canonical_name": matched_name,
        "match_method": method,
        "confidence": round(confidence, 4),
        "resolution_failed": False,
        "query": query,
    }
