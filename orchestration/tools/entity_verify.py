"""
Deterministic tool: verify supplier legal entities via the GLEIF public API
(https://api.gleif.org, free, no API key).

Inputs (from upstream nodes via ctx.node_outputs):
  - find-alternatives.alternatives  (list of dicts with SupplierId + supplier_name)
  - web-research.discovered_suppliers (list of dicts with supplier_name + country)

For each candidate supplier:
  1. If we have a SupplierId → check Supplier_Master cache. If Vetted=1 and row
     is fresher than CACHE_TTL_DAYS, reuse the cached LEI/DUNS.
  2. Otherwise query GLEIF for the legal name. If a match is found, record the
     LEI, legal-name, country, and GLEIF registration status.
  3. When SupplierId is known, upsert the result into Supplier_Master so
     subsequent runs skip the network round-trip.

Output (consumed by ProposalWriter via ctx.node_outputs):
  {
    "verified_suppliers": [
      {
        "supplier_id": 54, "supplier_name": "Sinofi Ingredients",
        "vetted": 1, "vetted_source": "gleif",
        "lei": "5493001KJTIIGC8Y1R12",
        "legal_name": "SINOFI INGREDIENTS, LLC",
        "country_verified": "US",
        "gleif_status": "ISSUED",
        "cached": false,
      },
      ...
    ],
    "vetted_count": 3, "lookup_count": 5,
    "cache_hits": 1, "gleif_hits": 3, "gleif_misses": 2,
    "errors": [],
  }
"""
from __future__ import annotations

import logging
import sqlite3
from datetime import datetime, timedelta

import httpx

from orchestration.api.agnes_context import AgnesContext

log = logging.getLogger(__name__)

GLEIF_ENDPOINT = "https://api.gleif.org/api/v1/lei-records"
GLEIF_TIMEOUT_S = 3.0
MAX_LOOKUPS = 5                   # cap to stay well under TOOL_TIMEOUT_S=60
CACHE_TTL_DAYS = 30               # re-verify monthly
VETTED_SOURCE = "gleif"

# Common legal suffixes GLEIF prefers to see stripped/normalized
_LEGAL_SUFFIXES = [
    ", llc", " llc", ", inc.", ", inc", " inc.", " inc",
    ", ltd.", ", ltd", " ltd.", " ltd",
    " co., ltd.", " co. ltd.", " co ltd",
    " corporation", " corp.", " corp",
    " gmbh", " s.a.", " sa", " ag", " pvt. ltd.", " pvt ltd",
]


def _normalize_name(name: str) -> str:
    n = (name or "").strip()
    low = n.lower()
    for suf in _LEGAL_SUFFIXES:
        if low.endswith(suf):
            n = n[: -len(suf)].rstrip(", ").strip()
            break
    return n


def _collect_candidates(ctx: AgnesContext) -> list[dict]:
    """Dedupe upstream supplier references by (supplier_id, supplier_name)."""
    seen: dict[tuple[int | None, str], dict] = {}

    alts = ctx.get("find-alternatives", {}).get("alternatives") or []
    for a in alts:
        sid = a.get("SupplierId")
        name = a.get("supplier_name") or a.get("Name")
        if not name:
            continue
        country = a.get("Country_Origin")
        key = (sid, name.lower())
        if key not in seen:
            seen[key] = {
                "supplier_id": sid,
                "supplier_name": name,
                "country_hint": country,
                "origin": "find-alternatives",
            }

    discovered = ctx.get("web-research", {}).get("discovered_suppliers") or []
    for d in discovered:
        name = d.get("supplier_name")
        if not name:
            continue
        key = (None, name.lower())
        if key not in seen:
            seen[key] = {
                "supplier_id": None,
                "supplier_name": name,
                "country_hint": d.get("country"),
                "origin": "web-research",
            }

    return list(seen.values())[:MAX_LOOKUPS]


def _cache_lookup(conn: sqlite3.Connection, supplier_id: int) -> dict | None:
    row = conn.execute(
        """SELECT DUNS, LEI, OpenCorporatesId, Country_Verified,
                  Vetted, Vetted_Source, Vetted_At, Notes
             FROM Supplier_Master
            WHERE SupplierId = ?""",
        (supplier_id,),
    ).fetchone()
    if not row:
        return None
    cols = ("DUNS", "LEI", "OpenCorporatesId", "Country_Verified",
            "Vetted", "Vetted_Source", "Vetted_At", "Notes")
    rec = dict(zip(cols, row))
    if not rec.get("Vetted") or not rec.get("Vetted_At"):
        return None
    try:
        vetted_at = datetime.fromisoformat(rec["Vetted_At"].replace("Z", "+00:00"))
    except Exception:
        return None
    if datetime.utcnow() - vetted_at.replace(tzinfo=None) > timedelta(days=CACHE_TTL_DAYS):
        return None
    return rec


def _cache_upsert(
    conn: sqlite3.Connection,
    supplier_id: int,
    lei: str | None,
    country: str | None,
    legal_name: str | None,
    gleif_status: str | None,
    vetted: int,
) -> None:
    now = datetime.utcnow().isoformat(timespec="seconds")
    notes = (
        f"GLEIF legal_name={legal_name!r}, status={gleif_status}"
        if legal_name
        else "GLEIF no match"
    )
    conn.execute(
        """INSERT INTO Supplier_Master
              (SupplierId, DUNS, LEI, OpenCorporatesId, Country_Verified,
               Vetted, Vetted_Source, Vetted_At, Notes)
           VALUES (?, NULL, ?, NULL, ?, ?, ?, ?, ?)
           ON CONFLICT(SupplierId) DO UPDATE SET
              LEI              = excluded.LEI,
              Country_Verified = excluded.Country_Verified,
              Vetted           = excluded.Vetted,
              Vetted_Source    = excluded.Vetted_Source,
              Vetted_At        = excluded.Vetted_At,
              Notes            = excluded.Notes""",
        (supplier_id, lei, country, vetted, VETTED_SOURCE, now, notes),
    )
    conn.commit()


def _gleif_lookup(client: httpx.Client, name: str, country_hint: str | None) -> dict:
    """Query GLEIF for one legal name. Returns:
       {lei, legal_name, country, status, matched} or {matched: False, error?}"""
    query = _normalize_name(name)
    if not query:
        return {"matched": False, "error": "empty_name_after_normalization"}

    params = {
        "filter[entity.legalName]": query,
        "page[size]": 3,
    }
    try:
        r = client.get(GLEIF_ENDPOINT, params=params, timeout=GLEIF_TIMEOUT_S)
        r.raise_for_status()
        data = r.json().get("data") or []
    except Exception as exc:  # network, timeout, json
        return {"matched": False, "error": f"{type(exc).__name__}: {exc}"}

    if not data:
        return {"matched": False}

    # Prefer a record whose country matches the hint, else take the first.
    chosen = data[0]
    if country_hint:
        want = country_hint.strip().lower()[:2]
        for rec in data:
            legal_addr = (
                rec.get("attributes", {})
                .get("entity", {})
                .get("legalAddress", {})
            )
            if (legal_addr.get("country") or "").lower() == want:
                chosen = rec
                break

    attrs = chosen.get("attributes", {}) or {}
    entity = attrs.get("entity", {}) or {}
    legal_name_obj = entity.get("legalName") or {}
    legal_addr = entity.get("legalAddress", {}) or {}
    registration = attrs.get("registration", {}) or {}

    return {
        "matched": True,
        "lei": chosen.get("id"),
        "legal_name": legal_name_obj.get("name") if isinstance(legal_name_obj, dict) else legal_name_obj,
        "country": legal_addr.get("country"),
        "status": registration.get("status"),
    }


def run(ctx: AgnesContext) -> dict:
    candidates = _collect_candidates(ctx)
    if not candidates:
        return {
            "verified_suppliers": [],
            "vetted_count": 0,
            "lookup_count": 0,
            "cache_hits": 0,
            "gleif_hits": 0,
            "gleif_misses": 0,
            "errors": [],
            "skipped": "no upstream suppliers to verify",
        }

    conn = sqlite3.connect(str(ctx.enriched_db_path))
    verified: list[dict] = []
    errors: list[str] = []
    cache_hits = 0
    gleif_hits = 0
    gleif_misses = 0

    # Single client for connection reuse
    with httpx.Client(
        headers={"Accept": "application/vnd.api+json"},
        follow_redirects=True,
    ) as client:
        for cand in candidates:
            sid = cand["supplier_id"]
            name = cand["supplier_name"]
            country_hint = cand["country_hint"]

            record: dict = {
                "supplier_id": sid,
                "supplier_name": name,
                "vetted": 0,
                "vetted_source": None,
                "lei": None,
                "legal_name": None,
                "country_verified": None,
                "gleif_status": None,
                "cached": False,
                "origin": cand["origin"],
            }

            # 1) cache
            cached = None
            if sid is not None:
                try:
                    cached = _cache_lookup(conn, sid)
                except Exception as exc:
                    errors.append(f"cache_lookup({sid}): {type(exc).__name__}: {exc}")

            if cached:
                record.update(
                    vetted=cached.get("Vetted") or 0,
                    vetted_source=cached.get("Vetted_Source"),
                    lei=cached.get("LEI"),
                    country_verified=cached.get("Country_Verified"),
                    gleif_status=cached.get("Notes"),
                    cached=True,
                )
                verified.append(record)
                cache_hits += 1
                continue

            # 2) GLEIF
            result = _gleif_lookup(client, name, country_hint)
            if result.get("error"):
                errors.append(f"{name}: {result['error']}")
                gleif_misses += 1
                verified.append(record)
                continue

            if result.get("matched"):
                record.update(
                    vetted=1,
                    vetted_source=VETTED_SOURCE,
                    lei=result.get("lei"),
                    legal_name=result.get("legal_name"),
                    country_verified=result.get("country"),
                    gleif_status=result.get("status"),
                )
                gleif_hits += 1
            else:
                gleif_misses += 1

            # 3) cache write-back (only when we have a supplier_id)
            if sid is not None:
                try:
                    _cache_upsert(
                        conn,
                        supplier_id=sid,
                        lei=record["lei"],
                        country=record["country_verified"],
                        legal_name=record["legal_name"],
                        gleif_status=record["gleif_status"],
                        vetted=record["vetted"],
                    )
                except Exception as exc:
                    errors.append(f"cache_upsert({sid}): {type(exc).__name__}: {exc}")

            verified.append(record)

    conn.close()

    vetted_count = sum(1 for v in verified if v["vetted"])
    return {
        "verified_suppliers": verified,
        "vetted_count": vetted_count,
        "lookup_count": len(verified),
        "cache_hits": cache_hits,
        "gleif_hits": gleif_hits,
        "gleif_misses": gleif_misses,
        "errors": errors,
        "summary": (
            f"GLEIF check: {vetted_count}/{len(verified)} suppliers vetted "
            f"(cache hits: {cache_hits}, live hits: {gleif_hits}, "
            f"misses: {gleif_misses})."
        ),
    }
