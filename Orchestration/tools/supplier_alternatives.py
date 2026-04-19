"""
Deterministic tool: find ranked alternative suppliers for a given canonical ingredient.
Reads from db_enriched.sqlite Supplier_Commercial and Ingredient_Canonical.
Uses the shared ingredient resolver (exact → curated synonym → fuzzy) so common
common-name variants (Vitamin D3 vs cholecalciferol, MCC vs microcrystalline
cellulose, etc.) resolve to the right canonical row.
"""
import sqlite3

from orchestration.api.agnes_context import AgnesContext
from orchestration.tools._ingredient_resolver import resolve


def run(ctx: AgnesContext) -> dict:
    payload = ctx.trigger_payload
    ingredient_name: str = payload.get("ingredient_name", "")
    exclude_supplier_id: int | None = payload.get("exclude_supplier_id")

    resolution = resolve(ingredient_name, ctx.enriched_db_path)

    if resolution["resolution_failed"]:
        return {
            "alternatives": [],
            "count": 0,
            "ingredient_name": ingredient_name,
            "canonical_id": None,
            "resolution": resolution,
            "error": (
                f"Could not resolve ingredient {ingredient_name!r} to a "
                "canonical row (no exact, synonym, or fuzzy match above "
                "threshold). Downstream compliance / bom / write-proposal "
                "nodes will be skipped by their when: gates."
            ),
        }

    canonical_id = resolution["canonical_id"]
    canonical_name = resolution["canonical_name"]

    conn = sqlite3.connect(str(ctx.enriched_db_path))
    conn.row_factory = sqlite3.Row

    # LEFT JOIN Supplier_Master so verify-entity / find-alternatives surface
    # cached vetting state. Sort vetted suppliers first when prices tie so the
    # entity-verification signal nudges ranking without overriding price.
    query = """
        SELECT
            sc.SupplierId,
            s.Name               AS supplier_name,
            sc.Price_USD_Per_KG,
            sc.MOQ_KG,
            sc.Lead_Time_Days,
            sc.Country_Origin,
            sc.Purity_Pct,
            sc.Purity_Qualifier,
            sc.Confidence,
            sc.Price_Type,
            sc.Last_Updated,
            COALESCE(sm.Vetted, 0)  AS vetted,
            sm.Vetted_Source        AS vetted_source,
            sm.LEI                  AS lei,
            sm.DUNS                 AS duns,
            sm.Country_Verified     AS country_verified
        FROM Supplier_Commercial sc
        JOIN Supplier s ON s.Id = sc.SupplierId
        LEFT JOIN Supplier_Master sm ON sm.SupplierId = sc.SupplierId
        WHERE sc.CanonicalIngredientId = ?
        AND sc.Confidence >= 0.5
        {exclude_clause}
        ORDER BY sc.Price_USD_Per_KG ASC NULLS LAST,
                 COALESCE(sm.Vetted, 0) DESC,
                 sc.Confidence DESC
    """
    exclude_clause = "AND sc.SupplierId != ?" if exclude_supplier_id else ""
    params: list = [canonical_id]
    if exclude_supplier_id:
        params.append(exclude_supplier_id)

    rows = conn.execute(query.format(exclude_clause=exclude_clause), params).fetchall()
    conn.close()

    alternatives = [dict(r) for r in rows]
    return {
        "alternatives": alternatives,
        "canonical_id": canonical_id,
        "canonical_name": canonical_name,
        "ingredient_name": ingredient_name,
        "count": len(alternatives),
        "resolution": resolution,
    }
