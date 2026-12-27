"""Hybrid food lookup (personal prior recall + built-in catalog + Open Food Facts) and reverse geocoding."""

from __future__ import annotations

import logging
import re
import time
from typing import Any

import httpx

from analytics import search_prior_foods

logger = logging.getLogger("walkies")

OPEN_FOOD_FACTS_SEARCH_URL = "https://world.openfoodfacts.org/cgi/search.pl"
OPEN_FOOD_FACTS_PRODUCT_URL = "https://world.openfoodfacts.org/api/v2/product/{barcode}.json"
NOMINATIM_REVERSE_URL = "https://nominatim.openstreetmap.org/reverse"
USER_AGENT = "Walkies/1.0 (+https://github.com/glow-mdsol/walkies)"

# Small in-memory TTL cache for Open Food Facts queries (query -> (expires_at, items))
_OFF_CACHE: dict[str, tuple[float, list[dict[str, Any]]]] = {}
_OFF_BARCODE_CACHE: dict[str, tuple[float, dict[str, Any] | None]] = {}
_OFF_CACHE_TTL_S = 600.0

# Curated everyday meals + endurance/diabetes fueling staples (zero-latency offline catalog)
BUILTIN_FOOD_CATALOG: list[dict[str, Any]] = [
    {"id": "builtin:banana", "description": "Banana (medium)", "amount": 1.0, "unit": "piece", "carbs_g": 27.0, "protein_g": 1.3, "fat_g": 0.4, "calories_kcal": 105.0, "meal_context": "pre_exercise"},
    {"id": "builtin:apple", "description": "Apple (medium)", "amount": 1.0, "unit": "piece", "carbs_g": 25.0, "protein_g": 0.5, "fat_g": 0.3, "calories_kcal": 95.0, "meal_context": "snack"},
    {"id": "builtin:orange", "description": "Orange (medium)", "amount": 1.0, "unit": "piece", "carbs_g": 15.0, "protein_g": 1.2, "fat_g": 0.2, "calories_kcal": 62.0, "meal_context": "snack"},
    {"id": "builtin:berries", "description": "Mixed Berries", "amount": 100.0, "unit": "g", "carbs_g": 12.0, "protein_g": 1.0, "fat_g": 0.4, "calories_kcal": 52.0, "meal_context": "snack"},
    {"id": "builtin:jelly_babies", "description": "Jelly Babies (hypo / fast carbs)", "amount": 3.0, "unit": "pieces", "carbs_g": 15.0, "protein_g": 0.8, "fat_g": 0.0, "calories_kcal": 62.0, "meal_context": "hypo_treatment"},
    {"id": "builtin:glucose_tabs", "description": "Dextrose / Glucose Tablets", "amount": 4.0, "unit": "tablets", "carbs_g": 15.0, "protein_g": 0.0, "fat_g": 0.0, "calories_kcal": 60.0, "meal_context": "hypo_treatment"},
    {"id": "builtin:orange_juice", "description": "Orange Juice", "amount": 150.0, "unit": "ml", "carbs_g": 15.0, "protein_g": 1.0, "fat_g": 0.0, "calories_kcal": 65.0, "meal_context": "hypo_treatment"},
    {"id": "builtin:energy_gel", "description": "Isotonic Energy Gel (60 ml)", "amount": 1.0, "unit": "pack", "carbs_g": 22.0, "protein_g": 0.0, "fat_g": 0.0, "calories_kcal": 87.0, "meal_context": "during_exercise"},
    {"id": "builtin:energy_chews", "description": "Energy Chews / Shot Bloks", "amount": 3.0, "unit": "pieces", "carbs_g": 24.0, "protein_g": 0.0, "fat_g": 0.0, "calories_kcal": 100.0, "meal_context": "during_exercise"},
    {"id": "builtin:sports_drink", "description": "Isotonic Sports Drink", "amount": 500.0, "unit": "ml", "carbs_g": 32.0, "protein_g": 0.0, "fat_g": 0.0, "calories_kcal": 130.0, "meal_context": "during_exercise"},
    {"id": "builtin:flapjack", "description": "Oat Flapjack Bar", "amount": 1.0, "unit": "bar", "carbs_g": 42.0, "protein_g": 5.0, "fat_g": 14.0, "calories_kcal": 310.0, "meal_context": "during_exercise"},
    {"id": "builtin:cereal_bar", "description": "Granola / Cereal Bar", "amount": 1.0, "unit": "bar", "carbs_g": 22.0, "protein_g": 3.0, "fat_g": 5.0, "calories_kcal": 145.0, "meal_context": "pre_exercise"},
    {"id": "builtin:protein_bar", "description": "Protein Recovery Bar", "amount": 1.0, "unit": "bar", "carbs_g": 20.0, "protein_g": 20.0, "fat_g": 7.0, "calories_kcal": 220.0, "meal_context": "post_exercise"},
    {"id": "builtin:protein_shake", "description": "Whey / Recovery Protein Shake", "amount": 1.0, "unit": "serving", "carbs_g": 6.0, "protein_g": 25.0, "fat_g": 2.0, "calories_kcal": 140.0, "meal_context": "post_exercise"},
    {"id": "builtin:choc_milk", "description": "Chocolate Milk (Recovery)", "amount": 300.0, "unit": "ml", "carbs_g": 32.0, "protein_g": 11.0, "fat_g": 5.5, "calories_kcal": 220.0, "meal_context": "post_exercise"},
    {"id": "builtin:porridge", "description": "Porridge Oats with Milk", "amount": 1.0, "unit": "bowl", "carbs_g": 45.0, "protein_g": 12.0, "fat_g": 6.0, "calories_kcal": 285.0, "meal_context": "meal"},
    {"id": "builtin:toast_pb", "description": "Wholemeal Toast with Peanut Butter", "amount": 2.0, "unit": "slices", "carbs_g": 34.0, "protein_g": 13.0, "fat_g": 14.0, "calories_kcal": 320.0, "meal_context": "pre_exercise"},
    {"id": "builtin:toast_butter", "description": "Wholemeal Toast with Butter", "amount": 2.0, "unit": "slices", "carbs_g": 30.0, "protein_g": 7.0, "fat_g": 9.0, "calories_kcal": 235.0, "meal_context": "meal"},
    {"id": "builtin:eggs_toast", "description": "Scrambled Eggs on Toast", "amount": 1.0, "unit": "serving", "carbs_g": 28.0, "protein_g": 20.0, "fat_g": 14.0, "calories_kcal": 330.0, "meal_context": "meal"},
    {"id": "builtin:greek_yogurt", "description": "Greek Yogurt with Granola", "amount": 1.0, "unit": "bowl", "carbs_g": 28.0, "protein_g": 16.0, "fat_g": 8.0, "calories_kcal": 250.0, "meal_context": "snack"},
    {"id": "builtin:bagel", "description": "Plain / Seeded Bagel", "amount": 1.0, "unit": "piece", "carbs_g": 48.0, "protein_g": 9.5, "fat_g": 1.5, "calories_kcal": 245.0, "meal_context": "pre_exercise"},
    {"id": "builtin:croissant", "description": "Butter Croissant", "amount": 1.0, "unit": "piece", "carbs_g": 26.0, "protein_g": 5.0, "fat_g": 12.0, "calories_kcal": 235.0, "meal_context": "snack"},
    {"id": "builtin:flat_white", "description": "Flat White Coffee (Milk)", "amount": 1.0, "unit": "cup", "carbs_g": 8.0, "protein_g": 5.5, "fat_g": 5.0, "calories_kcal": 100.0, "meal_context": "snack"},
    {"id": "builtin:latte", "description": "Caffe Latte", "amount": 1.0, "unit": "cup", "carbs_g": 12.0, "protein_g": 8.0, "fat_g": 7.0, "calories_kcal": 145.0, "meal_context": "snack"},
    {"id": "builtin:sandwich", "description": "Chicken / Cheese Sandwich", "amount": 1.0, "unit": "serving", "carbs_g": 42.0, "protein_g": 22.0, "fat_g": 12.0, "calories_kcal": 370.0, "meal_context": "meal"},
    {"id": "builtin:wrap", "description": "Chicken & Salad Tortilla Wrap", "amount": 1.0, "unit": "serving", "carbs_g": 40.0, "protein_g": 24.0, "fat_g": 11.0, "calories_kcal": 360.0, "meal_context": "meal"},
    {"id": "builtin:soup_roll", "description": "Soup & Bread Roll", "amount": 1.0, "unit": "serving", "carbs_g": 44.0, "protein_g": 11.0, "fat_g": 7.0, "calories_kcal": 290.0, "meal_context": "meal"},
    {"id": "builtin:pasta", "description": "Pasta with Tomato Sauce (cooked)", "amount": 1.0, "unit": "serving", "carbs_g": 65.0, "protein_g": 14.0, "fat_g": 7.0, "calories_kcal": 390.0, "meal_context": "meal"},
    {"id": "builtin:rice_chicken", "description": "Chicken, Rice & Vegetables", "amount": 1.0, "unit": "serving", "carbs_g": 55.0, "protein_g": 34.0, "fat_g": 9.0, "calories_kcal": 445.0, "meal_context": "meal"},
    {"id": "builtin:salmon_potatoes", "description": "Salmon, New Potatoes & Greens", "amount": 1.0, "unit": "serving", "carbs_g": 38.0, "protein_g": 32.0, "fat_g": 18.0, "calories_kcal": 450.0, "meal_context": "meal"},
    {"id": "builtin:stir_fry", "description": "Noodle Stir-Fry", "amount": 1.0, "unit": "serving", "carbs_g": 58.0, "protein_g": 22.0, "fat_g": 12.0, "calories_kcal": 430.0, "meal_context": "meal"},
    {"id": "builtin:pizza_slice", "description": "Pizza (per slice)", "amount": 2.0, "unit": "slices", "carbs_g": 56.0, "protein_g": 22.0, "fat_g": 20.0, "calories_kcal": 500.0, "meal_context": "meal"},
    {"id": "builtin:curry_rice", "description": "Curry with Basmati Rice", "amount": 1.0, "unit": "serving", "carbs_g": 68.0, "protein_g": 26.0, "fat_g": 18.0, "calories_kcal": 545.0, "meal_context": "meal"},
    {"id": "builtin:salad_bowl", "description": "Mixed Salad Bowl with Protein", "amount": 1.0, "unit": "bowl", "carbs_g": 18.0, "protein_g": 26.0, "fat_g": 14.0, "calories_kcal": 305.0, "meal_context": "meal"},
    {"id": "builtin:trail_mix", "description": "Trail Mix (Nuts & Dried Fruit)", "amount": 40.0, "unit": "g", "carbs_g": 18.0, "protein_g": 6.0, "fat_g": 13.0, "calories_kcal": 210.0, "meal_context": "during_exercise"},
    {"id": "builtin:mixed_nuts", "description": "Roasted Mixed Nuts", "amount": 30.0, "unit": "g", "carbs_g": 6.0, "protein_g": 6.0, "fat_g": 16.0, "calories_kcal": 185.0, "meal_context": "snack"},
    {"id": "builtin:oatcakes", "description": "Oatcakes with Cheese", "amount": 3.0, "unit": "pieces", "carbs_g": 18.0, "protein_g": 9.0, "fat_g": 11.0, "calories_kcal": 210.0, "meal_context": "post_exercise"},
    {"id": "builtin:rice_cakes", "description": "Rice Cakes with Honey", "amount": 2.0, "unit": "pieces", "carbs_g": 24.0, "protein_g": 1.5, "fat_g": 0.5, "calories_kcal": 108.0, "meal_context": "pre_exercise"},
    {"id": "builtin:dark_choc", "description": "Dark Chocolate (70%)", "amount": 25.0, "unit": "g", "carbs_g": 11.0, "protein_g": 2.0, "fat_g": 10.5, "calories_kcal": 148.0, "meal_context": "snack"},
    {"id": "builtin:malt_loaf", "description": "Malt Loaf (2 slices)", "amount": 2.0, "unit": "slices", "carbs_g": 36.0, "protein_g": 5.0, "fat_g": 1.5, "calories_kcal": 180.0, "meal_context": "pre_exercise"},
]


def _safe_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return round(float(val), 1)
    except (TypeError, ValueError):
        return None


def _parse_serving_amount_unit(serving_size: str | None) -> tuple[float, str]:
    """Parse a serving size string like '40 g' or '250 ml' into (amount, unit)."""
    if not serving_size:
        return 100.0, "g"
    m = re.search(r"(\d+(?:\.\d+)?)\s*(g|ml|oz|tbsp|tsp|cup|bar|slice|piece|pack)", serving_size.lower())
    if m:
        return round(float(m.group(1)), 1), m.group(2)
    return 1.0, "serving"


def search_builtin_foods(query: str, limit: int = 10) -> list[dict[str, Any]]:
    q = (query or "").strip().lower()
    if not q:
        return []
    tokens = [tok for tok in q.split() if tok]
    matches = []
    for item in BUILTIN_FOOD_CATALOG:
        desc_l = item["description"].lower()
        if all(tok in desc_l for tok in tokens):
            matches.append({
                **item,
                "external_food_id": item["id"],
                "source": "builtin",
            })
    matches.sort(key=lambda x: (0 if x["description"].lower().startswith(q) else 1, x["description"].lower()))
    return matches[:limit]


def _normalize_off_product(prod: dict[str, Any], *, fallback_code: str | None = None) -> dict[str, Any] | None:
    """Normalize an Open Food Facts product payload into a Walkies food template."""
    name = str(prod.get("product_name") or "").strip()
    if not name:
        return None
    brand = str(prod.get("brands") or "").split(",")[0].strip()
    display_name = f"{name} ({brand})" if brand and brand.lower() not in name.lower() else name
    display_name = display_name[:180]

    nutr = prod.get("nutriments") or {}
    serving_size = prod.get("serving_size")
    carbs_serving = _safe_float(nutr.get("carbohydrates_serving"))
    carbs_100g = _safe_float(nutr.get("carbohydrates_100g"))
    if carbs_serving is not None:
        amount, unit = _parse_serving_amount_unit(serving_size)
        carbs_g = carbs_serving
        protein_g = _safe_float(nutr.get("proteins_serving"))
        fat_g = _safe_float(nutr.get("fat_serving"))
        kcal = _safe_float(nutr.get("energy-kcal_serving"))
    else:
        amount, unit = 100.0, "g"
        carbs_g = carbs_100g
        protein_g = _safe_float(nutr.get("proteins_100g"))
        fat_g = _safe_float(nutr.get("fat_100g"))
        kcal = _safe_float(nutr.get("energy-kcal_100g"))

    code = str(prod.get("code") or fallback_code or "").strip()
    return {
        "description": display_name,
        "brand": brand or None,
        "serving_label": serving_size or "100 g",
        "amount": amount,
        "unit": unit,
        "carbs_g": carbs_g,
        "protein_g": protein_g,
        "fat_g": fat_g,
        "calories_kcal": kcal,
        "meal_context": "snack",
        "external_food_id": f"off:{code}" if code else None,
        "source": "open_food_facts",
    }


def lookup_open_food_facts_barcode(barcode: str) -> dict[str, Any]:
    """Look up a single food product by EAN/UPC barcode via Open Food Facts."""
    digits = re.sub(r"\D+", "", str(barcode or ""))
    if not (8 <= len(digits) <= 14):
        raise ValueError("Barcode must be between 8 and 14 digits.")

    now = time.monotonic()
    if digits in _OFF_BARCODE_CACHE:
        expires_at, cached_item = _OFF_BARCODE_CACHE[digits]
        if expires_at > now:
            return {
                "barcode": digits,
                "found": cached_item is not None,
                "item": cached_item,
                "remote_ok": True,
            }

    url = OPEN_FOOD_FACTS_PRODUCT_URL.format(barcode=digits)
    try:
        with httpx.Client(timeout=5.0, headers={"User-Agent": USER_AGENT}) as client:
            resp = client.get(
                url,
                params={"fields": "code,product_name,brands,serving_size,nutriments"},
            )
            if resp.status_code == 404:
                _OFF_BARCODE_CACHE[digits] = (now + _OFF_CACHE_TTL_S, None)
                return {"barcode": digits, "found": False, "item": None, "remote_ok": True}
            resp.raise_for_status()
            payload = resp.json()
    except Exception as exc:
        logger.warning(f"Open Food Facts barcode lookup failed for '{digits}': {exc}")
        return {"barcode": digits, "found": False, "item": None, "remote_ok": False}

    if payload.get("status") != 1 or not isinstance(payload.get("product"), dict):
        if len(_OFF_BARCODE_CACHE) > 200:
            _OFF_BARCODE_CACHE.clear()
        _OFF_BARCODE_CACHE[digits] = (now + _OFF_CACHE_TTL_S, None)
        return {"barcode": digits, "found": False, "item": None, "remote_ok": True}

    item = _normalize_off_product(payload["product"], fallback_code=digits)
    if len(_OFF_BARCODE_CACHE) > 200:
        _OFF_BARCODE_CACHE.clear()
    _OFF_BARCODE_CACHE[digits] = (now + _OFF_CACHE_TTL_S, item)
    return {
        "barcode": digits,
        "found": item is not None,
        "item": item,
        "remote_ok": True,
    }


def search_open_food_facts(query: str, limit: int = 8) -> tuple[list[dict[str, Any]], bool]:
    """Search Open Food Facts (no API key required). Returns (items, remote_ok)."""
    q = (query or "").strip()
    if len(q) < 2:
        return [], True

    cache_key = f"{q.lower()}:{limit}"
    now = time.monotonic()
    cached = _OFF_CACHE.get(cache_key)
    if cached and cached[0] > now:
        return cached[1], True

    try:
        with httpx.Client(timeout=4.0, headers={"User-Agent": USER_AGENT}) as client:
            resp = client.get(
                OPEN_FOOD_FACTS_SEARCH_URL,
                params={
                    "search_terms": q,
                    "search_simple": 1,
                    "action": "process",
                    "json": 1,
                    "page_size": max(5, min(limit * 2, 20)),
                    "fields": "code,product_name,brands,serving_size,nutriments",
                },
            )
            resp.raise_for_status()
            payload = resp.json()
    except Exception as exc:
        logger.warning(f"Open Food Facts lookup failed for query '{q}': {exc}")
        return [], False

    products = payload.get("products") or []
    results: list[dict[str, Any]] = []
    seen_names: set[str] = set()

    for prod in products:
        item = _normalize_off_product(prod)
        if item is None:
            continue
        norm_key = item["description"].lower()
        if norm_key in seen_names:
            continue
        seen_names.add(norm_key)
        results.append(item)
        if len(results) >= limit:
            break

    # Keep cache bounded
    if len(_OFF_CACHE) > 200:
        _OFF_CACHE.clear()
    _OFF_CACHE[cache_key] = (now + _OFF_CACHE_TTL_S, results)
    return results, True


def hybrid_food_lookup(
    user_sub: str,
    query: str,
    *,
    include_remote: bool = True,
    limit: int = 15,
) -> dict[str, Any]:
    """Hybrid lookup: user's prior foods first, then built-in staples, then Open Food Facts."""
    q = (query or "").strip()
    prior_items = search_prior_foods(user_sub, query=q, limit=min(8, limit))
    seen_keys = {item["description"].lower() for item in prior_items}

    builtin_items = [
        item for item in search_builtin_foods(q, limit=min(8, limit))
        if item["description"].lower() not in seen_keys
    ]
    seen_keys.update(item["description"].lower() for item in builtin_items)

    remote_items: list[dict[str, Any]] = []
    remote_ok = True
    if include_remote and len(q) >= 2:
        raw_remote, remote_ok = search_open_food_facts(q, limit=min(8, limit))
        for item in raw_remote:
            key = item["description"].lower()
            if key not in seen_keys:
                seen_keys.add(key)
                remote_items.append(item)

    catalog = (builtin_items + remote_items)[:limit]
    return {
        "query": q,
        "prior": prior_items,
        "catalog": catalog,
        "remote_ok": remote_ok,
    }


def reverse_geocode_location(lat: float, lon: float) -> dict[str, Any]:
    """Resolve GPS coordinates to a concise human-friendly place label via Nominatim."""
    fallback_label = f"{lat:.4f}, {lon:.4f}"
    try:
        with httpx.Client(timeout=3.0, headers={"User-Agent": USER_AGENT}) as client:
            resp = client.get(
                NOMINATIM_REVERSE_URL,
                params={"lat": lat, "lon": lon, "format": "jsonv2", "zoom": 16},
            )
            resp.raise_for_status()
            data = resp.json()
    except Exception as exc:
        logger.warning(f"Reverse geocode failed for ({lat:.4f}, {lon:.4f}): {exc}")
        return {"location_label": fallback_label, "latitude": lat, "longitude": lon, "resolved": False}

    name = str(data.get("name") or "").strip()
    addr = data.get("address") or {}
    locality = (
        addr.get("suburb")
        or addr.get("village")
        or addr.get("town")
        or addr.get("city")
        or addr.get("county")
        or ""
    ).strip()
    road = str(addr.get("road") or "").strip()

    parts = [p for p in (name or road, locality) if p]
    label = ", ".join(dict.fromkeys(parts)) if parts else str(data.get("display_name") or fallback_label).split(",")[0].strip()
    return {
        "location_label": label[:160] or fallback_label,
        "latitude": round(float(lat), 6),
        "longitude": round(float(lon), 6),
        "resolved": True,
    }
