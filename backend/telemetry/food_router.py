"""FastAPI router for mobile food logging, prior-food recall, hybrid lookup, and reverse geocoding."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Callable

from fastapi import APIRouter, Depends, HTTPException, Query

from analytics import (
    create_food_entry,
    delete_food_entry,
    get_food_entry,
    list_food_entries,
    list_recent_food_locations,
    search_prior_foods,
    update_food_entry,
)
from telemetry.food_lookup import (
    hybrid_food_lookup,
    lookup_open_food_facts_barcode,
    reverse_geocode_location,
)

logger = logging.getLogger("walkies")


def _parse_iso_or_now(raw: str | None) -> str:
    if not raw or not str(raw).strip():
        return datetime.now(timezone.utc).isoformat()
    text = str(raw).strip()
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid logged_at_utc timestamp: {text}") from exc


def build_food_router(*, require_user: Callable) -> APIRouter:
    router = APIRouter(prefix="/api/food", tags=["food"])

    @router.get("/entries")
    def get_food_entries(
        date: str | None = Query(default=None, description="Filter by local_date (YYYY-MM-DD)"),
        start_date: str | None = Query(default=None),
        end_date: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
        user: dict = Depends(require_user),
    ):
        user_sub = user["sub"]
        entries = list_food_entries(
            user_sub,
            local_date=date,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )
        total_carbs = round(sum(e["carbs_g"] for e in entries if e.get("carbs_g") is not None), 1)
        total_calories = round(sum(e["calories_kcal"] for e in entries if e.get("calories_kcal") is not None), 1)
        return {
            "entries": entries,
            "count": len(entries),
            "summary": {
                "total_carbs_g": total_carbs,
                "total_calories_kcal": total_calories,
            },
        }

    @router.post("/entries", status_code=201)
    def post_food_entry(
        payload: dict,
        user: dict = Depends(require_user),
    ):
        user_sub = user["sub"]
        if not isinstance(payload, dict):
            raise HTTPException(status_code=400, detail="Invalid JSON payload")

        description = str(payload.get("description") or "").strip()
        if not description:
            raise HTTPException(status_code=400, detail="Food description is required.")

        logged_at_utc = _parse_iso_or_now(payload.get("logged_at_utc"))
        local_date = str(payload.get("local_date") or logged_at_utc[:10]).strip()[:10]

        try:
            entry = create_food_entry(
                user_sub,
                {
                    **payload,
                    "description": description,
                    "logged_at_utc": logged_at_utc,
                    "local_date": local_date,
                },
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        logger.info(
            f"Logged food entry '{entry['description']}' ({entry.get('carbs_g')}g carbs) for {local_date} user sub: {user_sub}",
            extra={"user_sub": user_sub},
        )
        return {"status": "ok", "entry": entry}

    @router.put("/entries/{entry_id}")
    def put_food_entry(
        entry_id: str,
        payload: dict,
        user: dict = Depends(require_user),
    ):
        user_sub = user["sub"]
        if not isinstance(payload, dict):
            raise HTTPException(status_code=400, detail="Invalid JSON payload")

        updates = dict(payload)
        if "logged_at_utc" in updates and updates["logged_at_utc"] is not None:
            updates["logged_at_utc"] = _parse_iso_or_now(updates["logged_at_utc"])
            if "local_date" not in updates or not updates["local_date"]:
                updates["local_date"] = updates["logged_at_utc"][:10]

        try:
            updated = update_food_entry(user_sub, entry_id, updates)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        if updated is None:
            raise HTTPException(status_code=404, detail="Food entry not found")
        return {"status": "ok", "entry": updated}

    @router.delete("/entries/{entry_id}")
    def remove_food_entry(
        entry_id: str,
        user: dict = Depends(require_user),
    ):
        user_sub = user["sub"]
        existing = get_food_entry(user_sub, entry_id)
        if existing is None:
            raise HTTPException(status_code=404, detail="Food entry not found")
        delete_food_entry(user_sub, entry_id)
        return {"status": "deleted", "id": entry_id}

    @router.get("/recent")
    def get_recent_foods_and_locations(
        limit: int = Query(default=12, ge=1, le=50),
        user: dict = Depends(require_user),
    ):
        user_sub = user["sub"]
        return {
            "prior_foods": search_prior_foods(user_sub, query="", limit=limit),
            "recent_locations": list_recent_food_locations(user_sub, limit=8),
        }

    @router.get("/lookup")
    def lookup_food(
        q: str = Query(default="", max_length=120),
        include_remote: bool = Query(default=True),
        limit: int = Query(default=15, ge=1, le=30),
        user: dict = Depends(require_user),
    ):
        user_sub = user["sub"]
        return hybrid_food_lookup(
            user_sub,
            q,
            include_remote=include_remote,
            limit=limit,
        )

    @router.get("/barcode/{barcode}")
    def lookup_food_barcode(
        barcode: str,
        user: dict = Depends(require_user),
    ):
        _ = user
        try:
            return lookup_open_food_facts_barcode(barcode)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @router.get("/reverse-geocode")
    def reverse_geocode_endpoint(
        lat: float = Query(..., ge=-90.0, le=90.0),
        lon: float = Query(..., ge=-180.0, le=180.0),
        user: dict = Depends(require_user),
    ):
        _ = user
        return reverse_geocode_location(lat, lon)

    return router
