"""Tests for mobile food logging CRUD, prior-food recall, hybrid lookup, reverse geocode, and daily timeline integration."""

from __future__ import annotations

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import main
from analytics import delete_user_data, list_food_entries
from telemetry import food_lookup


@pytest.fixture(autouse=True)
def _restore_overrides_and_cache():
    prev = dict(main.app.dependency_overrides)
    food_lookup._OFF_CACHE.clear()
    yield
    main.app.dependency_overrides.clear()
    main.app.dependency_overrides.update(prev)
    food_lookup._OFF_CACHE.clear()


def _use_user(monkeypatch, tmp_path: Path, user_sub: str) -> Path:
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(main, "DATA_DIR", data_dir)
    main.app.dependency_overrides[main._require_user] = lambda: {
        "sub": user_sub,
        "email": f"{user_sub}@example.com",
    }
    return data_dir


def test_food_entries_crud_and_summary(monkeypatch, tmp_path):
    user_sub = "food-crud-user"
    _use_user(monkeypatch, tmp_path, user_sub)
    delete_user_data(user_sub, [])
    client = TestClient(main.app)

    # Validation: empty description rejected
    r_bad = client.post("/api/food/entries", json={"description": "   "})
    assert r_bad.status_code == 400

    # Create
    r_create = client.post(
        "/api/food/entries",
        json={
            "description": "Porridge with Berries",
            "amount": 1,
            "unit": "bowl",
            "carbs_g": 45.0,
            "protein_g": 12.0,
            "fat_g": 6.0,
            "calories_kcal": 290.0,
            "meal_context": "pre_exercise",
            "logged_at_utc": "2026-12-20T08:15:00Z",
            "local_date": "2026-12-20",
            "tz_offset_mins": 0,
            "location_label": "Home Kitchen",
            "latitude": 54.6012,
            "longitude": -3.1345,
            "notes": "Pre-hike breakfast",
        },
    )
    assert r_create.status_code == 201
    entry = r_create.json()["entry"]
    entry_id = entry["id"]
    assert entry["description"] == "Porridge with Berries"
    assert entry["carbs_g"] == 45.0
    assert entry["location_label"] == "Home Kitchen"

    # List by date
    r_list = client.get("/api/food/entries?date=2026-12-20")
    assert r_list.status_code == 200
    body = r_list.json()
    assert body["count"] == 1
    assert body["summary"]["total_carbs_g"] == 45.0
    assert body["summary"]["total_calories_kcal"] == 290.0

    # Update
    r_upd = client.put(
        f"/api/food/entries/{entry_id}",
        json={"amount": 1.5, "carbs_g": 67.5, "notes": "Extra oats"},
    )
    assert r_upd.status_code == 200
    assert r_upd.json()["entry"]["amount"] == 1.5
    assert r_upd.json()["entry"]["carbs_g"] == 67.5
    assert r_upd.json()["entry"]["notes"] == "Extra oats"

    # Delete
    r_del = client.delete(f"/api/food/entries/{entry_id}")
    assert r_del.status_code == 200
    assert client.get("/api/food/entries?date=2026-12-20").json()["count"] == 0
    assert client.delete(f"/api/food/entries/{entry_id}").status_code == 404


def test_food_strict_tenant_isolation(monkeypatch, tmp_path):
    user_a = "food-tenant-a"
    user_b = "food-tenant-b"
    _use_user(monkeypatch, tmp_path, user_a)
    delete_user_data(user_a, [])
    delete_user_data(user_b, [])

    client = TestClient(main.app)
    created = client.post(
        "/api/food/entries",
        json={
            "description": "Alice Secret Flapjack",
            "amount": 1,
            "unit": "bar",
            "carbs_g": 42,
            "logged_at_utc": "2026-12-20T10:00:00Z",
            "local_date": "2026-12-20",
            "location_label": "Alice Home",
        },
    ).json()["entry"]

    # Switch to tenant B
    main.app.dependency_overrides[main._require_user] = lambda: {
        "sub": user_b,
        "email": "b@example.com",
    }
    assert client.get("/api/food/entries?date=2026-12-20").json()["count"] == 0
    assert client.get("/api/food/recent").json()["prior_foods"] == []
    assert client.get("/api/food/recent").json()["recent_locations"] == []
    assert client.put(f"/api/food/entries/{created['id']}", json={"description": "Tampered"}).status_code == 404
    assert client.delete(f"/api/food/entries/{created['id']}").status_code == 404


def test_prior_food_recall_and_recent_locations_ranking(monkeypatch, tmp_path):
    user_sub = "food-recall-user"
    _use_user(monkeypatch, tmp_path, user_sub)
    delete_user_data(user_sub, [])
    client = TestClient(main.app)

    # Log Banana twice (latest with 30g carbs), Flapjack once
    for ts, desc, carbs, loc in [
        ("2026-12-18T08:00:00Z", "Banana", 25.0, "Home"),
        ("2026-12-19T09:00:00Z", "Oat Flapjack", 42.0, "Trailhead Café"),
        ("2026-12-20T08:30:00Z", "Banana", 30.0, "Home"),
    ]:
        assert client.post(
            "/api/food/entries",
            json={
                "description": desc,
                "amount": 1,
                "unit": "piece",
                "carbs_g": carbs,
                "logged_at_utc": ts,
                "local_date": ts[:10],
                "location_label": loc,
            },
        ).status_code == 201

    rec = client.get("/api/food/recent").json()
    assert len(rec["prior_foods"]) == 2
    assert rec["prior_foods"][0]["description"] == "Banana"
    assert rec["prior_foods"][0]["use_count"] == 2
    assert rec["prior_foods"][0]["carbs_g"] == 30.0  # latest logged values recalled

    assert len(rec["recent_locations"]) == 2
    assert rec["recent_locations"][0]["location_label"] == "Home"
    assert rec["recent_locations"][0]["use_count"] == 2


def test_hybrid_food_lookup_prior_builtin_open_food_facts_and_offline_fallback(monkeypatch, tmp_path):
    user_sub = "food-lookup-user"
    _use_user(monkeypatch, tmp_path, user_sub)
    delete_user_data(user_sub, [])
    client = TestClient(main.app)

    client.post(
        "/api/food/entries",
        json={
            "description": "Banana Smoothie Custom",
            "amount": 1,
            "unit": "cup",
            "carbs_g": 35.0,
            "logged_at_utc": "2026-12-20T07:30:00Z",
            "local_date": "2026-12-20",
        },
    )

    fake_off_resp = MagicMock()
    fake_off_resp.raise_for_status.return_value = None
    fake_off_resp.json.return_value = {
        "products": [
            {
                "code": "12345678",
                "product_name": "Banana Oat Bar",
                "brands": "TrailFuel",
                "serving_size": "50 g",
                "nutriments": {
                    "carbohydrates_serving": 29.0,
                    "proteins_serving": 6.0,
                    "fat_serving": 4.5,
                    "energy-kcal_serving": 185.0,
                },
            }
        ]
    }
    fake_http = MagicMock()
    fake_http.__enter__.return_value = fake_http
    fake_http.get.return_value = fake_off_resp

    with patch("telemetry.food_lookup.httpx.Client", return_value=fake_http):
        r = client.get("/api/food/lookup?q=banana&include_remote=true")
        assert r.status_code == 200
        body = r.json()
        assert body["remote_ok"] is True
        assert any(p["description"] == "Banana Smoothie Custom" for p in body["prior"])
        sources = {c["source"] for c in body["catalog"]}
        assert "builtin" in sources
        assert "open_food_facts" in sources
        off_hit = next(c for c in body["catalog"] if c["source"] == "open_food_facts")
        assert off_hit["carbs_g"] == 29.0
        assert off_hit["amount"] == 50.0
        assert off_hit["unit"] == "g"

    # Graceful offline fallback when Open Food Facts fails
    food_lookup._OFF_CACHE.clear()
    failing_http = MagicMock()
    failing_http.__enter__.return_value = failing_http
    failing_http.get.side_effect = RuntimeError("Network unreachable")

    with patch("telemetry.food_lookup.httpx.Client", return_value=failing_http):
        r_off = client.get("/api/food/lookup?q=banana&include_remote=true")
        assert r_off.status_code == 200
        body_off = r_off.json()
        assert body_off["remote_ok"] is False
        assert len(body_off["prior"]) >= 1
        assert any(c["source"] == "builtin" for c in body_off["catalog"])


def test_reverse_geocode_endpoint_and_fallback(monkeypatch, tmp_path):
    _use_user(monkeypatch, tmp_path, "food-geo-user")
    client = TestClient(main.app)

    fake_resp = MagicMock()
    fake_resp.raise_for_status.return_value = None
    fake_resp.json.return_value = {
        "name": "Trailside Coffee",
        "address": {"road": "Main St", "town": "Keswick"},
    }
    fake_http = MagicMock()
    fake_http.__enter__.return_value = fake_http
    fake_http.get.return_value = fake_resp

    with patch("telemetry.food_lookup.httpx.Client", return_value=fake_http):
        r = client.get("/api/food/reverse-geocode?lat=54.6012&lon=-3.1345")
        assert r.status_code == 200
        assert r.json()["resolved"] is True
        assert r.json()["location_label"] == "Trailside Coffee, Keswick"

    # Offline fallback returns formatted coordinates
    fail_http = MagicMock()
    fail_http.__enter__.return_value = fail_http
    fail_http.get.side_effect = RuntimeError("timeout")
    with patch("telemetry.food_lookup.httpx.Client", return_value=fail_http):
        r_fb = client.get("/api/food/reverse-geocode?lat=54.6012&lon=-3.1345")
        assert r_fb.status_code == 200
        assert r_fb.json()["resolved"] is False
        assert "54.6012" in r_fb.json()["location_label"]


def test_daily_timeline_and_shared_redaction_and_account_deletion(monkeypatch, tmp_path):
    user_sub = "food-daily-user"
    _use_user(monkeypatch, tmp_path, user_sub)
    delete_user_data(user_sub, [])
    client = TestClient(main.app)

    client.post(
        "/api/food/entries",
        json={
            "description": "Isotonic Energy Gel",
            "amount": 1,
            "unit": "pack",
            "carbs_g": 22.0,
            "meal_context": "during_exercise",
            "logged_at_utc": "2026-12-20T10:15:00Z",
            "local_date": "2026-12-20",
            "location_label": "Private Home Address",
            "latitude": 54.6012,
            "longitude": -3.1345,
        },
    )

    # Authenticated daily analysis includes full food_entries
    r_daily = client.get("/api/daily/2026-12-20/analysis")
    assert r_daily.status_code == 200
    daily_foods = r_daily.json()["food_entries"]
    assert len(daily_foods) == 1
    assert daily_foods[0]["description"] == "Isotonic Energy Gel"
    assert daily_foods[0]["location_label"] == "Private Home Address"

    # Public shared daily link strips GPS coordinates & location_label
    r_share = client.post(
        "/api/daily/share-links",
        json={"share_type": "daily", "start_date": "2026-12-20"},
    )
    assert r_share.status_code == 200
    token = r_share.json()["token"]
    r_pub = client.get(f"/api/shared/{token}/analysis")
    assert r_pub.status_code == 200
    pub_foods = r_pub.json()["food_entries"]
    assert len(pub_foods) == 1
    assert pub_foods[0]["description"] == "Isotonic Energy Gel"
    assert "latitude" not in pub_foods[0]
    assert "longitude" not in pub_foods[0]
    assert "location_label" not in pub_foods[0]

    # Account deletion permanently clears food_entries
    r_del_acct = client.delete("/api/user/account")
    assert r_del_acct.status_code == 200
    assert list_food_entries(user_sub) == []


def test_barcode_lookup_found_cached_not_found_invalid_and_offline(monkeypatch, tmp_path):
    user_sub = "food-barcode-user"
    _use_user(monkeypatch, tmp_path, user_sub)
    from telemetry import food_lookup

    food_lookup._OFF_BARCODE_CACHE.clear()
    client = TestClient(main.app)

    # Invalid barcode returns 400
    r_bad = client.get("/api/food/barcode/1234")
    assert r_bad.status_code == 400

    # Found product via Open Food Facts v2 API (and cached on repeat call)
    fake_resp = MagicMock()
    fake_resp.status_code = 200
    fake_resp.raise_for_status.return_value = None
    fake_resp.json.return_value = {
        "status": 1,
        "product": {
            "code": "5000159461122",
            "product_name": "GO Isotonic Energy Gel Orange",
            "brands": "SiS",
            "serving_size": "60 ml",
            "nutriments": {
                "carbohydrates_serving": 22.0,
                "proteins_serving": 0.0,
                "fat_serving": 0.0,
                "energy-kcal_serving": 87.0,
            },
        },
    }
    fake_http = MagicMock()
    fake_http.__enter__.return_value = fake_http
    fake_http.get.return_value = fake_resp

    with patch("telemetry.food_lookup.httpx.Client", return_value=fake_http):
        r1 = client.get("/api/food/barcode/5000-159-461-122")
        assert r1.status_code == 200
        body = r1.json()
        assert body["barcode"] == "5000159461122"
        assert body["found"] is True
        assert body["remote_ok"] is True
        assert body["item"]["description"] == "GO Isotonic Energy Gel Orange (SiS)"
        assert body["item"]["carbs_g"] == 22.0
        assert body["item"]["amount"] == 60.0
        assert body["item"]["unit"] == "ml"
        assert body["item"]["external_food_id"] == "off:5000159461122"

        # Second call served from cache
        r2 = client.get("/api/food/barcode/5000159461122")
        assert r2.status_code == 200
        assert r2.json()["found"] is True
        assert fake_http.get.call_count == 1

    # Not found (status 0)
    nf_resp = MagicMock()
    nf_resp.status_code = 200
    nf_resp.raise_for_status.return_value = None
    nf_resp.json.return_value = {"status": 0}
    nf_http = MagicMock()
    nf_http.__enter__.return_value = nf_http
    nf_http.get.return_value = nf_resp
    with patch("telemetry.food_lookup.httpx.Client", return_value=nf_http):
        r_nf = client.get("/api/food/barcode/0000000000000")
        assert r_nf.status_code == 200
        assert r_nf.json() == {
            "barcode": "0000000000000",
            "found": False,
            "item": None,
            "remote_ok": True,
        }

    # Offline / timeout fallback
    fail_http = MagicMock()
    fail_http.__enter__.return_value = fail_http
    fail_http.get.side_effect = RuntimeError("network down")
    with patch("telemetry.food_lookup.httpx.Client", return_value=fail_http):
        r_off = client.get("/api/food/barcode/9999999999999")
        assert r_off.status_code == 200
        assert r_off.json() == {
            "barcode": "9999999999999",
            "found": False,
            "item": None,
            "remote_ok": False,
        }


def test_food_entry_idempotent_client_id(monkeypatch, tmp_path):
    user_sub = "food-idempotent-user"
    _use_user(monkeypatch, tmp_path, user_sub)
    delete_user_data(user_sub, [])
    client = TestClient(main.app)

    client_id = "offline-uuid-12345"
    payload = {
        "id": client_id,
        "description": "Trail Flapjack",
        "amount": 1,
        "unit": "bar",
        "carbs_g": 42.0,
        "meal_context": "during_exercise",
        "logged_at_utc": "2026-12-27T11:00:00Z",
        "local_date": "2026-12-27",
    }

    r1 = client.post("/api/food/entries", json=payload)
    assert r1.status_code == 201
    assert r1.json()["entry"]["id"] == client_id

    # Replaying the exact same client_id returns the existing row without duplicating
    r2 = client.post("/api/food/entries", json={**payload, "description": "Trail Flapjack (dup)"})
    assert r2.status_code == 201
    assert r2.json()["entry"]["id"] == client_id
    assert r2.json()["entry"]["description"] == "Trail Flapjack"

    rows = list_food_entries(user_sub, local_date="2026-12-27")
    assert len(rows) == 1


def test_activity_food_alignment_and_range_food_summary(monkeypatch, tmp_path):
    from analytics import create_food_entry

    user_sub = "food-analytics-user"
    _use_user(monkeypatch, tmp_path, user_sub)
    delete_user_data(user_sub, [])

    # Pre-activity (09:30), during-activity (10:25), post-activity (11:30), out-of-window (15:00)
    create_food_entry(
        user_sub,
        {
            "description": "Banana",
            "carbs_g": 27.0,
            "calories_kcal": 105.0,
            "logged_at_utc": "2026-12-27T09:30:00Z",
            "local_date": "2026-12-27",
            "location_label": "Home",
            "latitude": 54.6,
            "longitude": -3.1,
        },
    )
    create_food_entry(
        user_sub,
        {
            "description": "Energy Gel",
            "carbs_g": 22.0,
            "calories_kcal": 87.0,
            "logged_at_utc": "2026-12-27T10:25:00Z",
            "local_date": "2026-12-27",
            "location_label": "Trail",
        },
    )
    create_food_entry(
        user_sub,
        {
            "description": "Chocolate Milk",
            "carbs_g": 32.0,
            "calories_kcal": 220.0,
            "logged_at_utc": "2026-12-27T11:30:00Z",
            "local_date": "2026-12-27",
        },
    )
    create_food_entry(
        user_sub,
        {
            "description": "Afternoon Cake",
            "carbs_g": 45.0,
            "calories_kcal": 300.0,
            "logged_at_utc": "2026-12-27T15:00:00Z",
            "local_date": "2026-12-27",
        },
    )

    payload = {
        "series": [
            {"time": "2026-12-27T10:00:00Z", "distance_km": 0.0, "elapsed_min": 0.0},
            {"time": "2026-12-27T10:30:00Z", "distance_km": 5.0, "elapsed_min": 30.0},
            {"time": "2026-12-27T11:00:00Z", "distance_km": 10.0, "elapsed_min": 60.0},
        ]
    }
    aligned = main._build_activity_food_entries(user_sub, "2026-12-27", payload, sanitize=False)
    assert [e["description"] for e in aligned] == ["Banana", "Energy Gel", "Chocolate Milk"]
    assert [e["timing"] for e in aligned] == ["pre", "during", "post"]
    assert aligned[1]["distance_km"] == 5.0
    assert aligned[1]["elapsed_min"] == 30.0
    assert aligned[0]["location_label"] == "Home"

    # Public share sanitization strips GPS and location_label
    sanitized = main._build_activity_food_entries(user_sub, "2026-12-27", payload, sanitize=True)
    assert "latitude" not in sanitized[0]
    assert "longitude" not in sanitized[0]
    assert "location_label" not in sanitized[0]

    # Range summary attaches per-day and aggregate carbs
    range_result = {
        "days": [{"date": "2026-12-26"}, {"date": "2026-12-27"}],
        "aggregate": {},
    }
    main._attach_range_food_summary(user_sub, range_result, "2026-12-26", "2026-12-27")
    assert range_result["days"][0]["logged_food_count"] == 0
    assert range_result["days"][1]["logged_food_count"] == 4
    assert range_result["days"][1]["logged_carbs_g"] == 126.0
    assert range_result["aggregate"]["total_logged_carbs_g"] == 126.0
    assert range_result["aggregate"]["avg_daily_carbs_g"] == 126.0
    assert range_result["aggregate"]["days_with_food_count"] == 1
