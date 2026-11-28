"""Unit, integration, and contract tests for automatic historical Garmin data fetching.

Covers:
- Phase 1 / US1: Targeted missing-date detection, selective backfill, and negative caching
- Phase 1 / US1: POST /api/garmin/auto-fetch and GET /api/garmin/coverage contracts
- Phase 2 / US2: Historical workout querying, duplicate prevention, and automatic CGM alignment
- Phase 3 / US3: 401 session expiration handling, rate-limit cooldown backoff, and user settings toggles
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

# Resolve import paths by adding the backend directory to sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

TEST_DB_FILE = Path(__file__).resolve().parent / "test_analytics_garmin_auto_fetch.sqlite3"
os.environ["ANALYTICS_DB_URL"] = f"sqlite:///{TEST_DB_FILE.as_posix()}"
os.environ["WALKIES_DEV_BYPASS_AUTH"] = "1"

from fastapi.testclient import TestClient
import main
from main import app, _require_user, _user_data_dir
from analytics.db import (
    init_analytics_db,
    get_user_settings,
    upsert_user_settings,
    upsert_activity_epochs,
    upsert_glycemic_events,
    get_provider_coverage,
)


class MockGarminClient:
    """Mock Garmin Connect API client supporting steps, stats, HR, and activity search."""

    def __init__(
        self,
        email: str = "test@example.com",
        password: str = "",
        steps_by_date: dict[str, list[dict]] | None = None,
        stats_by_date: dict[str, dict] | None = None,
        hr_by_date: dict[str, dict] | None = None,
        activities: list[dict] | None = None,
        fail_auth: bool = False,
    ):
        self.email = email
        self.password = password
        self.steps_by_date = steps_by_date or {}
        self.stats_by_date = stats_by_date or {}
        self.hr_by_date = hr_by_date or {}
        self.activities = activities or []
        self.fail_auth = fail_auth
        self.calls: list[tuple[str, Any]] = []

    def login(self, tokenstore: str | None = None) -> None:
        if self.fail_auth:
            raise Exception("Invalid session token / 401 Unauthorized")

    def get_steps_data(self, date_str: str) -> list[dict]:
        self.calls.append(("get_steps_data", date_str))
        return self.steps_by_date.get(date_str, [])

    def get_stats(self, date_str: str) -> dict:
        self.calls.append(("get_stats", date_str))
        return self.stats_by_date.get(date_str, {})

    def get_heart_rates(self, date_str: str) -> dict:
        self.calls.append(("get_heart_rates", date_str))
        return self.hr_by_date.get(date_str, {})

    def get_activities(self, start: int = 0, limit: int = 20) -> list[dict]:
        self.calls.append(("get_activities", (start, limit)))
        return self.activities[start : start + limit]

    def get_activities_by_date(
        self, start_date: str, end_date: str, activity_type: str | None = None
    ) -> list[dict]:
        self.calls.append(("get_activities_by_date", (start_date, end_date, activity_type)))
        matches = []
        for act in self.activities:
            act_date = str(act.get("startTimeLocal", "")).split(" ")[0]
            if start_date <= act_date <= end_date:
                if (
                    activity_type is None
                    or act.get("activityType", {}).get("typeKey") == activity_type
                ):
                    matches.append(act)
        return matches

    def download_activity(self, activity_id: int | str, dl_fmt: Any = None) -> bytes:
        self.calls.append(("download_activity", activity_id))
        return b"MOCK_FIT_BINARY_DATA"


@pytest.fixture(autouse=True)
def setup_test_db():
    if TEST_DB_FILE.exists():
        try:
            TEST_DB_FILE.unlink()
        except OSError:
            pass
    init_analytics_db()
    yield
    if TEST_DB_FILE.exists():
        try:
            TEST_DB_FILE.unlink()
        except OSError:
            pass


def test_mock_garmin_client_scaffolding():
    """Verify test scaffolding and mock client behave as expected."""
    client = MockGarminClient(
        steps_by_date={"2026-10-15": [{"startGMT": "2026-10-15T08:00:00.000", "steps": 500}]}
    )
    assert client.get_steps_data("2026-10-15") == [
        {"startGMT": "2026-10-15T08:00:00.000", "steps": 500}
    ]
    assert client.get_steps_data("2026-10-16") == []
    assert len(client.calls) == 2


def test_provider_coverage_crud_and_freshness():
    """Verify provider_sync_coverage schema, upsert, query, and freshness calculation (T002, T004)."""
    user_sub = "test-coverage-user"
    from analytics.db import (
        get_provider_coverage,
        upsert_provider_coverage,
        get_missing_coverage_dates,
    )

    # Initially empty
    dates = ["2026-10-15", "2026-10-16", "2026-10-17"]
    missing = get_missing_coverage_dates(user_sub, dates, ref_date="2026-10-17")
    assert missing == ["2026-10-15", "2026-10-16", "2026-10-17"]

    # Mark 2026-10-15 as synced (>0 epochs)
    upsert_provider_coverage(user_sub, "2026-10-15", "synced", epoch_count=96)
    cov = get_provider_coverage(user_sub, dates=["2026-10-15"])
    assert "2026-10-15" in cov
    assert cov["2026-10-15"]["status"] == "synced"
    assert cov["2026-10-15"]["epoch_count"] == 96

    # Mark 2026-10-16 as empty (unworn day - negative cache)
    upsert_provider_coverage(user_sub, "2026-10-16", "empty", epoch_count=0)

    # When ref_date is 2026-10-18:
    # 2026-10-15 is >=2 days ago and synced -> not missing
    # 2026-10-16 is >=2 days ago and empty -> not missing (permanent negative cache!)
    # 2026-10-17 has no record -> missing
    missing_after = get_missing_coverage_dates(user_sub, dates, ref_date="2026-10-18")
    assert missing_after == ["2026-10-17"]


def test_user_settings_auto_fetch_fields():
    """Verify auto_fetch_garmin and max_auto_fetch_days in user_settings (T003, T018)."""
    user_sub = "test-settings-user"
    settings = {
        "user_type": "diabetic_closed_loop",
        "auto_fetch_garmin": False,
        "max_auto_fetch_days": 45,
    }
    upsert_user_settings(user_sub, settings)
    retrieved = get_user_settings(user_sub)
    assert retrieved is not None
    assert retrieved["auto_fetch_garmin"] is False
    assert retrieved["max_auto_fetch_days"] == 45

    # Test clamping
    upsert_user_settings(user_sub, {"max_auto_fetch_days": 200})
    clamped = get_user_settings(user_sub)
    assert clamped["max_auto_fetch_days"] == 90

    upsert_user_settings(user_sub, {"max_auto_fetch_days": -10})
    clamped_low = get_user_settings(user_sub)
    assert clamped_low["max_auto_fetch_days"] == 1


def test_in_flight_deduplication_lock():
    """Verify InFlightFetchGuard prevents concurrent duplicate fetches (T005)."""
    from telemetry.sync_service import (
        acquire_garmin_fetch_lock,
        is_garmin_fetch_in_progress,
    )
    user_sub = "test-lock-user"
    date_key = "2026-10-20"

    assert not is_garmin_fetch_in_progress(user_sub, date_key)

    guard1 = acquire_garmin_fetch_lock(user_sub, date_key)
    with guard1 as acquired1:
        assert acquired1 is True
        assert is_garmin_fetch_in_progress(user_sub, date_key)

        # Second concurrent attempt for same key
        guard2 = acquire_garmin_fetch_lock(user_sub, date_key)
        with guard2 as acquired2:
            assert acquired2 is False

    # After guard1 exits, lock is released
    assert not is_garmin_fetch_in_progress(user_sub, date_key)


def _days_ago(n: int) -> str:
    return (datetime.now(timezone.utc).date() - timedelta(days=n)).isoformat()


def test_auto_fetch_endpoints_contract_and_selective_backfill(monkeypatch, tmp_path):
    """Test POST /api/garmin/auto-fetch and GET /api/garmin/coverage contracts, selective backfill, and negative caching."""
    client = TestClient(app)
    user_sub = "auto-fetch-user"
    app.dependency_overrides[_require_user] = lambda: {
        "sub": user_sub,
        "email": "auto-fetch@local",
        "name": "Auto Fetch User",
    }
    main.DATA_DIR = tmp_path

    d1 = _days_ago(6)
    d2 = _days_ago(5)

    # Configure user with Garmin connected
    upsert_user_settings(
        user_sub,
        {
            "garmin_email": "runner@example.com",
            "auto_fetch_garmin": True,
            "max_auto_fetch_days": 30,
        },
    )

    # Mock Garmin client
    mock_garmin = MockGarminClient(
        steps_by_date={
            d1: [
                {
                    "startGMT": f"{d1}T10:00:00.000",
                    "endGMT": f"{d1}T10:15:00.000",
                    "steps": 1200,
                    "primaryActivityLevel": "walking",
                    "activityLevelConstant": False,
                }
            ],
            d2: [],  # Empty unworn day
        },
        stats_by_date={
            d1: {"totalSteps": 1200, "totalDistance": 900},
            d2: {"totalSteps": 0},
        },
    )

    # Monkeypatch Garmin constructor in main.py
    monkeypatch.setattr("main._get_garmin_client", lambda us, dr: mock_garmin)
    d1_dt = datetime.fromisoformat(f"{d1}T14:15:00+00:00")
    monkeypatch.setattr(
        "main._fit_time_bounds",
        lambda data: (d1_dt, d1_dt + timedelta(minutes=30)),
    )

    # 1. Initially coverage is empty
    res_cov = client.get(f"/api/garmin/coverage?start_date={d1}&end_date={d2}")
    assert res_cov.status_code == 200
    cov_data = res_cov.json()
    assert cov_data["provider"] == "garmin"
    assert len(cov_data["coverage"]) == 0
    assert cov_data["missing_dates"] == [d1, d2]

    # 2. Trigger auto-fetch for d1 and d2
    res_fetch = client.post(
        "/api/garmin/auto-fetch",
        json={"dates": [d1, d2]},
    )
    assert res_fetch.status_code == 200
    fetch_data = res_fetch.json()
    assert fetch_data["status"] == "ok"
    assert d1 in fetch_data["fetched_dates"]
    assert d2 in fetch_data["fetched_dates"]
    assert fetch_data["epochs_upserted"] > 0

    # Verify calls on mock
    called_step_dates = [c[1] for c in mock_garmin.calls if c[0] == "get_steps_data"]
    assert d1 in called_step_dates
    assert d2 in called_step_dates

    # 3. Check coverage after fetch: d1 is 'synced', d2 is 'empty'
    res_cov2 = client.get(f"/api/garmin/coverage?start_date={d1}&end_date={d2}")
    assert res_cov2.status_code == 200
    cov2 = {r["local_date"]: r for r in res_cov2.json()["coverage"]}
    assert cov2[d1]["status"] == "synced"
    assert cov2[d1]["epoch_count"] > 0
    assert cov2[d2]["status"] == "empty"
    assert cov2[d2]["epoch_count"] == 0

    # 4. Trigger auto-fetch AGAIN for the same dates:
    # d1 and d2 should be skipped without calling Garmin (negative cache & immutability!)
    mock_garmin.calls.clear()
    res_fetch2 = client.post(
        "/api/garmin/auto-fetch",
        json={"dates": [d1, d2]},
    )
    assert res_fetch2.status_code == 200
    fetch_data2 = res_fetch2.json()
    assert len(fetch_data2["fetched_dates"]) == 0
    assert len(fetch_data2["skipped_dates"]) == 2
    skipped_by_date = {s["date"]: s["reason"] for s in fetch_data2["skipped_dates"]}
    assert skipped_by_date[d1] == "already_synced"
    assert skipped_by_date[d2] == "known_empty_permanent"
    # Verify 0 additional calls to upstream Garmin!
    assert len([c for c in mock_garmin.calls if c[0] == "get_steps_data"]) == 0


def test_daily_analysis_returns_garmin_sync_status(monkeypatch, tmp_path):
    """Verify GET /api/daily/{date}/analysis and GET /api/daily/range include garmin_sync_status."""
    client = TestClient(app)
    user_sub = "daily-status-user"
    app.dependency_overrides[_require_user] = lambda: {
        "sub": user_sub,
        "email": "daily-status@local",
        "name": "Daily User",
    }
    main.DATA_DIR = tmp_path

    d_start = _days_ago(5)
    d_mid = _days_ago(4)
    d_end = _days_ago(3)

    # User without Garmin connected
    r1 = client.get(f"/api/daily/{d_mid}/analysis")
    assert r1.status_code == 200
    status_block1 = r1.json().get("garmin_sync_status")
    assert status_block1 is not None
    assert status_block1["connected"] is False

    # Connect Garmin
    upsert_user_settings(user_sub, {"garmin_email": "user@garmin.com", "auto_fetch_garmin": True})

    # User with Garmin connected, but missing data for d_mid
    r2 = client.get(f"/api/daily/{d_mid}/analysis")
    assert r2.status_code == 200
    status_block2 = r2.json().get("garmin_sync_status")
    assert status_block2 is not None
    assert status_block2["connected"] is True
    assert status_block2["auto_fetch_enabled"] is True
    assert d_mid in status_block2["missing_dates"]

    # Range endpoint
    r3 = client.get(f"/api/daily/range?start_date={d_start}&end_date={d_end}")
    assert r3.status_code == 200
    range_status = r3.json().get("garmin_sync_status")
    assert range_status is not None
    assert range_status["connected"] is True
    assert d_start in range_status["missing_dates"]
    assert d_mid in range_status["missing_dates"]
    assert d_end in range_status["missing_dates"]


def test_auto_fetch_imports_historical_walks_and_aligns_cgm(monkeypatch, tmp_path):
    """Test US2 (T013): Automatic historical walk ingestion, duplicate prevention, and CGM alignment."""
    client = TestClient(app)
    user_sub = "workout-sync-user"
    app.dependency_overrides[_require_user] = lambda: {
        "sub": user_sub,
        "email": "workout@local",
        "name": "Workout User",
    }
    main.DATA_DIR = tmp_path

    walk_date = _days_ago(5)

    # Seed CGM telemetry in DB
    upsert_glycemic_events(
        user_sub,
        [
            {
                "timestamp_utc": f"{walk_date}T14:00:00Z",
                "event_type": "cgm",
                "local_date": walk_date,
                "bg_mmol": 6.5,
            },
            {
                "timestamp_utc": f"{walk_date}T14:30:00Z",
                "event_type": "cgm",
                "local_date": walk_date,
                "bg_mmol": 5.8,
            },
            {
                "timestamp_utc": f"{walk_date}T15:00:00Z",
                "event_type": "cgm",
                "local_date": walk_date,
                "bg_mmol": 5.2,
            },
        ],
    )

    upsert_user_settings(
        user_sub,
        {
            "garmin_email": "walker@example.com",
            "auto_fetch_garmin": True,
            "max_auto_fetch_days": 30,
        },
    )

    # Mock Garmin with walking activity on walk_date
    mock_walk = {
        "activityId": "88990011",
        "activityType": {"typeKey": "walking"},
        "startTimeLocal": f"{walk_date} 14:15:00",
        "startTimeGMT": f"{walk_date}T14:15:00Z",
        "activityName": "Historical Hill Walk",
    }
    mock_garmin = MockGarminClient(
        steps_by_date={walk_date: [{"startGMT": f"{walk_date}T14:15:00.000", "steps": 2500}]},
        activities=[mock_walk],
    )
    monkeypatch.setattr("main._get_garmin_client", lambda us, dr: mock_garmin)
    w_start = datetime.fromisoformat(f"{walk_date}T14:15:00+00:00")
    monkeypatch.setattr(
        "main._fit_time_bounds",
        lambda data: (w_start, w_start + timedelta(minutes=30)),
    )

    # 1. First auto-fetch: imports walk and aligns CGM
    res = client.post("/api/garmin/auto-fetch", json={"dates": [walk_date], "include_walks": True})
    assert res.status_code == 200
    data = res.json()
    assert data["status"] == "ok"
    assert len(data["walks_imported"]) == 1
    imported_walk = data["walks_imported"][0]
    assert imported_walk["name"] == "Historical Hill Walk"
    assert imported_walk["date"] == walk_date

    # Coverage should record has_walks = 1 and walks_count = 1
    cov = client.get(f"/api/garmin/coverage?start_date={walk_date}").json()["coverage"]
    assert len(cov) == 1
    assert cov[0]["has_walks"] == 1
    assert cov[0]["walks_count"] == 1

    # Assert aligning CGM data attached as CSV to walk directory
    walk_csvs = list(tmp_path.rglob("*.csv"))
    assert len(walk_csvs) >= 1

    # Assert daily analytics reflects linked walk
    daily_res = client.get(f"/api/daily/{walk_date}/analysis")
    assert daily_res.status_code == 200
    daily_data = daily_res.json()
    assert len(daily_data.get("linked_walks", [])) == 1
    assert daily_data["linked_walks"][0]["id"] == imported_walk["id"]

    # 2. Second auto-fetch with force=True: should detect duplicate and avoid creating second walk
    res2 = client.post("/api/garmin/auto-fetch", json={"dates": [walk_date], "include_walks": True, "force": True})
    assert res2.status_code == 200
    # Walk list should still only contain 1 walk
    walks_list = client.get("/api/walks").json()
    matching_walks = [w for w in walks_list if w.get("garmin_activity_id") == "88990011"]
    assert len(matching_walks) == 1


def test_auto_fetch_guardrails_and_session_expiration(monkeypatch, tmp_path):
    """Test US3 (T017): 401 session expiration, 5-minute cooldown, lookback bounds clamp, and disabled settings."""
    client = TestClient(app)
    user_sub = "guardrails-user"
    app.dependency_overrides[_require_user] = lambda: {
        "sub": user_sub,
        "email": "guardrails@local",
        "name": "Guardrails User",
    }
    main.DATA_DIR = tmp_path

    recent_date = _days_ago(4)
    old_date = _days_ago(45)  # > 14 days ago

    # 1. Disabled setting check
    upsert_user_settings(
        user_sub,
        {
            "garmin_email": "guardrails@example.com",
            "auto_fetch_garmin": False,
            "max_auto_fetch_days": 14,
        },
    )

    res_disabled = client.post("/api/garmin/auto-fetch", json={"dates": [recent_date]})
    assert res_disabled.status_code == 200
    assert res_disabled.json()["status"] == "disabled"

    # Re-enable auto-fetch
    upsert_user_settings(user_sub, {"auto_fetch_garmin": True, "max_auto_fetch_days": 14})

    # 2. 401 Session Expiration & 5-minute error cooldown backoff
    mock_failing_client = MockGarminClient(fail_auth=True)

    def _mock_get_client(us, dr):
        mock_failing_client.login()
        return mock_failing_client

    monkeypatch.setattr("main._get_garmin_client", _mock_get_client)

    res_401 = client.post("/api/garmin/auto-fetch", json={"dates": [recent_date]})
    assert res_401.status_code == 401
    assert "reconnect" in res_401.json()["detail"].lower()

    # Check coverage records error and cooldown_until_utc set in future
    cov_rows = get_provider_coverage(user_sub, provider="garmin")
    assert recent_date in cov_rows
    assert cov_rows[recent_date]["status"] == "error"
    assert cov_rows[recent_date]["cooldown_until_utc"] is not None

    # Immediate second request should be skipped due to cooldown backoff
    res_cooldown = client.post("/api/garmin/auto-fetch", json={"dates": [recent_date]})
    assert res_cooldown.status_code == 200
    assert len(res_cooldown.json()["skipped_dates"]) == 1
    assert res_cooldown.json()["skipped_dates"][0]["reason"] == "cooldown_active"

    # 3. Lookback bounds clamping (max_auto_fetch_days = 14)
    res_lookback = client.post("/api/garmin/auto-fetch", json={"dates": [old_date]})
    assert res_lookback.status_code == 200
    assert len(res_lookback.json()["fetched_dates"]) == 0
    assert any(
        s["date"] == old_date and s["reason"] == "beyond_lookback_window"
        for s in res_lookback.json()["skipped_dates"]
    )


def test_auto_fetch_in_flight_deduplication_and_blank_dates(monkeypatch, tmp_path):
    """Verify POST /api/garmin/auto-fetch enforces InFlightFetchGuard and handles blank date arrays safely."""
    from telemetry.sync_service import acquire_garmin_fetch_lock

    client = TestClient(app)
    user_sub = "inflight-dedup-user"
    app.dependency_overrides[_require_user] = lambda: {
        "sub": user_sub,
        "email": "inflight@local",
        "name": "InFlight User",
    }
    main.DATA_DIR = tmp_path

    d_locked = _days_ago(3)
    upsert_user_settings(user_sub, {"garmin_email": "inflight@example.com", "auto_fetch_garmin": True})

    mock_garmin = MockGarminClient()
    monkeypatch.setattr("main._get_garmin_client", lambda us, dr: mock_garmin)

    # Blank date strings should return 200 cleanly without IndexError
    res_blank = client.post("/api/garmin/auto-fetch", json={"dates": ["  ", ""]})
    assert res_blank.status_code == 200
    assert res_blank.json()["requested_dates"] == []

    # Simulate an already in-flight fetch for d_locked
    with acquire_garmin_fetch_lock(user_sub, d_locked, provider="garmin") as acquired:
        assert acquired is True
        # Daily analysis reports d_locked in in_progress_dates
        daily_res = client.get(f"/api/daily/{d_locked}/analysis")
        assert daily_res.status_code == 200
        assert d_locked in daily_res.json()["garmin_sync_status"]["in_progress_dates"]

        # Overlapping auto-fetch skips d_locked with reason "in_progress" and 0 upstream calls
        res_dup = client.post("/api/garmin/auto-fetch", json={"dates": [d_locked]})
        assert res_dup.status_code == 200
        dup_data = res_dup.json()
        assert dup_data["fetched_dates"] == []
        assert any(s["date"] == d_locked and s["reason"] == "in_progress" for s in dup_data["skipped_dates"])
        assert len(mock_garmin.calls) == 0


def test_auto_fetch_rate_limit_429_and_transient_5xx_not_cached_empty(monkeypatch, tmp_path):
    """Verify 429 triggers HTTP 429 + cooldown, and 5xx does NOT permanently negative-cache as 'empty'."""
    client = TestClient(app)
    user_sub = "upstream-err-user"
    app.dependency_overrides[_require_user] = lambda: {
        "sub": user_sub,
        "email": "err@local",
        "name": "Error User",
    }
    main.DATA_DIR = tmp_path

    d_429 = _days_ago(4)
    d_503 = _days_ago(5)
    upsert_user_settings(user_sub, {"garmin_email": "err@example.com", "auto_fetch_garmin": True})

    class RateLimitedGarminClient(MockGarminClient):
        def get_steps_data(self, date_str: str) -> list[dict]:
            raise RuntimeError("429 Too Many Requests: Rate limit exceeded")

    monkeypatch.setattr("main._get_garmin_client", lambda us, dr: RateLimitedGarminClient())
    res_429 = client.post("/api/garmin/auto-fetch", json={"dates": [d_429], "include_walks": False})
    assert res_429.status_code == 429
    cov_429 = get_provider_coverage(user_sub, provider="garmin", dates=[d_429])
    assert cov_429[d_429]["status"] == "error"
    assert cov_429[d_429]["cooldown_until_utc"] is not None

    class ServerErrorGarminClient(MockGarminClient):
        def get_steps_data(self, date_str: str) -> list[dict]:
            raise RuntimeError("503 Service Unavailable")

        def get_stats(self, date_str: str) -> dict:
            raise RuntimeError("503 Service Unavailable")

    monkeypatch.setattr("main._get_garmin_client", lambda us, dr: ServerErrorGarminClient())
    res_503 = client.post("/api/garmin/auto-fetch", json={"dates": [d_503], "include_walks": False})
    assert res_503.status_code == 200
    assert d_503 not in res_503.json()["fetched_dates"]
    cov_503 = get_provider_coverage(user_sub, provider="garmin", dates=[d_503])
    assert cov_503[d_503]["status"] == "error"
    assert cov_503[d_503]["cooldown_until_utc"] is not None


def test_coverage_endpoint_respects_user_max_lookback(tmp_path):
    """Verify GET /api/garmin/coverage applies the user's configured max_auto_fetch_days."""
    client = TestClient(app)
    user_sub = "coverage-lookback-user"
    app.dependency_overrides[_require_user] = lambda: {
        "sub": user_sub,
        "email": "lookback@local",
        "name": "Lookback User",
    }
    main.DATA_DIR = tmp_path

    d_ten_ago = _days_ago(10)
    upsert_user_settings(user_sub, {"garmin_email": "lookback@example.com", "max_auto_fetch_days": 7})
    r1 = client.get(f"/api/garmin/coverage?start_date={d_ten_ago}")
    assert r1.status_code == 200
    assert r1.json()["missing_dates"] == []

    upsert_user_settings(user_sub, {"max_auto_fetch_days": 30})
    r2 = client.get(f"/api/garmin/coverage?start_date={d_ten_ago}")
    assert r2.status_code == 200
    assert r2.json()["missing_dates"] == [d_ten_ago]
