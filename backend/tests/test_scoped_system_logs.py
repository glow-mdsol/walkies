import os
import sys
from pathlib import Path
import pytest
from fastapi.testclient import TestClient

# Resolve import paths by adding the backend directory to sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

TEST_DB_FILE = Path(__file__).resolve().parent / "test_analytics_scoped_logs.sqlite3"
os.environ['ANALYTICS_DB_URL'] = f"sqlite:///{TEST_DB_FILE.as_posix()}"
os.environ['WALKIES_DEV_BYPASS_AUTH'] = '1'

from analytics.db import (
    init_analytics_db,
    insert_system_log,
    query_system_logs,
    get_logs_summary,
    clear_system_logs,
    get_user_settings,
    upsert_user_settings,
    analytics_conn,
)
import main
from main import app


@pytest.fixture(autouse=True)
def setup_test_db(monkeypatch, tmp_path):
    monkeypatch.setenv("WALKIES_DEV_BYPASS_AUTH", "1")
    main.DEV_BYPASS_AUTH = True

    test_db_path = tmp_path / "test_scoped_analytics.sqlite3"
    monkeypatch.setattr("analytics.db.ANALYTICS_DB_PATH", test_db_path)
    from analytics.adapter import build_analytics_adapter
    monkeypatch.setattr("analytics.db.ANALYTICS_ADAPTER", build_analytics_adapter(test_db_path))

    init_analytics_db()
    clear_system_logs()
    app.dependency_overrides.clear()
    yield
    app.dependency_overrides.clear()


@pytest.fixture
def seed_multi_user_logs():
    """Seeds logs for Alice, Bob, and unassociated platform/system logs (user_sub=None)."""
    # Alice's logs
    id_alice_1 = insert_system_log(
        level="INFO",
        category="sync",
        service="garmin",
        message="Alice Garmin sync completed: 96 epochs",
        user_sub="user-alice",
    )
    id_alice_2 = insert_system_log(
        level="ERROR",
        category="auth",
        service="carelink",
        message="Alice CareLink token expired",
        user_sub="user-alice",
        is_auth_issue=True,
    )

    # Bob's logs
    id_bob_1 = insert_system_log(
        level="INFO",
        category="sync",
        service="dexcom",
        message="Bob Dexcom readings fetched",
        user_sub="user-bob",
    )
    id_bob_2 = insert_system_log(
        level="WARNING",
        category="connection",
        service="garmin",
        message="Bob Garmin connection timeout",
        user_sub="user-bob",
        is_connection_issue=True,
    )

    # Unassociated system/platform logs (pre-auth / server events)
    id_sys_1 = insert_system_log(
        level="INFO",
        category="system",
        service="server",
        message="Walkies backend server initialized",
        user_sub=None,
    )
    id_sys_2 = insert_system_log(
        level="WARNING",
        category="system",
        service="analytics",
        message="Background epoch cleanup cycle completed",
        user_sub=None,
    )

    return {
        "alice": [id_alice_1, id_alice_2],
        "bob": [id_bob_1, id_bob_2],
        "system": [id_sys_1, id_sys_2],
    }


def test_test_scaffolding_fixture(seed_multi_user_logs):
    """Verify that test scaffolding successfully seeds logs and initializes the schema."""
    with analytics_conn() as conn:
        count = conn.execute("SELECT COUNT(*) FROM system_logs").fetchone()[0]
    assert count == 6


# =========================================================================
# User Story 1 (P1 MVP): Standard User Log Isolation & Tamper Resistance
# =========================================================================

def test_standard_user_db_query_isolation(seed_multi_user_logs):
    """SC-001 / SC-002: Ensure querying logs for a standard user returns exclusively their logs."""
    alice_logs, total_alice = query_system_logs(user_sub="user-alice")
    assert total_alice == 2
    assert len(alice_logs) == 2
    assert all(log["user_sub"] == "user-alice" for log in alice_logs)

    bob_logs, total_bob = query_system_logs(user_sub="user-bob")
    assert total_bob == 2
    assert len(bob_logs) == 2
    assert all(log["user_sub"] == "user-bob" for log in bob_logs)


def test_standard_user_db_summary_scoping(seed_multi_user_logs):
    """Ensure summary metric counts are strictly scoped to the user without leakage."""
    alice_summary = get_logs_summary(user_sub="user-alice")
    assert alice_summary["total_logs"] == 2
    assert alice_summary["auth_issues_count"] == 1
    assert alice_summary["error_count"] == 1
    assert alice_summary["warning_count"] == 0
    assert alice_summary["connection_issues_count"] == 0

    bob_summary = get_logs_summary(user_sub="user-bob")
    assert bob_summary["total_logs"] == 2
    assert bob_summary["auth_issues_count"] == 0
    assert bob_summary["error_count"] == 0
    assert bob_summary["warning_count"] == 1
    assert bob_summary["connection_issues_count"] == 1


def test_standard_user_db_clear_scoping(seed_multi_user_logs):
    """Ensure clearing logs as a standard user only removes their own entries."""
    cleared = clear_system_logs(user_sub="user-alice")
    assert cleared == 2

    # Alice has 0 logs
    alice_logs, total_alice = query_system_logs(user_sub="user-alice")
    assert total_alice == 0
    assert len(alice_logs) == 0

    # Bob still has his 2 logs
    bob_logs, total_bob = query_system_logs(user_sub="user-bob")
    assert total_bob == 2

    # System logs still exist (2 remaining)
    with analytics_conn() as conn:
        count = conn.execute("SELECT COUNT(*) FROM system_logs WHERE user_sub IS NULL").fetchone()[0]
    assert count == 2


def test_standard_user_api_get_logs_isolation(seed_multi_user_logs):
    """API test: Standard user receives only their logs and is_admin=False in response."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "user-alice",
        "email": "alice@local",
        "name": "Alice",
        "is_admin": False,
    }
    client = TestClient(app)
    response = client.get("/api/system/logs")
    assert response.status_code == 200
    data = response.json()
    assert data["is_admin"] is False
    assert data["total"] == 2
    assert len(data["logs"]) == 2
    assert all(log["user_sub"] == "user-alice" for log in data["logs"])
    assert data["summary"]["total_logs"] == 2
    assert data["summary"]["auth_issues_count"] == 1


def test_standard_user_api_tamper_resistance_target_user(seed_multi_user_logs):
    """API test: Supplying target_user_sub is ignored for standard users."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "user-alice",
        "email": "alice@local",
        "name": "Alice",
        "is_admin": False,
    }
    client = TestClient(app)
    # Alice attempts to inspect Bob's logs
    response = client.get("/api/system/logs?target_user_sub=user-bob")
    assert response.status_code == 200
    data = response.json()
    # Response must still be scoped strictly to Alice
    assert data["total"] == 2
    assert all(log["user_sub"] == "user-alice" for log in data["logs"])


def test_standard_user_api_tamper_resistance_clear(seed_multi_user_logs):
    """API test: Attempting all_users=true or target_user_sub is ignored for non-admins."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "user-alice",
        "email": "alice@local",
        "name": "Alice",
        "is_admin": False,
    }
    client = TestClient(app)
    # Alice attempts to clear Bob's logs or all users' logs
    response = client.post(
        "/api/system/logs/clear",
        json={"all_users": True, "target_user_sub": "user-bob"},
    )
    assert response.status_code == 200
    assert response.json()["cleared_count"] == 2

    # Check that Bob's logs and system logs are intact
    bob_logs, total_bob = query_system_logs(user_sub="user-bob")
    assert total_bob == 2

    with analytics_conn() as conn:
        count = conn.execute("SELECT COUNT(*) FROM system_logs WHERE user_sub IS NULL").fetchone()[0]
    assert count == 2


# =========================================================================
# User Story 2 (P2): Administrator System Log Access & Global Clearing
# =========================================================================

def test_admin_cross_user_log_queries(seed_multi_user_logs):
    """Admin callers can retrieve all system logs across all users and system events."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "admin-carol",
        "email": "carol@admin.local",
        "name": "Carol Admin",
        "is_admin": True,
    }
    client = TestClient(app)
    response = client.get("/api/system/logs")
    assert response.status_code == 200
    data = response.json()
    assert data["is_admin"] is True
    assert data["total"] == 6
    assert len(data["logs"]) == 6
    assert data["summary"]["total_logs"] == 6


def test_admin_target_user_filter(seed_multi_user_logs):
    """Admin callers can filter logs to a specific target user."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "admin-carol",
        "email": "carol@admin.local",
        "name": "Carol Admin",
        "is_admin": True,
    }
    client = TestClient(app)
    response = client.get("/api/system/logs?target_user_sub=user-bob")
    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 2
    assert len(data["logs"]) == 2
    assert all(log["user_sub"] == "user-bob" for log in data["logs"])
    assert data["summary"]["total_logs"] == 2


def test_admin_unscoped_system_log_filter(seed_multi_user_logs):
    """Admin callers can filter logs specifically to platform/system events (user_sub IS NULL)."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "admin-carol",
        "email": "carol@admin.local",
        "name": "Carol Admin",
        "is_admin": True,
    }
    client = TestClient(app)
    response = client.get("/api/system/logs?target_user_sub=system")
    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 2
    assert len(data["logs"]) == 2
    assert all(log["user_sub"] is None for log in data["logs"])
    assert data["summary"]["total_logs"] == 2


def test_admin_clear_target_user(seed_multi_user_logs):
    """Admin callers can delete logs for a specific target user."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "admin-carol",
        "email": "carol@admin.local",
        "name": "Carol Admin",
        "is_admin": True,
    }
    client = TestClient(app)
    response = client.post("/api/system/logs/clear", json={"target_user_sub": "user-bob"})
    assert response.status_code == 200
    assert response.json()["cleared_count"] == 2

    # Verify Bob has 0 logs left
    bob_logs, total_bob = query_system_logs(user_sub="user-bob")
    assert total_bob == 0

    # Verify Alice has 2 logs left and system has 2 logs left
    alice_logs, total_alice = query_system_logs(user_sub="user-alice")
    assert total_alice == 2
    with analytics_conn() as conn:
        sys_count = conn.execute("SELECT COUNT(*) FROM system_logs WHERE user_sub IS NULL").fetchone()[0]
    assert sys_count == 2


def test_admin_clear_all_users(seed_multi_user_logs):
    """Admin callers can globally clear all logs across users and system events."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "admin-carol",
        "email": "carol@admin.local",
        "name": "Carol Admin",
        "is_admin": True,
    }
    client = TestClient(app)
    response = client.post("/api/system/logs/clear", json={"all_users": True})
    assert response.status_code == 200
    assert response.json()["cleared_count"] == 6

    # Verify previous logs were cleared and an audit event was logged
    with analytics_conn() as conn:
        rows = conn.execute("SELECT message, user_sub FROM system_logs").fetchall()
    assert len(rows) == 1
    assert "cleared 6 system logs" in rows[0][0]
    assert rows[0][1] == "admin-carol"


# =========================================================================
# User Story 3 (P3): Role Designation & Privilege Escalation Defense
# =========================================================================

def test_user_settings_role_reporting():
    """GET /api/user/settings accurately reports is_admin status for standard and admin callers."""
    # Standard user
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "user-alice",
        "email": "alice@local",
        "name": "Alice",
        "is_admin": False,
    }
    client = TestClient(app)
    resp = client.get("/api/user/settings")
    assert resp.status_code == 200
    assert resp.json().get("is_admin") is False

    # Admin user
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "admin-carol",
        "email": "carol@admin.local",
        "name": "Carol Admin",
        "is_admin": True,
    }
    resp = client.get("/api/user/settings")
    assert resp.status_code == 200
    assert resp.json().get("is_admin") is True


def test_user_settings_privilege_escalation_rejection():
    """POST /api/user/settings ignores is_admin elevation attempts by non-admin callers."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "user-alice",
        "email": "alice@local",
        "name": "Alice",
        "is_admin": False,
    }
    client = TestClient(app)

    # Alice attempts to elevate herself to admin
    resp = client.post("/api/user/settings", json={"is_admin": True, "glucose_unit": "mg/dL"})
    assert resp.status_code == 200

    # Verify Alice is still NOT an admin
    alice_settings = get_user_settings("user-alice")
    assert alice_settings is not None
    assert alice_settings["is_admin"] is False
    assert alice_settings["glucose_unit"] == "mg/dL"

    # API GET confirms is_admin is False
    get_resp = client.get("/api/user/settings")
    assert get_resp.json().get("is_admin") is False


def test_admin_cross_user_query_creates_audit_log(seed_multi_user_logs):
    """T016: Admin cross-user log queries record an audit event attributed to the admin."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "admin-carol",
        "email": "carol@admin.local",
        "name": "Carol Admin",
        "is_admin": True,
    }
    client = TestClient(app)
    resp = client.get("/api/system/logs?target_user_sub=user-bob")
    assert resp.status_code == 200
    assert resp.json()["total"] == 2

    carol_logs, total_carol = query_system_logs(user_sub="admin-carol")
    assert total_carol == 1
    assert carol_logs[0]["service"] == "admin"
    assert "user-bob" in carol_logs[0]["message"]


def test_auto_fetch_logs_attributed_to_standard_user():
    """Ensure Garmin auto-fetch diagnostic logs are stamped with user_sub and visible to standard users."""
    app.dependency_overrides[main._require_user] = lambda: {
        "sub": "user-alice",
        "email": "alice@local",
        "name": "Alice",
        "is_admin": False,
    }
    upsert_user_settings(
        "user-alice",
        {"garmin_email": "alice@garmin.com", "auto_fetch_garmin": False},
    )
    client = TestClient(app)
    resp = client.post("/api/garmin/auto-fetch", json={"dates": ["2026-11-25"]})
    assert resp.status_code == 200
    assert resp.json()["status"] == "disabled"

    logs_resp = client.get("/api/system/logs")
    assert logs_resp.status_code == 200
    data = logs_resp.json()
    assert data["total"] >= 1
    assert any("Auto-fetch Garmin skipped" in log["message"] and log["user_sub"] == "user-alice" for log in data["logs"])
