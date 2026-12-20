"""Contract, lifecycle, tenant-isolation, and plugin-extensibility tests for the modular provider architecture."""

from __future__ import annotations

import json
import sys
import types
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import main
from analytics import (
    clear_provider_connection,
    get_glycemic_events_for_window,
    get_provider_connection,
    upsert_glycemic_events,
    upsert_provider_connection,
    upsert_user_settings,
)
from telemetry.providers import (
    CsvImportResult,
    ProviderAdapter,
    ProviderAuthError,
    ProviderContext,
    ProviderManifest,
    ProviderStatus,
    SyncResult,
    default_registry,
)


@pytest.fixture(autouse=True)
def _restore_dependency_overrides():
    prev = dict(main.app.dependency_overrides)
    yield
    main.app.dependency_overrides.clear()
    main.app.dependency_overrides.update(prev)


def _use_user(monkeypatch, tmp_path: Path, user_sub: str) -> Path:
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(main, "DATA_DIR", data_dir)
    main.app.dependency_overrides[main._require_user] = lambda: {
        "sub": user_sub,
        "email": f"{user_sub}@example.com",
    }
    return data_dir


def test_list_providers_returns_all_four_default_manifests(monkeypatch, tmp_path):
    user_sub = "provider-list-user"
    _use_user(monkeypatch, tmp_path, user_sub)
    client = TestClient(main.app)

    res = client.get("/api/providers")
    assert res.status_code == 200
    body = res.json()
    providers = {p["id"]: p for p in body["providers"]}

    assert set(providers.keys()) >= {"garmin", "carelink", "dexcom", "tandem"}
    assert providers["garmin"]["auth_flow"] == "credentials_mfa"
    assert "cloud_sync" in providers["garmin"]["capabilities"]
    assert providers["carelink"]["auth_flow"] == "token_upload"
    assert "csv_import" in providers["carelink"]["capabilities"]
    assert providers["dexcom"]["auth_flow"] == "credentials_region"
    assert len(providers["dexcom"]["regions"]) == 2
    assert providers["tandem"]["auth_flow"] == "csv_only"
    assert "csv_import" in providers["tandem"]["capabilities"]
    assert "cloud_sync" not in providers["tandem"]["capabilities"]

    for pid in ("garmin", "carelink", "dexcom", "tandem"):
        assert providers[pid]["status"] == "disconnected"
        assert providers[pid]["connected"] is False
        assert providers[pid]["session_expired"] is False


def test_unknown_and_csv_only_provider_error_contracts(monkeypatch, tmp_path):
    _use_user(monkeypatch, tmp_path, "provider-errors-user")
    client = TestClient(main.app)

    # Unknown provider -> 404
    assert client.post("/api/providers/unknown_vendor/connect", json={}).status_code == 404
    assert client.post("/api/providers/unknown_vendor/sync", json={}).status_code == 404
    assert client.post("/api/providers/unknown_vendor/disconnect").status_code == 404

    # CSV-only provider (tandem) -> 400 on cloud connect/sync
    r_conn = client.post("/api/providers/tandem/connect", json={})
    assert r_conn.status_code == 400
    r_sync = client.post("/api/providers/tandem/sync", json={})
    assert r_sync.status_code == 400


def test_synthetic_provider_plugin_works_end_to_end_without_core_edits(monkeypatch, tmp_path):
    """Registering a brand-new ProviderAdapter unlocks /api/providers/* and /api/telemetry/import automatically."""
    user_sub = "synthetic-plugin-user"
    _use_user(monkeypatch, tmp_path, user_sub)

    class MockCgmAdapter(ProviderAdapter):
        manifest = ProviderManifest(
            id="mock_cgm",
            display_name="Mock CGM Cloud",
            category="cgm",
            description="Synthetic test CGM plugin.",
            auth_flow="credentials",
            capabilities=("cloud_sync", "cgm", "csv_import"),
            supports_date_range=True,
            csv_format_label="Mock CGM CSV",
        )

        def __init__(self) -> None:
            self.fail_next_sync_auth = False

        def get_status(self, ctx: ProviderContext) -> ProviderStatus:
            conn = get_provider_connection(ctx.user_sub, self.manifest.id)
            if not conn or conn.get("status") == "disconnected":
                return ProviderStatus(provider_id=self.manifest.id, status="disconnected")
            return ProviderStatus(
                provider_id=self.manifest.id,
                status=conn["status"],
                account_label=conn.get("account_label"),
                last_sync_at=conn.get("last_sync_at"),
                session_expired_at=conn.get("session_expired_at"),
                error_message=conn.get("error_message"),
            )

        def connect(
            self,
            ctx: ProviderContext,
            payload: dict[str, Any] | None = None,
            file_bytes: bytes | None = None,
            filename: str | None = None,
        ) -> dict[str, Any]:
            _ = (file_bytes, filename)
            email = (payload or {}).get("email", "mock@example.com")
            upsert_provider_connection(
                ctx.user_sub,
                self.manifest.id,
                status="connected",
                account_label=email,
                session_expired_at=None,
                error_message=None,
            )
            return {"status": "success", "provider_id": self.manifest.id, "account_label": email}

        def sync(self, ctx: ProviderContext, options: dict[str, Any] | None = None) -> SyncResult:
            _ = options
            if self.fail_next_sync_auth:
                raise ProviderAuthError("Mock CGM token expired")
            ev = {
                "timestamp_utc": "2026-10-15T10:00:00Z",
                "local_date": "2026-10-15",
                "event_type": "cgm",
                "bg_mmol": 5.8,
                "source_provider": self.manifest.id,
            }
            count = upsert_glycemic_events(ctx.user_sub, [ev])
            now_iso = datetime.now(timezone.utc).isoformat()
            upsert_provider_connection(
                ctx.user_sub,
                self.manifest.id,
                status="connected",
                last_sync_at=now_iso,
                session_expired_at=None,
                error_message=None,
            )
            return SyncResult(provider_id=self.manifest.id, days_synced=1, events_upserted=count)

        def disconnect(self, ctx: ProviderContext) -> None:
            clear_provider_connection(ctx.user_sub, self.manifest.id)

        def detect_csv(self, csv_text: str) -> bool:
            return "mock_cgm_magic_header" in csv_text.lower()

        def parse_csv(self, csv_text: str, tz_offset_mins: int = 0) -> CsvImportResult:
            _ = (csv_text, tz_offset_mins)
            return CsvImportResult(
                provider_id=self.manifest.id,
                source_unit="mmol/L",
                events=[
                    {
                        "timestamp_utc": "2026-10-16T08:30:00Z",
                        "local_date": "2026-10-16",
                        "event_type": "cgm",
                        "bg_mmol": 6.4,
                        "source_provider": self.manifest.id,
                    }
                ],
            )

    adapter = MockCgmAdapter()
    default_registry.register(adapter)
    try:
        client = TestClient(main.app)

        # 1. Discovery
        listed = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}
        assert "mock_cgm" in listed
        assert listed["mock_cgm"]["status"] == "disconnected"

        # 2. Connect
        r_conn = client.post("/api/providers/mock_cgm/connect", json={"email": "plugin@test.dev", "password": "pw"})
        assert r_conn.status_code == 200
        assert r_conn.json()["account_label"] == "plugin@test.dev"

        # 3. Sync + dynamic source_provider DB persistence
        r_sync = client.post("/api/providers/mock_cgm/sync", json={})
        assert r_sync.status_code == 200
        assert r_sync.json()["events_upserted"] == 1
        stored = get_glycemic_events_for_window(user_sub, "2026-10-15T00:00:00Z", "2026-10-15T23:59:59Z")
        assert any(e["source_provider"] == "mock_cgm" and pytest.approx(e["bg_mmol"], 0.01) == 5.8 for e in stored)

        # 4. Uniform 401 session expiry handling in generic router
        adapter.fail_next_sync_auth = True
        r_exp = client.post("/api/providers/mock_cgm/sync", json={})
        assert r_exp.status_code == 401
        listed_exp = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}
        assert listed_exp["mock_cgm"]["status"] == "expired"
        assert listed_exp["mock_cgm"]["session_expired"] is True

        # 5. Reconnect clears expired state
        adapter.fail_next_sync_auth = False
        assert client.post("/api/providers/mock_cgm/connect", json={"email": "plugin@test.dev"}).status_code == 200
        listed_ok = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}
        assert listed_ok["mock_cgm"]["status"] == "connected"
        assert listed_ok["mock_cgm"]["session_expired"] is False

        # 6. Registry-backed CSV auto-detection via /api/telemetry/import
        csv_bytes = b"mock_cgm_magic_header,glucose\n2026-10-16T08:30:00Z,6.4\n"
        r_csv = client.post(
            "/api/telemetry/import",
            data={"provider": "auto", "tz_offset_mins": "0"},
            files={"file": ("mock.csv", csv_bytes, "text/csv")},
        )
        assert r_csv.status_code == 200
        assert r_csv.json()["detected_provider"] == "mock_cgm"
        assert r_csv.json()["events_ingested"] == 1

        # 7. Disconnect
        r_disc = client.post("/api/providers/mock_cgm/disconnect")
        assert r_disc.status_code == 200
        listed_disc = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}
        assert listed_disc["mock_cgm"]["status"] == "disconnected"
    finally:
        default_registry.unregister("mock_cgm")
        clear_provider_connection(user_sub, "mock_cgm")


def test_carelink_uniform_expiry_reconnect_and_disconnect(monkeypatch, tmp_path):
    user_sub = "carelink-lifecycle-user"
    data_dir = _use_user(monkeypatch, tmp_path, user_sub)
    upsert_user_settings(user_sub, {"carelink_email": None})

    fail_sync = {"should_fail": False}

    class FakeCareLinkClient:
        def __init__(self, tokenFile=None):
            self.tokenFile = tokenFile

        def init(self):
            return not fail_sync["should_fail"]

        def _get_access_token_payload(self, _token_data):
            return {"token_details": {"preferred_username": "cl_user@example.com"}}

        def getRecentData(self):
            return {"patientData": {"sgs": [], "markers": []}}

    fake_mod = types.ModuleType("carelink_client2")
    fake_mod.CareLinkClient = FakeCareLinkClient
    monkeypatch.setitem(sys.modules, "carelink_client2", fake_mod)

    client = TestClient(main.app)
    token_json = json.dumps({
        "access_token": "tok_a",
        "refresh_token": "tok_r",
        "scope": "openid",
        "client_id": "cid",
    }).encode("utf-8")

    # Connect via generic endpoint
    r_conn = client.post(
        "/api/providers/carelink/connect",
        files={"file": ("logindata.json", token_json, "application/json")},
    )
    assert r_conn.status_code == 200
    assert r_conn.json()["account_label"] == "cl_user@example.com"
    assert (data_dir / user_sub / ".carelink" / "logindata.json").exists()

    # Upstream auth failure marks CareLink expired & returns 401
    fail_sync["should_fail"] = True
    r_fail = client.post("/api/providers/carelink/sync", json={})
    assert r_fail.status_code == 401
    cl_status = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}["carelink"]
    assert cl_status["status"] == "expired"
    assert cl_status["session_expired"] is True

    # Reconnect clears expired state
    fail_sync["should_fail"] = False
    r_reconn = client.post(
        "/api/providers/carelink/connect",
        files={"file": ("logindata.json", token_json, "application/json")},
    )
    assert r_reconn.status_code == 200
    cl_ok = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}["carelink"]
    assert cl_ok["status"] == "connected"
    assert cl_ok["session_expired"] is False

    # Disconnect deletes token directory & marks disconnected
    r_disc = client.post("/api/providers/carelink/disconnect")
    assert r_disc.status_code == 200
    assert not (data_dir / user_sub / ".carelink").exists()
    cl_disc = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}["carelink"]
    assert cl_disc["status"] == "disconnected"


def test_dexcom_uniform_expiry_reconnect_and_disconnect(monkeypatch, tmp_path):
    user_sub = "dexcom-lifecycle-user"
    data_dir = _use_user(monkeypatch, tmp_path, user_sub)
    upsert_user_settings(user_sub, {"dexcom_username": None})

    fail_fetch = {"should_fail": False}

    class FakeDexcomShareClient:
        def __init__(self, username=None, password=None, region="ous", token_path=None):
            self.token_path = Path(token_path) if token_path else None
            self.region = region

        def authenticate(self):
            if self.token_path:
                self.token_path.parent.mkdir(parents=True, exist_ok=True)
                self.token_path.write_text(json.dumps({"session_id": "sess-123", "region": self.region}), encoding="utf-8")
            return "sess-123"

        def fetch_glucose_readings(self, **_kwargs):
            if fail_fetch["should_fail"]:
                raise RuntimeError("401 SessionIdNotFound")
            return []

    with patch("telemetry.providers.dexcom.adapter.DexcomShareClient", FakeDexcomShareClient):
        client = TestClient(main.app)

        # Connect
        r_conn = client.post(
            "/api/providers/dexcom/connect",
            json={"username": "dex_user", "password": "secret", "region": "us"},
        )
        assert r_conn.status_code == 200
        assert r_conn.json()["region"] == "us"
        assert (data_dir / user_sub / ".dexcom" / "session.json").exists()

        # Sync failure -> 401 + expired
        fail_fetch["should_fail"] = True
        r_fail = client.post("/api/providers/dexcom/sync", json={})
        assert r_fail.status_code == 401
        dx_exp = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}["dexcom"]
        assert dx_exp["status"] == "expired"
        assert dx_exp["session_expired"] is True
        assert dx_exp["config"]["region"] == "us"

        # Reconnect clears expiry
        fail_fetch["should_fail"] = False
        r_reconn = client.post(
            "/api/providers/dexcom/connect",
            json={"username": "dex_user", "password": "secret", "region": "us"},
        )
        assert r_reconn.status_code == 200
        dx_ok = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}["dexcom"]
        assert dx_ok["status"] == "connected"
        assert dx_ok["session_expired"] is False

        # Disconnect deletes tokenstore
        r_disc = client.post("/api/providers/dexcom/disconnect")
        assert r_disc.status_code == 200
        assert not (data_dir / user_sub / ".dexcom").exists()
        dx_disc = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}["dexcom"]
        assert dx_disc["status"] == "disconnected"


def test_provider_status_strict_tenant_isolation(monkeypatch, tmp_path):
    user_a = "tenant-iso-a"
    user_b = "tenant-iso-b"
    _use_user(monkeypatch, tmp_path, user_a)

    upsert_user_settings(user_a, {"garmin_email": "alice@garmin.example"})
    upsert_provider_connection(user_a, "garmin", status="expired", account_label="alice@garmin.example", error_message="Expired")
    upsert_user_settings(user_b, {"garmin_email": None})
    clear_provider_connection(user_b, "garmin")

    client = TestClient(main.app)
    a_garmin = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}["garmin"]
    assert a_garmin["status"] == "expired"
    assert a_garmin["account_label"] == "alice@garmin.example"

    # Switch to tenant B — must never see tenant A's connection or expiry
    main.app.dependency_overrides[main._require_user] = lambda: {
        "sub": user_b,
        "email": f"{user_b}@example.com",
    }
    b_garmin = {p["id"]: p for p in client.get("/api/providers").json()["providers"]}["garmin"]
    assert b_garmin["status"] == "disconnected"
    assert b_garmin["account_label"] is None
    assert b_garmin["session_expired"] is False
