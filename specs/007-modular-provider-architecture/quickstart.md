# Quickstart & Verification: Modular Provider Integration Architecture

**Feature Branch**: `007-modular-provider-architecture`  
**Date**: 2026-12-20

## 1. How to Add a New Provider (3-Step Developer Flow)

1. Create `backend/telemetry/providers/<new_id>/` with:
   - `client.py` (upstream API / file reader)
   - `normalizer.py` (canonical `mmol/L` / UTC / sport normalization)
   - `adapter.py` (subclass of `ProviderAdapter` declaring `manifest` and implementing `connect`, `sync`, `disconnect`, and/or `detect_csv`/`parse_csv`)
2. Register `registry.register(MyNewAdapter())` in `backend/telemetry/providers/__init__.py`.
3. Add a mocked pytest file under `backend/tests/test_<new_id>_provider.py`.

No edits required to `backend/main.py`, `backend/analytics/db.py`, `backend/telemetry/providers/router.py`, `frontend/src/components/SyncDrawer.jsx`, `frontend/src/components/UserSettings.jsx`, or `frontend/src/components/UploadForm.jsx`.

---

## 2. Automated Verification Gates

```bash
# 1. Backend test suite (all existing 108 tests + new modular provider tests)
uv run --directory backend pytest -v

# 2. Backend linter (zero errors)
uv run --project backend --group dev ruff check backend/

# 3. Frontend linter (zero errors)
npm --prefix frontend run lint

# 4. Frontend production build (zero errors)
npm --prefix frontend run build
```

## 3. Manual Smoke Checks (`task dev` with `WALKIES_DEV_BYPASS_AUTH=1`)

1. Open **Sync Drawer** → verify Garmin Connect, Medtronic CareLink, and Dexcom Share render from `GET /api/providers` (Tandem does not clutter cloud sync because it is `csv_only`).
2. Open **Settings → Integrations** → verify all cloud providers render their manifest-driven Connect / Reconnect / Disconnect controls cleanly in Light and Dark mode.
3. Open **Lifestyle → + Import CGM CSV** → verify format dropdown lists Auto-Detect + CareLink + Dexcom Clarity + Tandem t:connect dynamically from `GET /api/providers`.
4. Trigger a `401` on CareLink, Dexcom, or Garmin → verify `Session Expired` badge, top alert banner, and 1-click **Reconnect** work uniformly for all cloud providers.
