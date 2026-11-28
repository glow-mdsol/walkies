# Quickstart Validation Guide: Scoped System Logs and Role-Based Access Control

**Feature**: `003-scoped-system-logs`  
**Date**: 2026-10-26  
**Status**: Completed  

---

## 1. Prerequisites & Environment Setup

- Python 3.12+ managed via `uv` in `backend/`
- Node.js 18+ and npm in `frontend/`
- Local testing uses `WALKIES_DEV_BYPASS_AUTH=1` to simulate authenticated users without live Google OAuth credentials.
- `WALKIES_DEV_ADMIN=1` can be set to simulate an administrator in dev mode.

---

## 2. Automated Test Execution

Execute the backend test suite verifying scoped log access and role enforcement:

```bash
# Run scoped system logs test suite
backend\.venv\Scripts\python.exe -c "import pytest; exit(pytest.main(['backend/tests/test_scoped_system_logs.py', '-v']))"
```

Verify frontend production build:

```bash
npm --prefix frontend run build
```

---

## 3. End-to-End Validation Scenarios

### Scenario 1: Standard User Log Isolation (`SC-001`)
1. **Setup**: Seed 3 log events:
   - Log 1: `user_sub="user-alice"` ("Alice Garmin Sync")
   - Log 2: `user_sub="user-bob"` ("Bob CareLink Sync")
   - Log 3: `user_sub=None` ("Server startup")
2. **Action**: Authenticate as `user-alice` (`is_admin=False`) and query `GET /api/system/logs`.
3. **Outcome**:
   - `logs` contains ONLY Log 1 ("Alice Garmin Sync").
   - Log 2 and Log 3 are NOT in the response.
   - `summary.total` equals `1`.

### Scenario 2: Tamper Resistance (`SC-002`)
1. **Action**: Authenticate as `user-alice` (`is_admin=False`) and send `GET /api/system/logs?target_user_sub=user-bob`.
2. **Outcome**:
   - The query ignores `user-bob` and still returns ONLY Log 1 for `user-alice`.
3. **Action**: Send `POST /api/system/logs/clear` with `{"all_users": true, "target_user_sub": "user-bob"}` as `user-alice`.
4. **Outcome**:
   - Only `user-alice` logs are cleared. Log 2 (Bob) and Log 3 (Server startup) remain untouched.

### Scenario 3: Administrator Global Log Access (`SC-003`)
1. **Setup**: Authenticate as an admin user (`is_admin=True`).
2. **Action**: Send `GET /api/system/logs`.
3. **Outcome**:
   - Returns all 3 logs (Alice, Bob, and unassociated Server startup).
   - `summary.total` equals `3`.
4. **Action**: Send `GET /api/system/logs?target_user_sub=user-bob`.
5. **Outcome**:
   - Returns ONLY Log 2 ("Bob CareLink Sync").

### Scenario 4: Administrator Global Clear (`SC-002`)
1. **Setup**: Authenticate as an admin user (`is_admin=True`).
2. **Action**: Send `POST /api/system/logs/clear` with `{"all_users": true}`.
3. **Outcome**:
   - Clears all log records across all users and system events.

### Scenario 5: Privilege Escalation Prevention
1. **Setup**: Authenticate as `user-alice` (`is_admin=False`).
2. **Action**: Send `POST /api/user/settings` with `{"is_admin": true}`.
3. **Outcome**:
   - Settings are updated, but `is_admin` remains `false`.
   - Caller cannot elevate to administrator.
