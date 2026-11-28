# Quickstart Validation Guide: Automatic Historical Garmin Data Fetching

**Feature**: `002-auto-fetch-garmin-history`  
**Date**: 2026-10-25  
**Status**: Completed  

---

## 1. Overview & Prerequisites

This guide outlines end-to-end runnable scenarios to validate automatic historical Garmin data retrieval, negative caching, and UI coordination.

### Prerequisites

- Python 3.12+ managed via `uv` in `backend/`
- Node.js 18+ and npm in `frontend/`
- Local testing uses `WALKIES_DEV_BYPASS_AUTH=1` to simulate authenticated users without live Google OAuth credentials.

---

## 2. Automated Test Execution

Execute the backend test suite verifying the new auto-fetch workflows:

```bash
# From repository root
backend\.venv\Scripts\pytest backend/tests/test_garmin_auto_fetch.py -v
```

And verify that the frontend builds without syntax or packaging errors:

```bash
npm --prefix frontend run build
```

---

## 3. End-to-End Validation Scenarios

### Scenario 1: On-Demand Historical Day Auto-Fetch

**Objective**: Verify that requesting an un-synced historical date automatically triggers Garmin retrieval and populates 15-minute epochs.

1. **Setup**: Create a user with connected Garmin settings but no local records for `2026-10-18`.
2. **Action**: Send `GET /api/daily/2026-10-18/analysis`.
3. **Observation**:
   - `garmin_sync_status.status` returns `"missing"` with `missing_dates: ["2026-10-18"]`.
   - UI dispatches `POST /api/garmin/auto-fetch` with `{"dates": ["2026-10-18"]}`.
   - Endpoint returns `200 OK` with `epochs_upserted: 96`.
4. **Outcome**: Re-requesting `GET /api/daily/2026-10-18/analysis` returns full 15-minute epochs and `garmin_sync_status.status == "synced"`.

---

### Scenario 2: Multi-Day Range Selective Backfill (`SC-003`)

**Objective**: Verify that when viewing a 7-day range where 5 days are already cached, the system queries Garmin only for the 2 missing days.

1. **Setup**: Populate epochs for `2026-10-14` through `2026-10-18`. Leave `2026-10-19` and `2026-10-20` un-synced.
2. **Action**: Request `GET /api/daily/range?start_date=2026-10-14&end_date=2026-10-20`.
3. **Observation**:
   - `garmin_sync_status.missing_dates` contains only `["2026-10-19", "2026-10-20"]`.
   - Auto-fetch is dispatched only for those 2 dates.
4. **Outcome**: The upstream mock records exactly 2 date queries instead of 7 (reducing upstream requests by >70%).

---

### Scenario 3: Negative Caching for Unworn Days (`SC-002`)

**Objective**: Verify that an unworn date returning 0 steps is marked as `'empty'` in `provider_sync_coverage` and never queried again during the session.

1. **Setup**: Target date `2026-10-10` where Garmin returns empty activity.
2. **Action**:
   - First auto-fetch query runs: returns `epochs_upserted: 0`.
   - Inspect coverage via `GET /api/garmin/coverage?start_date=2026-10-10`. Status is `'empty'`.
   - Second request for `2026-10-10` is made.
3. **Outcome**: `POST /api/garmin/auto-fetch` returns `skipped_dates: [{"date": "2026-10-10", "reason": "known_empty_permanent"}]` with 0 upstream API calls dispatched.

---

### Scenario 4: Historical Walk Ingestion with Automatic CGM Alignment (`SC-004`)

**Objective**: Verify that recorded walks on historical dates are imported and immediately linked to matching CGM records.

1. **Setup**: Seed CGM telemetry in `glycemic_events` for `2026-10-15T14:00:00Z` to `16:00:00Z`.
2. **Action**: Trigger auto-fetch for `2026-10-15` where mock Garmin returns a walking activity in that window.
3. **Outcome**:
   - Walk is imported into `{DATA_DIR}/{user_sub}/2026-10-15/{walk_id}/`.
   - Aligning CGM CSV is attached to the walk directory.
   - Walk analytics are computed and cached with `tir_pct` populated.

---

### Scenario 5: Graceful Session Expiration Handling (`SC-005`)

**Objective**: Verify that expired Garmin session tokens do not crash the app or loop infinitely.

1. **Setup**: Invalidate stored Garmin tokens or mock a 401 response from Garmin Connect.
2. **Action**: Navigate to an un-synced date.
3. **Outcome**:
   - Endpoint returns `401 Unauthorized` with clear message: `"Garmin session expired. Please reconnect in settings."`.
   - UI catches the 401, displays an actionable "Reconnect Garmin" banner, and continues to render local CGM/cached data without crashing.

---

### Scenario 6: Disabling Auto-Fetch via User Settings

**Objective**: Verify that turning off `auto_fetch_garmin` in settings suppresses all automatic fetching.

1. **Action**: Send `POST /api/user/settings` with `{"auto_fetch_garmin": false}`.
2. **Outcome**:
   - `GET /api/daily/{date}/analysis` returns `garmin_sync_status.auto_fetch_enabled == false`.
   - UI does not dispatch `POST /api/garmin/auto-fetch`.
   - Manual sync buttons remain functional as fallbacks.
