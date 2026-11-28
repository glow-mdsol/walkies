# Phase 1 Interface Contracts: Automatic Historical Garmin Data Fetching

**Feature**: `002-auto-fetch-garmin-history`  
**Date**: 2026-10-25  
**Status**: Completed  

---

## 1. REST API Endpoints

### 1. `POST /api/garmin/auto-fetch`

Initiates targeted on-demand retrieval for specific missing dates or a bounded date range. Skips dates that are already cached or confirmed empty within cooldown windows.

- **Authentication**: Required (`Bearer <token>` or `WALKIES_DEV_BYPASS_AUTH=1`).
- **Request Headers**: `Content-Type: application/json`

#### Request Body Schema

```json
{
  "dates": ["2026-10-15", "2026-10-16"],
  "start_date": "2026-10-15",
  "end_date": "2026-10-21",
  "include_walks": true,
  "include_epochs": true,
  "force": false
}
```

*Note*: If `dates` array is provided, it takes precedence. Otherwise, `start_date` and `end_date` define the requested window (bounded to `max_auto_fetch_days`).

#### Success Response (`200 OK`)

```json
{
  "status": "ok",
  "requested_dates": ["2026-10-15", "2026-10-16"],
  "fetched_dates": ["2026-10-15"],
  "skipped_dates": [
    {
      "date": "2026-10-16",
      "reason": "known_empty_permanent"
    }
  ],
  "epochs_upserted": 96,
  "walks_imported": [
    {
      "id": "c1f79a9b-75e1-4c28-98e9-d7547076f5b9",
      "name": "Afternoon Hike",
      "date": "2026-10-15",
      "cgm_attached": true
    }
  ]
}
```

#### Error Responses

- **`400 Bad Request`**:
  ```json
  {
    "detail": "Garmin Connect not configured for user. Please connect account in settings."
  }
  ```
- **`401 Unauthorized`**:
  ```json
  {
    "detail": "Garmin session expired. Please reconnect in settings."
  }
  ```
- **`429 Too Many Requests`**:
  ```json
  {
    "detail": "Upstream rate limit cooldown active for requested dates. Please retry later."
  }
  ```

---

### 2. `GET /api/garmin/coverage`

Inspects the synchronization and negative-cache coverage for a date range.

- **Authentication**: Required
- **Query Parameters**:
  - `start_date` (string, ISO `YYYY-MM-DD`, required)
  - `end_date` (string, ISO `YYYY-MM-DD`, optional, defaults to `start_date`)

#### Success Response (`200 OK`)

```json
{
  "provider": "garmin",
  "start_date": "2026-10-15",
  "end_date": "2026-10-16",
  "coverage": [
    {
      "local_date": "2026-10-15",
      "status": "synced",
      "epoch_count": 96,
      "has_walks": 1,
      "walks_count": 1,
      "last_attempt_utc": "2026-10-25T12:00:00Z",
      "cooldown_until_utc": null
    },
    {
      "local_date": "2026-10-16",
      "status": "empty",
      "epoch_count": 0,
      "has_walks": 0,
      "walks_count": 0,
      "last_attempt_utc": "2026-10-25T12:00:05Z",
      "cooldown_until_utc": null
    }
  ],
  "missing_dates": []
}
```

---

### 3. Analytics Response Extensions (`GET /api/daily/{date}/analysis` & `GET /api/daily/range`)

Daily analysis responses are augmented with a `garmin_sync_status` metadata block to inform the UI of missing telemetry:

```json
{
  "date": "2026-10-15",
  "summary": { ... },
  "timeline": [ ... ],
  "garmin_sync_status": {
    "connected": true,
    "auto_fetch_enabled": true,
    "status": "missing",
    "missing_dates": ["2026-10-15"],
    "in_progress_dates": []
  }
}
```

---

### 4. User Settings Extensions (`GET` & `POST /api/user/settings`)

Added settings fields:

```json
{
  "user_type": "diabetic_closed_loop",
  "glucose_unit": "mmol/L",
  "garmin_email": "runner@example.com",
  "auto_fetch_garmin": true,
  "max_auto_fetch_days": 30
}
```

---

## 2. Frontend UI State Contract

In `DailyAggregateView.jsx`:

1. **Detection**: When `loadDailyData` or `loadRangeData` resolves, inspect `payload.garmin_sync_status`.
2. **Auto-Trigger**:
   - If `connected === true`, `auto_fetch_enabled === true`, and `missing_dates.length > 0`:
   - Set state `autoFetchingGarmin = true`.
   - Dispatch `POST /api/garmin/auto-fetch` with `dates: missing_dates`.
   - On response `200`: Re-fetch daily analysis (`loadDailyData(dateStr)`).
   - On response `401`: Display non-intrusive warning banner: `"Garmin session expired. Reconnect in Settings to enable automatic sync."`.
3. **UI Indicator**:
   - Render a small status pill next to the date/range header:
     - `Auto-fetching Garmin history... (1 of 3 days)` with spinning loader icon.
     - Does not block user navigation or interaction with the current view.
