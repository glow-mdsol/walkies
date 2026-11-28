# Phase 1 Data Model: Automatic Historical Garmin Data Fetching

**Feature**: `002-auto-fetch-garmin-history`  
**Date**: 2026-10-25  
**Status**: Completed  

---

## 1. Database Schema Additions

### Table: `provider_sync_coverage`

Tracks synchronization status, activity presence, and cache validity for calendar dates per user and wearable provider. Used for smart gap detection and persistent negative caching.

```sql
CREATE TABLE IF NOT EXISTS provider_sync_coverage (
    user_sub TEXT NOT NULL,
    provider TEXT NOT NULL DEFAULT 'garmin',
    local_date TEXT NOT NULL,                         -- ISO date: YYYY-MM-DD
    status TEXT NOT NULL,                             -- 'synced', 'empty', 'error', 'unavailable'
    epoch_count INTEGER NOT NULL DEFAULT 0,          -- Count of 15-minute epochs persisted
    has_walks INTEGER NOT NULL DEFAULT 0,             -- 1 if walking/hiking workouts recorded, else 0
    walks_count INTEGER NOT NULL DEFAULT 0,           -- Count of walks imported for this date
    last_attempt_utc TEXT NOT NULL,                   -- ISO UTC timestamp of last fetch attempt
    cooldown_until_utc TEXT,                          -- ISO UTC timestamp before next auto-fetch allowed
    error_message TEXT,                               -- Last error detail if status == 'error'
    updated_at TEXT NOT NULL,                         -- ISO UTC timestamp of record creation/update
    PRIMARY KEY (user_sub, provider, local_date)
);

CREATE INDEX IF NOT EXISTS idx_provider_coverage_user_date
    ON provider_sync_coverage (user_sub, provider, local_date, status);
```

### Table: `user_settings` (Field Additions)

Extended to support user preferences for automatic historical fetching.

| Column | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `auto_fetch_garmin` | `INTEGER` (Boolean) | `1` | `1` if automatic historical Garmin data retrieval is enabled on view, `0` if disabled. |
| `max_auto_fetch_days` | `INTEGER` | `30` | Maximum lookback window depth in days for auto-fetching (range: `1` to `90`, default `30`). |

---

## 2. Entity Specifications

### Entity 1: Date Coverage State (`DateCoverageRecord`)

Represents the sync state of a single calendar day for a user:

- `user_sub`: Unique identifier for the authenticated user.
- `provider`: Telemetry source (`"garmin"`).
- `local_date`: Target day in format `YYYY-MM-DD`.
- `status`: Synchronization status:
  - `synced`: Garmin was queried, and data (epochs or walks) was successfully retrieved and saved.
  - `empty`: Garmin was queried and confirmed 0 steps/epochs (negative cache for unworn days).
  - `error`: The last upstream fetch failed (transient network or 5xx error).
  - `unavailable`: Date is beyond the provider's detailed epoch retention limit (>90 days).
- `epoch_count`: Number of 15-minute intraday epochs stored for this date.
- `has_walks`: Boolean indicating whether any discrete walking/hiking activities took place.
- `last_attempt_utc`: UTC timestamp of the most recent fetch attempt.
- `cooldown_until_utc`: UTC timestamp after which the date may be retried.
- `error_message`: Optional description of the last error encountered.

### Entity 2: In-Flight Fetch Job (`FetchJob`)

An in-memory transient entity representing a currently executing retrieval operation:

- `job_key`: String composed of `{user_sub}:{provider}:{date_range_hash}`.
- `user_sub`: Authenticated user.
- `target_dates`: List of `YYYY-MM-DD` strings being fetched.
- `started_at_utc`: Timestamp when the job began.
- `task`: Asyncio Task or Thread handling Garmin API requests.

---

## 3. Date Lifecycle & State Transitions

```mermaid
stateDiagram-v2
    [*] --> Unchecked: User views date for first time

    Unchecked --> AutoFetching: Missing in coverage & within lookback
    Unchecked --> Unavailable: Date older than max_lookback_days (>90d)

    state AutoFetching {
        [*] --> QueryGarminAPI
        QueryGarminAPI --> NormalizeEpochs
        NormalizeEpochs --> PersistRecords
    }

    AutoFetching --> Synced: Epochs or walks retrieved (>0 records)
    AutoFetching --> Empty: 0 epochs & 0 walks (Watch not worn)
    AutoFetching --> Error: Upstream 5xx or network timeout
    AutoFetching --> AuthRequired: 401 Session Expired

    Synced --> Synced: Date is immutable (past dates >= 2 days ago)
    Synced --> AutoFetching: Date is today & cooldown elapsed (>15m)

    Empty --> Empty: Date >= 2 days ago (Permanent negative cache)
    Empty --> AutoFetching: Date is yesterday & cooldown elapsed (>4h)

    Error --> AutoFetching: Cooldown expired (>5m) & user re-navigates
    AuthRequired --> Unchecked: User re-authenticates Garmin in UI
```

---

## 4. Freshness & Invalidation Rules

1. **Past Historical Dates (`local_date <= today - 2 days`)**:
   - Status `'synced'` is permanent and immutable. No auto-fetch will ever be re-triggered for this date.
   - Status `'empty'` is permanent. The system will never re-query Garmin for an unworn historical day.
2. **Yesterday (`local_date == today - 1 day`)**:
   - Status `'synced'` is immutable once full day (96 epochs) is present.
   - Status `'empty'` carries a 4-hour cooldown to accommodate late device syncing from the previous evening.
3. **Today (`local_date == today`)**:
   - Status `'synced'` or `'empty'` carries a 15-minute cooldown (`cooldown_until_utc = now + 15m`).
   - If accessed after 15 minutes, an auto-fetch is permitted to fetch newly accumulated steps.
4. **Error Backoff**:
   - Status `'error'` sets `cooldown_until_utc = now + 5 minutes` to protect upstream APIs.
5. **Manual Override**:
   - Explicit user triggers (e.g., clicking "Sync Garmin" in the manual sync modal or header bar) bypass coverage checks and force-refresh the requested dates.
