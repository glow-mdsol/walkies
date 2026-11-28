# Phase 0 Research: Automatic Historical Garmin Data Fetching

**Feature**: `002-auto-fetch-garmin-history`  
**Date**: 2026-10-25  
**Status**: Completed  

---

## 1. Executive Summary & Clinical Context

In Walkies, continuous glucose monitor (CGM) telemetry is correlated with physical activity across both discrete recorded walks (GPS FIT tracks) and 24-hour intraday 15-minute movement epochs. Previously, users had to manually configure date ranges and trigger sync operations via modals or header buttons whenever they wanted to view historical days.

Clinical exercise physiology literature (EASD/ISPAD guidelines, Riddell et al. 2017, ATTD Consensus on Time In Range) demonstrates that physical exertion alters insulin sensitivity and glucose uptake for **up to 24–48 hours post-exercise**, with significant risks of delayed nocturnal hypoglycemia. Enabling automatic, on-demand retrieval of historical Garmin movement telemetry allows users and clinicians to navigate retrospective daily timelines and multi-day trend windows without manual syncing friction, providing immediate visibility into exertion-glycemic dynamics.

---

## 2. Research Decisions & Architectural Trade-offs

### Decision 1: Coordination Architecture (On-Demand Asynchronous Auto-Fetch)

- **Problem**: When a user navigates to an un-synced historical date or multi-day range (e.g., 7–30 days) in `DailyAggregateView.jsx`, should the backend block synchronously to fetch Garmin data, or should retrieval be coordinated asynchronously?
- **Decision**: Coordinated on-demand endpoint (`POST /api/garmin/auto-fetch`) paired with proactive gap detection in `GET /api/daily/{date}/analysis` and `GET /api/daily/range`.
  1. When daily or range analytics are requested, the backend checks local coverage and returns available analytics alongside a `garmin_sync_status` object detailing which dates in the window are `synced`, `empty`, or `missing`.
  2. If the user has connected Garmin credentials and `auto_fetch_garmin` is enabled, the UI detects missing dates and dispatches `POST /api/garmin/auto-fetch` with `{ "dates": [...] }` or `{ "start_date": "...", "end_date": "..." }`.
  3. The UI displays a non-blocking status indicator ("Syncing Garmin history for [Date]...") while keeping all existing charts interactive.
  4. Upon completion, the UI automatically invalidates its cached view and re-fetches the newly populated daily analytics.
  5. For single-day requests, an optional query param `?auto_fetch=true` allows synchronous fetch-and-return when low latency is expected.
- **Rationale**: Synchronously fetching 14–30 dates in a single HTTP request would take 10–25 seconds, triggering gateway timeouts on containerized cloud hosting (e.g., Google Cloud Run, Cloudflare). Asynchronous coordination ensures responsive UI loads and transparent background backfill.
- **Alternatives Considered**:
  - *Full background cron worker*: Polls Garmin on a schedule for all users. Rejected because it wastes upstream API quotas for inactive users and requires server-side scheduling infrastructure.
  - *Pure client-side loop calling legacy sync*: Rejected because the existing `/api/garmin/sync` re-scans activities and does not report fine-grained missing date coverage.

---

### Decision 2: Negative Caching & Date Coverage Tracking (`provider_sync_coverage`)

- **Problem**: When a user did not wear their Garmin device on a historical date, Garmin Connect returns 0 steps and 0 epochs. Without persistent negative caching, every visit to that date would see "no epochs found in database" and trigger repeated upstream queries, degrading performance and risking API throttling.
- **Decision**: Introduce a dedicated table `provider_sync_coverage` in SQLite/PostgreSQL:
  - Columns: `(user_sub, provider, local_date, status, epoch_count, has_walks, last_attempt_utc, cooldown_until_utc, error_message, updated_at)`.
  - Status enum:
    - `'synced'`: Telemetry successfully fetched and persisted (`epoch_count > 0` or recorded walks found).
    - `'empty'`: Garmin was queried and confirmed 0 activity (unworn/off-wrist day).
    - `'error'`: Upstream API call failed (transient network or server error), subject to cooldown.
    - `'unavailable'`: Date is beyond the provider's historical retention limit (>90 days).
  - Cooldown & Immutability Rules:
    - **Past dates (>= 2 days ago)**: Once marked `'synced'` or `'empty'`, records are immutable. No further auto-fetch calls are made.
    - **Yesterday (1 day ago)**: Marked `'synced'` or `'empty'`, with a 4-hour cooldown if empty (in case watch was synced late).
    - **Today (current day)**: Dynamic cooldown of 15 minutes between auto-fetches to capture ongoing step accumulation.
    - **Failed attempts (`'error'`)**: Exponential backoff cooldown starting at 5 minutes to prevent hammering during upstream outages.
- **Rationale**: Eliminates 100% of redundant upstream requests for unworn days and past immutable records (`SC-002`), while allowing ongoing today updates.
- **Alternatives Considered**:
  - *In-memory cache only*: Lost on server reload or serverless cold starts.
  - *Relying only on `daily_wellness_summaries` rows*: Does not distinguish between "never checked" vs "checked and confirmed 0 steps".

---

### Decision 3: Concurrency Control & In-Flight Deduplication

- **Problem**: A user navigating quickly across calendar dates, or multiple components querying the same date simultaneously, could dispatch concurrent requests for identical date ranges.
- **Decision**: In-process lock and tracking dictionary `_active_garmin_fetches[f"{user_sub}:{date}"] = Task`. If an auto-fetch task is already running for a date, subsequent incoming requests either join the existing task or return a `status: "in_progress"` response.
- **Rationale**: Prevents race conditions, duplicate database writes, and concurrent session conflicts against the single-session Garmin Connect client.

---

### Decision 4: Historical Recorded Workout (Walk/Hike) Retrieval & CGM Alignment

- **Problem**: How to ensure historical walking/hiking workouts (FIT files) are captured and linked to CGM data during historical backfill?
- **Decision**: In `telemetry/sync_service.py` / `telemetry/garmin_epochs.py`:
  - When auto-fetching for dates, query Garmin activity endpoints for the target date window.
  - Filter for activity types `"walking"` and `"hiking"`.
  - For any un-imported activity, download the FIT file, create the walk directory, and immediately invoke `attach_aligning_cgm_to_walk(...)`.
  - Deduplicate against existing walk directories using `garmin_activity_id` and start timestamps.
- **Rationale**: Delivers on User Story 2 (`SC-004`), ensuring walk lists and daily timelines seamlessly integrate workouts with glycemic records.

---

### Decision 5: Session Expiration & Guardrails

- **Problem**: What happens if the user's Garmin session token has expired or credentials are invalid?
- **Decision**:
  - Upstream 401 / `GarminConnectAuthenticationError` is caught gracefully in the auto-fetch worker.
  - The coverage record is marked with an authentication warning, and a log event is recorded via `WalkiesDBLogHandler`.
  - The API returns `{ "status": "auth_required", "message": "Garmin session expired. Please reconnect in settings." }`.
  - The UI suppresses further auto-fetch attempts and shows an inline banner with a "Reconnect Garmin" button opening `GarminSyncModal.jsx`.
  - Auto-fetch is strictly disabled for unauthenticated users and public share tokens (`FR-012`).
  - A user toggle `auto_fetch_garmin` (boolean, default `True`) is added to `user_settings`.

---

## 3. Evidence-Based & Literature Review (Constitution Principle VII)

1. **Delayed Post-Exercise Glycemic Dynamics**:
   - *Riddell et al., Lancet Diabetes & Endocrinology 2017 (DOI: 10.1016/S2213-8587(16)30014-6)*: Aerobic exercise increases glucose uptake independent of insulin (via GLUT4 translocation) and enhances insulin sensitivity for 24 to 48 hours, creating biphasic risk for immediate hypoglycemia and late-onset nocturnal hypoglycemia.
   - Retrospective correlation of multi-day epochal steps allows detection of these 24–48h lag effects.
2. **15-Minute Movement Bouts vs. Sedentary Glycemia**:
   - *Dempsey et al., Diabetes Care 2016 (DOI: 10.2337/dc15-1736)*: Breaking prolonged sitting with short bouts of light activity significantly improves postprandial glucose and insulin excursion.
   - Aligning 15-minute Garmin wellness epochs with CGM traces gives users continuous feedback on movement-induced glycemic smoothing.
3. **ATTD Consensus on Continuous Glucose Monitoring**:
   - *Battelino et al., Diabetes Care 2019 (DOI: 10.2337/dci19-0028)*: Standardized metrics (Time In Range 70–180 mg/dL / 4.0–10.0 mmol/L, Time Below Range <70 mg/dL / <3.9 mmol/L) require complete 24-hour sensor coverage. Automatic retrieval ensures that the activity context of every day with valid CGM telemetry is fully captured.

---

## 4. Summary of Decisions

| Area | Decision | Primary Rationale |
| :--- | :--- | :--- |
| **Coordination** | Asynchronous `POST /api/garmin/auto-fetch` + UI gap detection | Prevents gateway timeouts on multi-day windows; responsive UI |
| **Negative Caching** | Persistent `provider_sync_coverage` table | Eliminates repeated queries for unworn days (0% redundant requests) |
| **Concurrency** | In-flight deduplication per `(user_sub, date)` | Prevents duplicate upstream requests and DB lock contention |
| **Workout Ingestion** | Date-bounded activity search + automatic CGM alignment | Complete walk and daily timeline integration (`SC-004`) |
| **Session Handling** | Graceful 401 catch + UI reconnect banner | Prevents infinite retry loops; clear user guidance |
| **User Control** | `auto_fetch_garmin` setting (default true) | Full user sovereignty over background data operations |
