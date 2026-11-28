# Tasks: Automatic Historical Garmin Data Fetching

**Input**: Design documents from `/specs/002-auto-fetch-garmin-history/`  
**Prerequisites**: `plan.md`, `spec.md`, `research.md`, `data-model.md`, `contracts/api-contracts.md`, `quickstart.md`  
**Tests**: Automated pytest unit and integration tests included per Constitution Principle IV.  
**Organization**: Tasks are grouped by user story to enable independent implementation and testing of each story.

## Format: `[ID] [P?] [Story] Description with file path`

- **[P]**: Can run in parallel (different files, no dependencies on incomplete tasks)
- **[Story]**: Which user story this task belongs to (`[US1]`, `[US2]`, `[US3]`)
- Every task includes exact file paths

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Test scaffolding and mock infrastructure for Garmin auto-fetch operations.

- [X] T001 Configure mock Garmin client fixtures and test database setup for auto-fetch testing in `backend/tests/test_garmin_auto_fetch.py`

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Core database schema, negative-cache tracking tables, and concurrency primitives that MUST be completed before ANY user story can be implemented.

**⚠️ CRITICAL**: No user story work can begin until this phase is complete.

- [X] T002 Add `provider_sync_coverage` table schema, primary key `(user_sub, provider, local_date)`, status constraint (`'synced'`, `'empty'`, `'error'`, `'unavailable'`), and index `idx_provider_coverage_user_date` in `backend/analytics/db.py`
- [X] T003 [P] Add `auto_fetch_garmin` (INTEGER DEFAULT 1) and `max_auto_fetch_days` (INTEGER DEFAULT 30, range 1–90) column migrations to `user_settings` in `backend/analytics/db.py`
- [X] T004 Implement coverage query and persistence functions (`get_provider_coverage`, `upsert_provider_coverage`, `get_missing_coverage_dates`) with date freshness rules in `backend/analytics/db.py`
- [X] T005 [P] Implement in-flight deduplication task registry and concurrency lock (`_active_garmin_fetches`) in `backend/telemetry/sync_service.py` to prevent duplicate concurrent upstream requests per user and date

**Checkpoint**: Foundation ready — database schema and concurrency locks in place. User story implementation can now begin.

---

## Phase 3: User Story 1 - On-Demand Auto-Fetch for Historical Daily and Multi-Day Views (Priority: P1) 🎯 MVP

**Goal**: Automatically detect missing historical Garmin 15-minute wellness epochs and daily summaries when viewing single-day or multi-day historical windows in `DailyAggregateView.jsx`, fetch missing dates on-demand, and seamlessly refresh analytics.

**Independent Test**: Navigate to an un-synced historical date within the last 30 days in `DailyAggregateView.jsx`; verify that the system detects missing data, calls `POST /api/garmin/auto-fetch`, populates 15-minute step epochs, and refreshes the timeline and correlation statistics with zero user clicks.

### Tests for User Story 1

> **NOTE: Write these tests FIRST, ensure they FAIL before implementation**

- [X] T006 [P] [US1] Unit and integration tests for missing-date detection, selective range backfill (`SC-003`), and negative caching for unworn days (`SC-002`) in `backend/tests/test_garmin_auto_fetch.py`
- [X] T007 [P] [US1] API contract tests for `POST /api/garmin/auto-fetch` and `GET /api/garmin/coverage` in `backend/tests/test_garmin_auto_fetch.py`

### Implementation for User Story 1

- [X] T008 [US1] Implement targeted missing-date epoch retrieval and negative-caching helper (`fetch_garmin_epochs_with_coverage`) in `backend/telemetry/garmin_epochs.py`
- [X] T009 [US1] Implement `POST /api/garmin/auto-fetch` and `GET /api/garmin/coverage` route handlers in `backend/main.py`
- [X] T010 [US1] Augment `GET /api/daily/{date}/analysis` and `GET /api/daily/range` responses to include `garmin_sync_status` metadata with `missing_dates` in `backend/main.py` and `backend/analytics/service.py`
- [X] T011 [US1] Implement automatic gap detection, non-blocking auto-fetch dispatch, and view re-fetching in `frontend/src/components/DailyAggregateView.jsx`
- [X] T012 [US1] Add non-blocking status badge/indicator ("Syncing Garmin history for [Date]...") next to the date/range header in `frontend/src/components/DailyAggregateView.jsx`

**Checkpoint**: User Story 1 (MVP) is fully functional and testable independently. Navigating to any historical day automatically populates 15-minute epochs.

---

## Phase 4: User Story 2 - Automatic Recorded Workout (Walk/Hike) Ingestion for Historical Dates (Priority: P2)

**Goal**: Automatically detect, import, and link recorded walking and hiking workouts (FIT files) from Garmin for requested historical dates, aligning them with concurrent continuous glucose monitor (CGM) traces.

**Independent Test**: Request a historical date containing an un-imported recorded Garmin walk; verify that the workout is imported into `{DATA_DIR}/{user_sub}/{date}/{walk_id}/`, deduplicated, linked with matching CGM data (`attach_aligning_cgm_to_walk`), and visible in both the walk list and daily timeline.

### Tests for User Story 2

- [X] T013 [P] [US2] Tests for date-bounded Garmin activity querying, duplicate prevention, and automatic CGM alignment during historical auto-fetch (`SC-004`) in `backend/tests/test_garmin_auto_fetch.py`

### Implementation for User Story 2

- [X] T014 [US2] Implement date-bounded workout query and import helper (`auto_import_garmin_workouts_for_dates`) in `backend/telemetry/sync_service.py`
- [X] T015 [US2] Integrate workout import into `POST /api/garmin/auto-fetch` execution flow and update `has_walks` and `walks_count` in `provider_sync_coverage` in `backend/main.py`
- [X] T016 [US2] Ensure daily analytics recomputation links newly imported workouts into the daily epoch timeline (`linked_walk_id`) without double-counting steps in `backend/analytics/service.py`

**Checkpoint**: User Stories 1 and 2 work independently and together. Both ambient 15-minute epochs and high-resolution GPS workouts are retrieved and aligned with glucose data.

---

## Phase 5: User Story 3 - Guardrails, Rate Limiting, Session Management & User Control (Priority: P3)

**Goal**: Protect upstream Garmin accounts from rate limit throttling, handle expired sessions gracefully with UI reconnect guidance, enforce configurable lookback limits, and allow users to toggle auto-fetch in Settings.

**Independent Test**: Simulate an expired Garmin session (401) or disable `auto_fetch_garmin` in settings; verify that auto-fetch requests are halted, clear reconnect guidance is displayed, and no infinite retry loops occur.

### Tests for User Story 3

- [X] T017 [P] [US3] Tests for 401 session expiration handling, rate-limit backoff cooldown, lookback bounds clamp, and settings toggling in `backend/tests/test_garmin_auto_fetch.py`

### Implementation for User Story 3

- [X] T018 [US3] Add `auto_fetch_garmin` (bool) and `max_auto_fetch_days` (int) field handling and input validation (clamped to 1–90 days) in `get_user_settings` and `upsert_user_settings` in `backend/analytics/db.py`
- [X] T019 [US3] Enforce `auto_fetch_garmin` check, lookback clamping (default 30 days), and public share token isolation (`FR-012`) in `backend/main.py`
- [X] T020 [US3] Implement upstream 401 session expiration catch and 5-minute error cooldown backoff in `backend/main.py` and `backend/telemetry/garmin_epochs.py`
- [X] T021 [US3] Add "Auto-fetch historical Garmin data on view" toggle switch and lookback window input under Integrations in `frontend/src/components/UserSettings.jsx`
- [X] T022 [US3] Implement session expiration reconnect banner with direct launch of `GarminSyncModal.jsx` in `frontend/src/components/DailyAggregateView.jsx`

**Checkpoint**: All three user stories are complete with guardrails, user configuration, and session error boundaries.

---

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Logging, diagnostic observability, and end-to-end regression verification across all user stories.

- [X] T023 [P] Add diagnostic event logging for auto-fetch triggers, coverage hits/misses, and cooldown events via `WalkiesDBLogHandler` in `backend/analytics/logging_service.py`
- [X] T024 Run end-to-end validation scenarios documented in `specs/002-auto-fetch-garmin-history/quickstart.md`
- [X] T025 Execute backend test suite via `backend\.venv\Scripts\pytest backend/tests/test_garmin_auto_fetch.py -v` and verify 100% pass rate
- [X] T026 Execute frontend production asset compilation via `npm --prefix frontend run build` and verify 0 packaging or syntax errors

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: Can start immediately.
- **Foundational (Phase 2)**: Depends on Setup (Phase 1) — BLOCKS all user stories.
- **User Story 1 (Phase 3)**: Depends on Foundational (Phase 2) — Core MVP.
- **User Story 2 (Phase 4)**: Depends on Foundational (Phase 2) and integrates with User Story 1.
- **User Story 3 (Phase 5)**: Depends on Foundational (Phase 2) and integrates with User Story 1 / 2.
- **Polish (Phase 6)**: Depends on completion of all desired user stories.

```mermaid
flowchart TD
    Setup["Phase 1: Setup (T001)"] --> Foundational["Phase 2: Foundational Schema & Locks (T002-T005)"]
    Foundational --> US1["Phase 3: User Story 1 (P1 MVP - Epoch Auto-Fetch, T006-T012)"]
    US1 --> US2["Phase 4: User Story 2 (P2 - Workout Ingestion & CGM Sync, T013-T016)"]
    US1 --> US3["Phase 5: User Story 3 (P3 - Guardrails & Settings, T017-T022)"]
    US2 --> Polish["Phase 6: Polish & Verification (T023-T026)"]
    US3 --> Polish
```

---

## Parallel Opportunities

- Within Phase 2 (Foundational): T003 (`user_settings` schema) and T005 (`_active_garmin_fetches` lock) can run in parallel with T002/T004.
- Within Phase 3 (User Story 1): Test tasks T006 and T007 can be written in parallel before implementation; frontend indicator T012 can be developed in parallel with backend endpoint T009.
- User Story 2 (Phase 4) and User Story 3 (Phase 5) can be developed in parallel once User Story 1 foundations are established.
- In Polish (Phase 6): T023 (diagnostic logging) can run in parallel with test and build checks.

---

## Implementation Strategy: MVP First

1. **Sprint 1 (MVP)**:
   - Complete Phase 1 (Setup: T001)
   - Complete Phase 2 (Foundational: T002–T005)
   - Complete Phase 3 (User Story 1: T006–T012)
   - **Validate MVP**: Load historical single-day and multi-day views; verify 15-minute epochs populate automatically with 0 manual clicks.
2. **Sprint 2 (Enhancement & Guardrails)**:
   - Complete Phase 4 (User Story 2: T013–T016) for workout ingestion and CGM alignment.
   - Complete Phase 5 (User Story 3: T017–T022) for session expiration banners, rate limiting, and user settings toggles.
   - Complete Phase 6 (Polish: T023–T026) for diagnostics and final verification.
