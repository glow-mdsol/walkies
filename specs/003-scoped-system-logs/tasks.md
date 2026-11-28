# Tasks: Scoped System Logs and Role-Based Access Control

**Input**: Design documents from `specs/003-scoped-system-logs/`  
**Prerequisites**: `plan.md`, `spec.md`, `research.md`, `data-model.md`, `contracts/api-contracts.md`, `quickstart.md`  

## Format: `- [ ] [ID] [P?] [Story] Description with exact file path`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (`[US1]`, `[US2]`, `[US3]`)
- Include exact file paths in descriptions

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Test scaffolding and database test environment setup

- [X] T001 Setup test scaffolding and test database fixtures in `backend/tests/test_scoped_system_logs.py`

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Database schema migration and core user settings role handling that MUST be complete before user story implementation

- [X] T002 Add `is_admin` column migration (`"is_admin", "INTEGER NOT NULL DEFAULT 0"`) and table definition to `user_settings` in `backend/analytics/db.py`
- [X] T003 Update `get_user_settings` and `upsert_user_settings` in `backend/analytics/db.py` to read and persist `is_admin` (bool) with privilege escalation protection (non-admin callers cannot self-promote)
- [X] T004 Add support for `WALKIES_DEV_ADMIN=1` environment variable when `WALKIES_DEV_BYPASS_AUTH=1` is active in `backend/main.py`

**Checkpoint**: Foundation ready — database stores `is_admin` flag, settings persist role securely, and dev environments can test both standard user and admin roles.

---

## Phase 3: User Story 1 - Standard User Log Isolation (Priority: P1) 🎯 MVP

**Goal**: Ensure standard users only retrieve and delete diagnostic logs explicitly tagged with their own `user_sub`, eliminating cross-tenant log leakage (0% leakage) and hiding unassociated system events.

**Independent Test**: Seed logs for User A, User B, and unassociated system events (`user_sub IS NULL`); authenticate as User A; verify that queries and log counts return exclusively User A's logs and clearing logs only deletes User A's logs.

### Tests for User Story 1

- [X] T005 [P] [US1] Unit and integration tests for standard user log query isolation, summary count scoping, parameter tamper resistance, and scoped log clearing (`SC-001`, `SC-002`) in `backend/tests/test_scoped_system_logs.py`

### Implementation for User Story 1

- [X] T006 [US1] Update `query_system_logs` and `get_logs_summary` in `backend/analytics/db.py` to strictly query `user_sub = ?` when non-admin (removing the `OR user_sub IS NULL` clause)
- [X] T007 [US1] Update `clear_system_logs` in `backend/analytics/db.py` to enforce caller `user_sub` scoping for non-admin deletions
- [X] T008 [US1] Enforce role-based query isolation and parameter override defense in `GET /api/system/logs` and `POST /api/system/logs/clear` in `backend/main.py`

**Checkpoint**: User Story 1 (MVP) is fully functional and testable independently. Standard users have 100% private, tenant-isolated diagnostic logs.

---

## Phase 4: User Story 2 - Administrator System Log Access (Priority: P2)

**Goal**: Enable platform administrators to view, filter, and clear diagnostic logs across all users, services, and unassociated system-level events (`user_sub IS NULL`).

**Independent Test**: Authenticate as an administrator user (`is_admin=True`); verify that `GET /api/system/logs` returns cross-tenant logs, filtering by `target_user_sub` narrows to that user or system events, and clearing with `all_users=true` clears platform logs.

### Tests for User Story 2

- [X] T009 [P] [US2] Tests for administrator cross-user log queries, `target_user_sub` filtering, unscoped system log retrieval (`user_sub IS NULL`), and global log clearing in `backend/tests/test_scoped_system_logs.py`

### Implementation for User Story 2

- [X] T010 [US2] Add `target_user_sub` and `all_users` filtering and deletion support to `query_system_logs`, `get_logs_summary`, and `clear_system_logs` in `backend/analytics/db.py`
- [X] T011 [US2] Connect `target_user_sub` and `all_users` query/body parameters to `GET /api/system/logs` and `POST /api/system/logs/clear` for admin callers in `backend/main.py`

**Checkpoint**: User Stories 1 and 2 work together. Standard users remain strictly isolated while administrators have full platform diagnostic observability.

---

## Phase 5: User Story 3 - Role Designation & Scope Visibility in UI (Priority: P3)

**Goal**: Provide clear UI indication of diagnostic scope (personal diagnostic logs vs. administrative console) and display user-filtering controls to administrators.

**Independent Test**: Verify UI rendering for standard users (displays "My Diagnostic Logs", personal statistics, no user selector) versus administrators (displays admin badge, scope toggle, target user selector, and user attribution tags).

### Tests for User Story 3

- [X] T012 [P] [US3] Tests for `POST /api/user/settings` role elevation rejection and `GET /api/user/settings` role reporting in `backend/tests/test_scoped_system_logs.py`

### Implementation for User Story 3

- [X] T013 [P] [US3] Add read-only role indicator badge ("Administrator" vs "Standard User") under Profile in `frontend/src/components/UserSettings.jsx`
- [X] T014 [US3] Update `frontend/src/components/SystemLogsSection.jsx` to render "My Diagnostic Logs" for regular users and "Admin Diagnostic Console" with user filtering and attribution for administrators
- [X] T015 [US3] Ensure `App.jsx` loads `is_admin` from user settings and passes it to `SystemLogsSection` in `frontend/src/App.jsx`

**Checkpoint**: All three user stories are complete with backend enforcement, role protection, and responsive frontend UI adaptation.

---

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Diagnostic audit logging and end-to-end regression verification across all user stories.

- [X] T016 [P] Add diagnostic event logging for admin cross-user queries and global log clearing operations in `backend/main.py`
- [X] T017 Run end-to-end validation scenarios documented in `specs/003-scoped-system-logs/quickstart.md`
- [X] T018 Execute backend test suite via `backend\.venv\Scripts\python.exe -c "import pytest; exit(pytest.main(['backend/tests/test_scoped_system_logs.py', '-v']))"` and verify 100% pass rate
- [X] T019 Execute frontend production asset compilation via `npm --prefix frontend run build` and verify 0 packaging or syntax errors

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies — can start immediately.
- **Foundational (Phase 2)**: Depends on Phase 1 completion — BLOCKS all user stories.
- **User Story 1 (Phase 3)**: Depends on Phase 2 completion — delivers core MVP isolation.
- **User Story 2 (Phase 4)**: Depends on Phase 2 & Phase 3 backend scoping helpers.
- **User Story 3 (Phase 5)**: Depends on Phase 2 (role in settings) & Phase 3/4 endpoints.
- **Polish (Phase 6)**: Depends on completion of all user story phases.

### User Story Dependencies

- **User Story 1 (P1)**: Foundation complete → Scoped query implementation → Can be validated independently as MVP.
- **User Story 2 (P2)**: Expands query helpers with administrative bypass and target user filtering.
- **User Story 3 (P3)**: Frontend views consume endpoints from US1 and US2, adapting interface based on caller's `is_admin` role.

### Parallel Opportunities

- Within Phase 3: T005 (tests) can be created alongside query logic design.
- Within Phase 4: T009 (tests) can be created before endpoint connection.
- Within Phase 5: T012 (tests) and T013 (UserSettings badge) can be developed in parallel with T014 (SystemLogsSection).
- Within Phase 6: T016 (logging) can be implemented in parallel with test verification.

---

## Parallel Example: User Story 1

```bash
# Test task:
Task: "Unit and integration tests for standard user log query isolation in backend/tests/test_scoped_system_logs.py"

# Implementation tasks:
Task: "Update query_system_logs in backend/analytics/db.py"
Task: "Enforce caller role check in backend/main.py"
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)
1. Complete Phase 1: Setup (`T001`)
2. Complete Phase 2: Foundational (`T002`–`T004`)
3. Complete Phase 3: User Story 1 (`T005`–`T008`)
4. **STOP and VALIDATE**: Run `backend/tests/test_scoped_system_logs.py` to confirm zero cross-tenant leakage.

### Incremental Delivery
1. Foundation ready (`T001`–`T004`)
2. Deliver US1 (P1 MVP): Standard user log privacy guaranteed (`T005`–`T008`)
3. Deliver US2 (P2): Administrator cross-user diagnostic console (`T009`–`T011`)
4. Deliver US3 (P3): Frontend UI adaptation and role badge (`T012`–`T015`)
5. Deliver Phase 6: End-to-end polish and verification (`T016`–`T019`)
