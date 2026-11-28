# Implementation Plan: Scoped System Logs and Role-Based Access Control

**Branch**: `003-scoped-system-logs` | **Date**: 2026-10-26 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `specs/003-scoped-system-logs/spec.md`

## Summary

Enforce strict tenant isolation on system and diagnostic logs so that standard users only view and clear diagnostic logs that pertain to their own account (`user_sub`), while platform administrators can inspect and clear diagnostic logs across all users and unassociated platform events. The administrator role is designated via a database column flag (`is_admin`) in `user_settings`.

## Technical Context

**Language/Version**: Python 3.12 (backend), JavaScript / React 19 (frontend)  
**Primary Dependencies**: FastAPI, SQLite (or PostgreSQL via `ANALYTICS_DB_URL`), Vite  
**Storage**: `system_logs` and `user_settings` tables in SQLite / PostgreSQL (`backend/analytics/db.py`)  
**Testing**: `pytest` via `uv` in `backend/tests/`  
**Target Platform**: Linux / Windows container & web browsers  
**Project Type**: Full-stack web application with REST API  
**Performance Goals**: Log retrieval and filtering < 200ms p95 for standard page sizes (≤ 100 entries)  
**Constraints**: Zero cross-tenant log leakage (SC-001); non-admin users cannot elevate role via API; unassociated logs (`user_sub IS NULL`) are administrator-only  
**Scale/Scope**: Multi-user diagnostic logging, query filtering, and log clearing  

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Core Principle I (Clinical & Metabolic Accuracy)**: PASS. System log filtering does not alter glycemic, pharmacokinetic, or exertion analytics.
- **Core Principle II (Data Privacy, Security & Tenant Isolation)**: PASS (Direct Objective). Eliminates cross-tenant log leakage by removing `OR user_sub IS NULL` for standard users and enforcing strict `user_sub = ?` constraints.
- **Core Principle III (Deterministic & Versioned Analytics)**: PASS. Unaffected; diagnostic logs operate independently of analytics versioning caches.
- **Core Principle IV (Test-Verified Quality & External Mocking)**: PASS. Full test suite in `backend/tests/test_scoped_system_logs.py` verifying isolation, tamper prevention, privilege escalation defense, and admin queries.
- **Core Principle V (Discrete Scope, Branch & PR Discipline)**: PASS. Developed on dedicated branch `003-scoped-system-logs` scoped strictly to log filtering and admin role controls.

*Post-Design Evaluation*: All gates pass. Zero violations.

## Project Structure

### Documentation (this feature)

```text
specs/003-scoped-system-logs/
├── plan.md              # Implementation plan
├── research.md          # Phase 0 research decisions
├── data-model.md        # Phase 1 data model & query scoping rules
├── quickstart.md        # Phase 1 validation scenarios
├── contracts/           # Phase 1 API contracts
│   └── api-contracts.md
└── checklists/
    └── requirements.md  # Specification quality checklist
```

### Source Code Layout

```text
backend/
├── analytics/
│   └── db.py                      # is_admin schema migration, query_system_logs & clear_system_logs scoping
├── main.py                        # Endpoint permission checks for /api/system/logs and /api/system/logs/clear
└── tests/
    └── test_scoped_system_logs.py # Unit and integration tests for role-based log scoping

frontend/
├── src/
│   ├── App.jsx                    # Pass is_admin prop to settings and diagnostic views
│   └── components/
│       ├── SystemLogsSection.jsx  # Scoped user view vs. admin console with target filtering
│       └── UserSettings.jsx       # Read-only admin status badge in settings
```

**Structure Decision**: Web application layout modifying existing database queries in `backend/analytics/db.py`, request handlers in `backend/main.py`, and diagnostic views in `frontend/src/components/SystemLogsSection.jsx`.

## Complexity Tracking

*No constitution violations or unjustified architectural patterns.*
