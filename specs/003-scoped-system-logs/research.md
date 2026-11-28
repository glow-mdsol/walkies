# Phase 0 Research: Scoped System Logs and Role-Based Access Control

**Feature**: `003-scoped-system-logs`  
**Date**: 2026-10-26  
**Status**: Completed  

---

## 1. Technical Context & Unknowns

The feature requires tightening diagnostic log visibility so that standard users only view logs tagged with their own account/session, while administrators can inspect and clear platform-wide diagnostic traces.

### Key Decisions Resolved

### Decision 1: Administrator Role Flag & Identification
- **Decision**: Store `is_admin INTEGER NOT NULL DEFAULT 0` in the `user_settings` table, exposed via `get_user_settings(user_sub)` as a boolean (`is_admin: bool`). In development environments, respect `WALKIES_DEV_ADMIN=1` when `WALKIES_DEV_BYPASS_AUTH=1`.
- **Rationale**: User clarified Option B (database column flag in `user_settings`). Persisting the role in `user_settings` aligns with the existing user profile architecture in `backend/analytics/db.py` without requiring separate RBAC tables.
- **Security & Privilege Elevation**:
  - Regular users updating their clinical preferences via `POST /api/user/settings` must NOT be permitted to modify `is_admin`. The backend must preserve the existing `is_admin` state from the database unless the caller is already an authenticated administrator.
- **Alternatives Considered**:
  - *Hardcoded email list in env*: Rejected by user (Option A). Less flexible for dynamic role assignment in multi-environment deployments.
  - *Separate `roles` and `user_roles` tables*: Over-engineering for a two-tier permission model (`standard_user` vs. `administrator`).

### Decision 2: Log Filtering & Query Boundaries
- **Decision**: Tightly isolate `query_system_logs` and `get_logs_summary` in `backend/analytics/db.py`:
  - When `is_admin=False` (or `user_sub` is provided for standard users): Query strictly with `user_sub = ?`. Remove the existing `OR user_sub IS NULL` clause that was leaking unassociated server logs to regular users.
  - When `is_admin=True` and no specific `target_user_sub` is requested: Query all logs across all users and system-level events (`user_sub IS NULL`).
  - When `is_admin=True` and `target_user_sub` is requested: Query logs matching `target_user_sub` (or explicitly `system` for `user_sub IS NULL`).
- **Rationale**: Directly enforces Acceptance Criteria of User Story 1 (P1) and User Story 2 (P2), ensuring 0% cross-tenant log leakage while preserving administrative visibility.
- **Alternatives Considered**:
  - *Keep `OR user_sub IS NULL` for all users*: Violates User Story 1 and user clarification (Q2: Option A). Internal background jobs or unauthenticated server crashes could leak sensitive system paths or infrastructure errors to regular users.

### Decision 3: Scoped Deletion Controls (`clear_system_logs`)
- **Decision**:
  - Standard users can only clear logs where `user_sub = authenticated_user_sub`.
  - Administrators can clear all logs (`clear_all=True`), clear by `target_user_sub`, or clear logs older than `before_timestamp`.
- **Rationale**: Prevents regular users from inadvertently or maliciously wiping audit logs belonging to other accounts or platform background jobs.

### Decision 4: Frontend UI Adaptation
- **Decision**: Update `SystemLogsSection.jsx`:
  - Detect admin status from `userSettings.is_admin`.
  - Regular users see: Scoped header "My Diagnostic Logs", personal log count summary, and no cross-user filter.
  - Administrators see: "Admin Diagnostic Console" badge, an "All Users / System" scope toggle, and user attribution tags on each log card.
- **Rationale**: Transparent UX that gives regular users confidence in privacy while empowering admins with full diagnostic tooling.

---

## 2. Best Practices & Governance Alignment

- **Constitution Principle II (Data Privacy, Security & Tenant Isolation)**: Satisfied. Prevents cross-tenant diagnostic data leakage.
- **Constitution Principle IV (Test-Verified Quality & External Mocking)**: Satisfied. All authorization boundaries and log filtering scenarios will be tested with isolated mock users and admin roles.
- **Constitution Principle V (Discrete Scope, Branch & PR Discipline)**: Satisfied. Scoped strictly to log filtering, role definition, and administrative UI controls.
