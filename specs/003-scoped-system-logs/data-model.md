# Phase 1 Data Model: Scoped System Logs and Role-Based Access Control

**Feature**: `003-scoped-system-logs`  
**Date**: 2026-10-26  
**Status**: Completed  

---

## 1. Schema Modifications

### Table: `user_settings`
Add column:
- `is_admin`: `INTEGER NOT NULL DEFAULT 0`
  - Values: `0` = Standard User, `1` = Administrator
  - Validation: Clamped to `0` or `1`. Cannot be updated by non-admin callers via `POST /api/user/settings`.

```sql
ALTER TABLE user_settings ADD COLUMN is_admin INTEGER NOT NULL DEFAULT 0;
```

---

## 2. Entities & Models

### Entity: `SystemLogEntry` (existing table: `system_logs`)
Attributes:
- `id` (INTEGER PRIMARY KEY AUTOINCREMENT)
- `timestamp` (TEXT ISO 8601 UTC)
- `level` (TEXT: `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`)
- `message` (TEXT)
- `category` (TEXT: `auth`, `sync`, `upload`, `analytics`, `connection`, `system`)
- `service` (TEXT: `carelink`, `garmin`, `dexcom`, `tandem`, `weather`, `api`, `system`)
- `details` (TEXT nullable JSON or error stack string)
- `user_sub` (TEXT nullable: Google OAuth subject ID, or NULL for unscoped system events)
- `is_auth_issue` (INTEGER: 0 or 1)
- `is_connection_issue` (INTEGER: 0 or 1)

### Entity: `UserAccessScope` (computed runtime context)
Attributes:
- `user_sub`: Authenticated caller subject ID
- `is_admin`: Boolean flag indicating administrator status
- `permitted_query_sub`:
  - If `is_admin == False`: Strictly forced to `user_sub`
  - If `is_admin == True`: Can be `None` (all users + system), `"system"` (only `user_sub IS NULL`), or a specific target `user_sub`

---

## 3. Query Scoping Rules

| Caller Role | Requested Target | Applied Filter in SQL | Visibility |
|---|---|---|---|
| **Standard User** | None or self | `user_sub = ?` (`params=[user_sub]`) | Only caller's own logs |
| **Standard User** | Attempted target `other_user` | `user_sub = ?` (`params=[user_sub]`) (forced override) | Only caller's own logs (tampering prevented) |
| **Administrator** | None (default) | No `user_sub` filter clause | All users + unscoped system logs |
| **Administrator** | `target_user_sub = "user_123"` | `user_sub = ?` (`params=["user_123"]`) | Filtered to `user_123` |
| **Administrator** | `target_user_sub = "system"` | `user_sub IS NULL` | Only unassociated platform logs |

---

## 4. Deletion Scoping Rules

| Caller Role | Request Payload | Applied SQL Action |
|---|---|---|
| **Standard User** | `{"before_timestamp": ...}` | `DELETE FROM system_logs WHERE user_sub = ? [AND timestamp < ?]` |
| **Administrator** | `{"all_users": true, "before_timestamp": ...}` | `DELETE FROM system_logs [WHERE timestamp < ?]` |
| **Administrator** | `{"target_user_sub": "user_123"}` | `DELETE FROM system_logs WHERE user_sub = ?` |
