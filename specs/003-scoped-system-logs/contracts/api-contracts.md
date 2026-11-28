# Phase 1 Interface Contracts: Scoped System Logs and Role-Based Access Control

**Feature**: `003-scoped-system-logs`  
**Date**: 2026-10-26  
**Status**: Completed  

---

## 1. `GET /api/user/settings`
Returns caller's configuration including role information.

### Response (200 OK)
```json
{
  "user_type": "diabetic_closed_loop",
  "glucose_unit": "mmol/L",
  "is_admin": true,
  "auto_fetch_garmin": true,
  "max_auto_fetch_days": 30,
  "updated_at": "2026-10-25T12:00:00Z"
}
```

---

## 2. `POST /api/user/settings`
Updates caller's settings.

### Security Constraint:
Non-admin callers cannot elevate their own role:
- If caller has `is_admin == False`, any `"is_admin": true` in the body is ignored or rejected (remains `False`).
- If caller has `is_admin == True`, they can update settings.

---

## 3. `GET /api/system/logs`
Retrieves paginated, filtered system logs.

### Query Parameters
- `category` (optional, string): Filter by category (`auth`, `sync`, `upload`, `analytics`, `connection`, `system`)
- `level` (optional, string): Filter by level (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`)
- `service` (optional, string): Filter by service name
- `auth_only` (optional, boolean): If true, returns auth-related logs
- `is_connection` (optional, boolean): If true/false, filters connection issues
- `search` (optional, string): Substring search
- `target_user_sub` (optional, string, **Admin only**): Filter logs to a specific user or `"system"`
- `limit` (optional, integer, default 100, max 500)
- `offset` (optional, integer, default 0)

### Scoping Rules:
- **Standard User**: Always scoped to `user_sub = caller_sub`. Any `target_user_sub` query param is ignored or overridden.
- **Admin User**:
  - If `target_user_sub` is omitted: Returns logs across all users and system-level events (`user_sub IS NULL`).
  - If `target_user_sub == "system"`: Returns only logs where `user_sub IS NULL`.
  - If `target_user_sub == "<sub_id>"`: Returns logs for that specific user.

### Response (200 OK)
```json
{
  "logs": [
    {
      "id": 42,
      "timestamp": "2026-10-26T08:15:00.000000Z",
      "level": "INFO",
      "message": "Auto-fetch Garmin completed for user user-123: 96 epochs upserted",
      "category": "sync",
      "service": "garmin",
      "details": null,
      "user_sub": "user-123",
      "is_auth_issue": 0,
      "is_connection_issue": 0
    }
  ],
  "total": 1,
  "summary": {
    "total": 1,
    "error_count": 0,
    "warning_count": 0,
    "auth_issue_count": 0,
    "connection_issue_count": 0
  },
  "is_admin": false
}
```

---

## 4. `POST /api/system/logs/clear`
Clears log records.

### Request Body
```json
{
  "before_timestamp": "2026-10-25T00:00:00Z",
  "all_users": false,
  "target_user_sub": null
}
```

### Scoping Rules:
- **Standard User**: Only deletes logs where `user_sub = caller_sub`. `all_users` and `target_user_sub` parameters are ignored.
- **Admin User**:
  - If `all_users == true`: Deletes logs across all users (optionally before `before_timestamp`).
  - If `target_user_sub` provided: Deletes logs for that target user.
  - If omitted: Deletes admin's own logs (or global system logs).

### Response (200 OK)
```json
{
  "status": "ok",
  "cleared_count": 5
}
```
