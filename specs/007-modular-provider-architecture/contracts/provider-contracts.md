# API & Adapter Contracts: Modular Provider Integration Architecture

**Feature Branch**: `007-modular-provider-architecture`  
**Date**: 2026-12-20

## 1. Generic Provider REST Endpoints (`backend/telemetry/providers/router.py`)

All endpoints require Bearer authentication (`Depends(_require_user)`) and enforce strict `user_sub` tenant isolation.

### `GET /api/providers`
Returns all registered providers ordered predictably (`wearable` → `cgm`/`pump`/`hybrid`), enriched with the calling user's live connection status:

```json
{
  "providers": [
    {
      "id": "garmin",
      "display_name": "Garmin Connect",
      "category": "wearable",
      "description": "Activities (FIT) + 15-min intraday step & HR epochs",
      "auth_flow": "credentials_mfa",
      "capabilities": ["cloud_sync", "activities", "epochs", "auto_fetch"],
      "supports_date_range": true,
      "csv_format_label": null,
      "regions": [],
      "status": "connected",
      "connected": true,
      "session_expired": false,
      "account_label": "runner@example.com",
      "config": {},
      "last_sync_at": "2026-12-19T01:00:00+00:00",
      "session_expired_at": null,
      "error_message": null
    },
    {
      "id": "carelink",
      "display_name": "Medtronic CareLink",
      "category": "hybrid",
      "description": "CGM trace, boluses, basal rates & SmartGuard states",
      "auth_flow": "token_upload",
      "capabilities": ["cloud_sync", "cgm", "insulin", "csv_import"],
      "supports_date_range": true,
      "csv_format_label": "Medtronic CareLink CSV",
      "regions": [],
      "status": "disconnected",
      "connected": false,
      "session_expired": false,
      "account_label": null,
      "config": {},
      "last_sync_at": null,
      "session_expired_at": null,
      "error_message": null
    }
  ]
}
```

### `POST /api/providers/{provider_id}/connect`
Connects or reconnects a cloud provider. Supports both:
- `application/json` payload (for `credentials`, `credentials_mfa`, `credentials_region`)
- `multipart/form-data` with `file` upload (for `token_upload`, e.g., CareLink `logindata.json`)

Responses:
- `200 OK`: `{ "status": "success" | "mfa_required", "provider_id": "...", "account_label": "...", "session_status": "connected", ... }`
- `400 Bad Request`: invalid credentials, missing fields, or `csv_only` provider
- `404 Not Found`: unknown `provider_id`
- `504 Gateway Timeout`: upstream MFA/login timeout

### `POST /api/providers/{provider_id}/sync`
Body (optional JSON): `{ "start_date"?: "YYYY-MM-DD", "end_date"?: "YYYY-MM-DD", ...provider_options }`

Responses:
- `200 OK`: `{ "status": "ok", "provider_id": "...", "events_upserted": 0, "epochs_upserted": 0, "imported": [...], "synced_walks": [...], ... }`
- `400 Bad Request`: provider not configured, invalid date range, or `csv_only`
- `401 Unauthorized`: session expired (automatically persists `status="expired"` in `provider_connections`)
- `404 Not Found`: unknown `provider_id`
- `429 Too Many Requests`: upstream rate limit
- `502 Bad Gateway`: non-auth upstream failure

### `POST /api/providers/{provider_id}/disconnect`
Deletes cached local token directory, resets `provider_connections` row to `status="disconnected"`, clears mirrored legacy `user_settings` fields, and returns:
- `200 OK`: `{ "status": "disconnected", "provider_id": "..." }`
- `404 Not Found`: unknown `provider_id`

---

## 2. Backward-Compatible Legacy Routes (Preserved 100%)

Every existing route in `backend/main.py` delegates to its registered adapter and returns identical response shapes:
- `POST /api/garmin/login` → `garmin` adapter `connect()`
- `GET /api/garmin/activities` → `garmin` adapter `list_activities()`
- `POST /api/garmin/activities/import` → `garmin` adapter `import_activity()`
- `POST /api/garmin/sync` → `garmin` adapter `sync()`
- `POST /api/garmin/auto-fetch` & `GET /api/garmin/coverage` → `garmin` adapter + coverage service
- `POST /api/carelink/upload-token` → `carelink` adapter `connect(file_bytes=...)`
- `POST /api/carelink/sync` → `carelink` adapter `sync()`
- `POST /api/dexcom/login` → `dexcom` adapter `connect()`
- `POST /api/dexcom/sync` → `dexcom` adapter `sync()`
- `POST /api/telemetry/import` → iterates registered `csv_import` adapters (`detect_csv()` → `parse_csv()`)

---

## 3. `ProviderAdapter` Python Interface (`backend/telemetry/providers/base.py`)

```python
class ProviderAdapter(ABC):
    manifest: ProviderManifest

    def get_status(self, ctx: ProviderContext) -> ProviderStatus: ...
    def connect(self, ctx: ProviderContext, payload: dict | None = None, file_bytes: bytes | None = None, filename: str | None = None) -> dict: ...
    def disconnect(self, ctx: ProviderContext) -> None: ...
    def sync(self, ctx: ProviderContext, options: dict | None = None) -> SyncResult: ...

    # Optional CSV import hooks (required if 'csv_import' in manifest.capabilities)
    def detect_csv(self, csv_text: str) -> bool: return False
    def parse_csv(self, csv_text: str, tz_offset_mins: int = 0) -> CsvImportResult: ...

    # Optional activity picker hooks (for wearables advertising 'activities')
    def list_activities(self, ctx: ProviderContext, limit: int = 20) -> dict: ...
    def import_activity(self, ctx: ProviderContext, **kwargs) -> dict: ...
```
