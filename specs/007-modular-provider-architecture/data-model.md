# Data Model: Modular Provider Integration Architecture

**Feature Branch**: `007-modular-provider-architecture`  
**Date**: 2026-12-20

## 1. Database Table: `provider_connections` (`backend/analytics/db.py`)

```sql
CREATE TABLE IF NOT EXISTS provider_connections (
    user_sub TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'disconnected', -- 'disconnected' | 'connected' | 'expired'
    account_label TEXT,                          -- e.g. email, username, or device display label
    config_json TEXT,                            -- non-secret provider config JSON (e.g. {"region": "ous"})
    last_sync_at TEXT,                           -- ISO-8601 UTC timestamp of last successful sync
    session_expired_at TEXT,                     -- ISO-8601 UTC timestamp when 401/expiry was detected
    error_message TEXT,                          -- latest sanitized auth/sync error message
    updated_at TEXT NOT NULL,                    -- ISO-8601 UTC timestamp
    PRIMARY KEY (user_sub, provider_id)
);
```

### Tenant Isolation & Security
- Primary key is `(user_sub, provider_id)` — every query filters strictly by `user_sub`.
- **Secrets are NEVER stored in `provider_connections` or `config_json`**: OAuth/session tokens stay on disk inside `{DATA_DIR}/{user_sub}/.<provider_id>/` (gitignored) and are wiped upon disconnect or fresh reconnect.
- `delete_user_data(user_sub)` also deletes all rows from `provider_connections WHERE user_sub = ?`.

### Backward-Compatible Projection with `user_settings`
- When `get_provider_connection(user_sub, provider_id)` or `list_provider_connections(user_sub)` runs and no row exists yet for a legacy connected provider (`garmin_email`, `carelink_email`, `dexcom_username` in `user_settings`), a compatibility projection creates/returns the connected record cleanly so existing users migrate transparently.
- Connecting/disconnecting via `/api/providers/{id}/*` mirrors `garmin_email`, `carelink_email`, `dexcom_username`, `dexcom_region`, `last_garmin_sync_at`, and `last_cgm_sync_at` into `user_settings` for 100% legacy compatibility.

---

## 2. Python Domain Models (`backend/telemetry/providers/base.py`)

### `ProviderManifest` (frozen dataclass)
| Field | Type | Description |
|---|---|---|
| `id` | `str` | Canonical slug (`"garmin"`, `"carelink"`, `"dexcom"`, `"tandem"`) |
| `display_name` | `str` | Human-readable name (`"Garmin Connect"`, `"Medtronic CareLink"`, etc.) |
| `category` | `str` | `"wearable" \| "cgm" \| "pump" \| "hybrid"` |
| `description` | `str` | Concise 1-line summary shown in SyncDrawer & Settings |
| `auth_flow` | `str` | `"credentials_mfa" \| "token_upload" \| "credentials_region" \| "credentials" \| "csv_only"` |
| `capabilities` | `tuple[str, ...]` | Subset of `("cloud_sync", "activities", "epochs", "cgm", "insulin", "csv_import", "auto_fetch")` |
| `supports_date_range` | `bool` | Whether `sync()` accepts `start_date` / `end_date` |
| `csv_format_label` | `str \| None` | Label for CSV dropdown (e.g., `"Dexcom Clarity CSV (mg/dL or mmol/L)"`) |
| `regions` | `tuple[dict, ...]` | Optional region choices for `credentials_region` flow (`us`, `ous`) |
| `token_dir_name` | `str \| None` | Subdirectory under `{data_root}` (e.g., `".garminconnect"`, `".carelink"`, `".dexcom"`) |

### `ProviderStatus` (dataclass)
```python
@dataclass
class ProviderStatus:
    provider_id: str
    status: str                  # 'disconnected' | 'connected' | 'expired'
    account_label: str | None = None
    config: dict[str, Any] = field(default_factory=dict)
    last_sync_at: str | None = None
    session_expired_at: str | None = None
    error_message: str | None = None
```

### `SyncResult` & `CsvImportResult` (dataclasses)
```python
@dataclass
class SyncResult:
    provider_id: str
    status: str = "ok"
    start_date: str | None = None
    end_date: str | None = None
    days_synced: int = 0
    events_upserted: int = 0
    epochs_upserted: int = 0
    activities_imported: list[dict] = field(default_factory=list)
    synced_walks: list[dict] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)

@dataclass
class CsvImportResult:
    provider_id: str
    source_unit: str             # 'mmol/L' | 'mg/dL'
    events: list[dict]
```

### Typed Provider Exceptions
- `ProviderConfigError(Exception)` → maps to `HTTP 400`
- `ProviderAuthError(Exception)` → maps to `HTTP 401`, automatically marks `provider_connections.status = "expired"`
- `ProviderRateLimitError(Exception)` → maps to `HTTP 429`
- `ProviderUpstreamError(Exception)` → maps to `HTTP 502`
