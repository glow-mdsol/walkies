# Implementation Plan: Modular Provider Integration Architecture

**Branch**: `007-modular-provider-architecture` | **Date**: 2026-12-20 | **Spec**: [spec.md](./spec.md)  
**Input**: Feature specification from `/specs/007-modular-provider-architecture/spec.md`

## Summary

Refactor all four existing Walkies data integrations (`garmin`, `carelink`, `dexcom`, `tandem`) into a uniform plugin-style **`ProviderAdapter` + `ProviderRegistry`** package under `backend/telemetry/providers/`, backed by a normalized tenant-isolated `provider_connections` table in `backend/analytics/db.py`, a generic `/api/providers/*` FastAPI router, and a manifest-driven frontend (`App.jsx`, `SyncDrawer.jsx`, `UserSettings.jsx`, `UploadForm.jsx`). All legacy `/api/garmin/*`, `/api/carelink/*`, `/api/dexcom/*`, `/api/telemetry/import`, and `user_settings` contracts remain 100% backward-compatible thin facades.

## Technical Context

**Language/Version**: Python 3.12+ (`uv`), FastAPI, SQLite/PostgreSQL (`backend/analytics/db.py`); React 19 / Vite 6 (`frontend/`)  
**Primary Dependencies**: Existing repo dependencies only (`fastapi`, `garminconnect`, `requests`, `lucide-react`, `recharts`) — zero new external packages  
**Storage**: SQLite/PostgreSQL (`provider_connections` table + backward-compatible projection to `user_settings`); per-user gitignored token directories under `{DATA_DIR}/{user_sub}/.<provider>/`  
**Testing**: `uv run --directory backend pytest -v`, `uv run --project backend --group dev ruff check backend/`, `npm --prefix frontend run lint`, `npm --prefix frontend run build`  
**Target Platform**: Linux/Windows local dev & Docker / Google Cloud Run deployment  
**Project Type**: Full-stack web application (`backend/` + `frontend/`)  
**Constraints**: Zero breaking API changes, zero clinical/analytics formula changes, strict `user_sub` tenant isolation, all upstream APIs mocked in unit tests

## Constitution Check

*Evaluated pre-design and post-design against Walkies Constitution v1.3.0:*

| Principle | Pre-Design Status | Post-Design Verification |
|---|---|---|
| **I. Clinical & Metabolic Accuracy** | PASS — Zero changes to glycemic thresholds, IOB, `%HRR`, or unit conversion math. | PASS — All normalizers preserve exact canonical `mmol/L`, UTC timestamps, and event metadata. |
| **II. Data Privacy, Security & Tenant Isolation** | PASS — `provider_connections` keyed by `(user_sub, provider_id)`; secrets never stored in DB. | PASS — Token cleanup on disconnect/reconnect enforced uniformly across Garmin, CareLink, and Dexcom; `delete_user_data` purges `provider_connections`. |
| **III. Deterministic & Versioned Analytics** | PASS — No analytics formula or cache schema changes. | PASS — Daily/walk recomputation triggers preserved identically after sync/import. |
| **IV. Test-Verified Quality & External Mocking** | PASS — All 108 existing tests must stay green plus new modular provider tests with mocked clients. | PASS — Dedicated `test_provider_architecture.py` covers registry, synthetic plugin, uniform expiry/reconnect across CareLink/Dexcom/Garmin, and CSV auto-detection. |
| **V. Discrete Scope, Branch & PR Discipline** | PASS — Dedicated branch `007-modular-provider-architecture` off `main` (`79454a9`). | PASS — Strictly refactors existing 4 integrations + generic contract; zero unrequested new third-party integrations bundled. |
| **VI. Direct Provider Integration & Multi-Modal Telemetry (USP)** | PASS — Directly strengthens Walkies' core USP by making new provider integrations plug-and-play. | PASS — Uniform `ProviderAdapter` contract spans wearables (`activities`, `epochs`), CGM/pumps (`cgm`, `insulin`), and file-only (`csv_import`) ecosystems. |
| **VII. Evidence-Based Design & Scientific Literature Review** | PASS — Architectural refactor with no new physiological models. | PASS — Documented in `research.md`. |

## Project Structure

### Documentation (this feature)

```text
specs/007-modular-provider-architecture/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   └── provider-contracts.md
├── checklists/
│   └── requirements.md
└── tasks.md
```

### Source Code

```text
backend/
├── analytics/
│   └── db.py                             # Add provider_connections table, CRUD helpers, dynamic source_provider validation, delete_user_data cleanup
├── carelink_client2.py                   # Thin backward-compatible re-export shim -> telemetry.providers.carelink.client
├── main.py                               # Mount generic providers router; slim legacy /api/garmin/*, /api/carelink/*, /api/dexcom/*, /api/telemetry/import to thin adapter facades
├── telemetry/
│   ├── __init__.py                       # Export providers registry & base types alongside legacy exports
│   ├── carelink_normalizer.py            # Thin re-export shim -> telemetry.providers.carelink.normalizer
│   ├── dexcom_client.py                  # Thin re-export shim -> telemetry.providers.dexcom.client
│   ├── garmin_epochs.py                  # Thin re-export shim -> telemetry.providers.garmin.epochs
│   ├── tandem_parser.py                  # Thin re-export shim -> telemetry.providers.tandem.parser + registry-based detect_and_parse_telemetry_csv
│   └── providers/
│       ├── __init__.py                   # Registers garmin, carelink, dexcom, tandem into default ProviderRegistry
│       ├── base.py                       # ProviderAdapter ABC, ProviderManifest, ProviderContext, ProviderStatus, SyncResult, CsvImportResult, typed exceptions, tokenstore helpers
│       ├── registry.py                   # ProviderRegistry + registry-backed CSV auto-detector
│       ├── router.py                     # Generic FastAPI router: GET /api/providers, POST /api/providers/{id}/connect|sync|disconnect
│       ├── garmin/
│       │   ├── __init__.py
│       │   ├── adapter.py                # GarminProviderAdapter (connect/MFA, sync, list_activities, import_activity, disconnect, expiry status)
│       │   ├── client.py                 # Tokenstore management, expiry detection, Garmin client factory & error classification
│       │   └── epochs.py                 # Moved from telemetry/garmin_epochs.py
│       ├── carelink/
│       │   ├── __init__.py
│       │   ├── adapter.py                # CareLinkProviderAdapter (token_upload connect, sync, disconnect, detect_csv, parse_csv, expiry status)
│       │   ├── client.py                 # Moved from backend/carelink_client2.py
│       │   └── normalizer.py             # Moved from telemetry/carelink_normalizer.py
│       ├── dexcom/
│       │   ├── __init__.py
│       │   ├── adapter.py                # DexcomProviderAdapter (credentials_region connect, sync, disconnect, detect_csv, parse_csv, expiry status)
│       │   └── client.py                 # Moved from telemetry/dexcom_client.py (client + Clarity CSV parser)
│       └── tandem/
│           ├── __init__.py
│           ├── adapter.py                # TandemProviderAdapter (csv_only, detect_csv, parse_csv)
│           └── parser.py                 # Moved from telemetry/tandem_parser.py
└── tests/
    └── test_provider_architecture.py     # Unit & integration tests: registry, synthetic plugin, CareLink/Dexcom/Garmin expiry+reconnect, CSV auto-detection, tenant isolation

frontend/src/
├── App.jsx                               # Fetch GET /api/providers, generic handleProviderSync, unified expired-provider banner
└── components/
    ├── SyncDrawer.jsx                    # Manifest-driven provider sync list (any cloud_sync provider)
    ├── ProviderIntegrationCard.jsx       # Reusable manifest-driven Connect/Reconnect/Disconnect card (credentials_mfa, token_upload, credentials_region, credentials)
    ├── UserSettings.jsx                  # Unified Integrations tab powered by ProviderIntegrationCard + legacy deep-link compatibility
    ├── ImportDrawer.jsx                  # Pass providers manifest to UploadForm
    └── UploadForm.jsx                    # Dynamic CSV provider selector from csv_import capabilities
```

## Complexity Tracking

No Constitution violations or complexity waivers required.
