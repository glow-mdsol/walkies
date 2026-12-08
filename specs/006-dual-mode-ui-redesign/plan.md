# Implementation Plan: Dual-Mode Exercise & Lifestyle UI Redesign

**Branch**: `006-dual-mode-ui-redesign` | **Date**: 2026-12-06 | **Spec**: [spec.md](./spec.md)  
**Input**: Feature specification from `/specs/006-dual-mode-ui-redesign/spec.md`

## Summary

Modernize the Walkies web frontend into a clean, dual-mode **Clinical-Athletic** application separating **Exercise Mode** (`Activities`, `Routes`, `+ Add Activity`, emerald/teal accent) from **Lifestyle Mode** (`Daily Timeline`, `Multi-Day Trends`, `+ Import CGM CSV`, indigo/sky accent) via a sleek sticky top-level Mode Switcher pill. Upgrade the entire UI to a semantic Light + Dark CSS token system, load `Inter` + `JetBrains Mono` (`tabular-nums`), replace raw emoji chrome with `lucide-react` vector icons, unify branding to `Walkies`, relocate Sync and Import controls into contextual drawers and Share link management into a compact `SharePopover`, and replace every `window.alert()` / `window.confirm()` call with accessible non-blocking toasts and confirmation modals — with zero breaking backend changes.

## Technical Context

**Language/Version**: JavaScript (ES2022 / JSX), React 19.0.0, CSS3 custom properties  
**Primary Dependencies**: Vite 6.3.2, Recharts 3.8.1, Leaflet 1.9.4 / react-leaflet 5.0.0, `@react-oauth/google` 0.12.2, **`lucide-react`** (newly added lightweight vector icon library)  
**Storage**: Browser `localStorage` (`walkies.appMode`, `walkies.theme`, existing auth/filter keys); zero backend DB changes  
**Testing & Verification**: ESLint 9 (`npm --prefix frontend run lint`), Vite production build (`npm --prefix frontend run build`), backend regression suite (`uv run --directory backend pytest -v`)  
**Target Platform**: Responsive modern web browsers (Desktop `>=1024px`, Tablet `768px`, Mobile `<=640px`), Light & Dark themes  
**Project Type**: Frontend SPA (`frontend/`) consuming existing FastAPI backend (`backend/`)  
**Performance Goals**: Zero FOUC on Dark Mode reload (inline pre-paint theme script in `index.html`); minimal bundle delta via tree-shaken `lucide-react` imports; 60fps transitions on drawers/mode switching  
**Constraints**: Zero backend API/DB breaking changes; preserve 100% of `001`–`005` clinical features, RBAC scoped logs, `mmol/L`↔`mg/dL` switching, and public `?share=` tenant isolation  
**Scale/Scope**: ~10 existing components + ~7 new focused UI shell/context/drawer modules in `frontend/src/` + comprehensive `frontend/src/index.css` token overhaul

## Constitution Check

*GATE: Evaluated before Phase 0 research and re-checked after Phase 1 design against Walkies Constitution v1.3.0.*

| Principle | Pre-Design Status | Post-Design Verification |
|---|---|---|
| **I. Clinical & Metabolic Accuracy** | PASS — UI-only redesign; zero changes to backend thresholds, IOB, `%HRR`, or unit conversion math (`mmol/L` ↔ `mg/dL`). | PASS — All clinical cards, `%HRR` provenance pills, SmartGuard indicators, and non-diagnostic disclaimers preserved across Light and Dark themes. |
| **II. Data Privacy, Security & Tenant Isolation** | PASS — Public `?share=` isolation and RBAC `is_admin` log views remain enforced. | PASS — Public Share shell explicitly strips authenticated chrome (Mode Switcher, Sync, Import, Settings, Delete, Modality override) while allowing Light/Dark toggle. |
| **III. Deterministic & Versioned Analytics** | PASS — No analytics calculation or cache schema changes. | PASS — `ETag` and `ANALYTICS_VERSION` behavior untouched. |
| **IV. Test-Verified Quality & External Mocking** | PASS — Must pass ESLint, Vite build, and full backend pytest suite. | PASS — Verification plan includes ESLint 0-error check, Vite build, zero `alert()`/`confirm()` grep gate, and `uv run --directory backend pytest -v`. |
| **V. Discrete Scope, Branch & PR Discipline** | PASS — Working on dedicated branch `006-dual-mode-ui-redesign` off `main` (`963e213`). | PASS — Strictly frontend UI redesign; zero opportunistic backend refactoring. |
| **VI. Direct Provider Integration & Multi-Modal Telemetry** | PASS — Garmin, CareLink, Dexcom, Tandem workflows remain first-class. | PASS — Elevated into cleaner `SyncDrawer` and mode-scoped `ImportDrawer` without losing any provider flow. |
| **VII. Evidence-Based Design & Scientific Literature Review** | PASS — No new physiological or glycemic models introduced. | PASS — Documented in `research.md`; existing evidence-based labels/citations retained intact. |

## Project Structure

### Documentation (this feature)

```text
specs/006-dual-mode-ui-redesign/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   └── ui-contracts.md
├── checklists/
│   └── requirements.md
└── tasks.md
```

### Source Code (`frontend/`)

```text
frontend/
├── package.json                          # Add lucide-react
├── index.html                            # Load Inter + JetBrains Mono, pre-paint theme init script, unified Walkies title
└── src/
    ├── main.jsx                          # Wrap App with ThemeProvider, ToastProvider, ConfirmProvider
    ├── index.css                         # Full Clinical-Athletic Light + Dark token system, mode accents, drawer/modal/toast/KPI styles
    ├── App.jsx                           # Dual-Mode sticky App Shell, Mode Switcher, sub-nav, drawer orchestration, Public Share & Landing routing
    ├── context/
    │   ├── ThemeContext.jsx              # Light/Dark state, localStorage persistence, useTheme() & useChartTheme()
    │   ├── ToastContext.jsx              # Non-blocking ARIA toast stack + useToast()
    │   └── ConfirmContext.jsx            # Accessible confirmation modal + useConfirm() Promise API
    ├── utils/
    │   ├── activityTypes.js              # Add lucide-react icon mapping + SportIcon helper + dark-safe modality badge tokens
    │   └── glucoseUnits.js               # Preserved unchanged
    └── components/
        ├── SyncDrawer.jsx                # Slide-over provider sync & lookback drawer
        ├── ImportDrawer.jsx              # Contextual modal wrapping UploadForm for mode='exercise' vs mode='lifestyle'
        ├── SharePopover.jsx              # Compact reusable Share Link create/copy/list/revoke popover
        ├── LandingPage.jsx               # Refreshed unauthenticated hero showcasing Exercise vs Lifestyle modes + Sign-In + Share lookup
        ├── PersonasSection.jsx           # Refreshed vector-icon audience cards using semantic theme tokens
        ├── UploadForm.jsx                # Refactored to support mode='exercise' | 'lifestyle' cleanly without duplicate headers
        ├── WalkList.jsx                  # Exercise Library KPI strip, search + Sport/Modality filters, modern cards, useConfirm/useToast
        ├── WalkAnalysisView.jsx          # Clean breadcrumb header, SharePopover, hero KPI strip, dark-safe Recharts & cards, useToast
        ├── RouteCompare.jsx              # Integrated Exercise Routes workspace with dark-safe Recharts & semantic tokens
        ├── DailyAggregateView.jsx        # Controlled activeTab ('daily'|'trends'), Lifestyle hero KPIs, SharePopover, dark-safe Recharts
        ├── UserSettings.jsx              # Semantic Light/Dark styling, useToast & useConfirm replacing all alerts/confirms
        ├── SystemLogsSection.jsx         # Semantic Light/Dark styling, useToast & useConfirm, preserved RBAC console
        └── DexcomSyncModal.jsx           # Updated to semantic tokens & lucide-react close icon
```

**Structure Decision**: Keep the existing single Vite/React frontend workspace (`frontend/src/`) and add small, focused `context/` providers and shell drawers (`SyncDrawer`, `ImportDrawer`, `SharePopover`, `LandingPage`) rather than introducing heavy state/UI libraries, keeping diffs reviewable and bundle size minimal.

## Complexity Tracking

No Constitution violations or complexity waivers required.
