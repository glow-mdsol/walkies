# Tasks: Dual-Mode Exercise & Lifestyle UI Redesign

**Input**: Design documents from `/specs/006-dual-mode-ui-redesign/`  
**Prerequisites**: `plan.md`, `spec.md`, `research.md`, `data-model.md`, `contracts/ui-contracts.md`, `quickstart.md`

**Verification Gates**: ESLint (`npm --prefix frontend run lint`), Vite production build (`npm --prefix frontend run build`), zero `window.alert`/`window.confirm` grep check, and full backend regression test suite (`uv run --directory backend pytest -v`).

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Maps to user story (`US1`–`US5`) from `spec.md`

---

## Phase 1: Setup (Shared Dependencies & Typography)

**Purpose**: Install vector icons, load typography, and eliminate pre-paint dark-mode flash.

- [x] T001 Install `lucide-react` in `frontend/package.json` via `npm --prefix frontend install lucide-react`
- [x] T002 [P] Update `frontend/index.html` to load Google Fonts `Inter` + `JetBrains Mono` (`display=swap`), set unified `<title>Walkies — Exercise & Glycemic Intelligence</title>`, and add pre-paint `data-theme` initialization script reading `walkies.theme` / `prefers-color-scheme`

---

## Phase 2: Foundational (Design System Tokens, Context Providers & Icon Utilities)

**Purpose**: Core Light/Dark CSS tokens, React UI providers (`Theme`, `Toast`, `Confirm`), and vector sport/modality helpers that every user story builds upon.

- [x] T003 Overhaul `frontend/src/index.css` with semantic Light/Dark CSS custom properties (`[data-theme="light"]`, `[data-theme="dark"]`), mode accent tokens (`[data-mode="exercise"]`, `[data-mode="lifestyle"]`), typography utilities (`.mono-num` / `tabular-nums`), sticky shell, mode switcher pill, KPI hero cards, drawers, modals, popovers, toasts, and mobile responsive rules (`<= 640px`)
- [x] T004 [P] Create `frontend/src/context/ThemeContext.jsx` providing `ThemeProvider`, `useTheme()`, and `useChartTheme()` synced to `localStorage['walkies.theme']` and `document.documentElement.dataset.theme`
- [x] T005 [P] Create `frontend/src/context/ToastContext.jsx` providing `ToastProvider` and `useToast()` with accessible bottom-right toast stack (`aria-live="polite"`)
- [x] T006 [P] Create `frontend/src/context/ConfirmContext.jsx` providing `ConfirmProvider` and `useConfirm()` Promise API backed by an accessible `role="alertdialog"` modal
- [x] T007 [P] Update `frontend/src/utils/activityTypes.js` to expose `SportIcon` (using `lucide-react` icons for every sport type) and dark-mode-safe CSS variable modality styling while keeping backward-compatible helpers
- [x] T008 Wire `ThemeProvider`, `ToastProvider`, and `ConfirmProvider` in `frontend/src/main.jsx`

**Checkpoint**: Foundation ready — theme switching, toasts, confirmation dialogs, and semantic tokens are available app-wide.

---

## Phase 3: User Story 1 & User Story 2 — Dual-Mode App Shell, Theme Toggle & Reusable Popovers (Priority: P1) 🎯 MVP

**Goal**: Separate Exercise Mode (`Activities` | `Routes` + `+ Add Activity`) and Lifestyle Mode (`Daily Timeline` | `Multi-Day Trends` + `+ Import CGM CSV`) in a sleek sticky `Walkies` shell with Light/Dark theme toggle, compact user menu, and zero legacy gradient/banner chrome.

**Independent Test**: Toggle between `Exercise` and `Lifestyle` modes and reload to verify persistence; toggle Light/Dark theme across shell states; confirm public `?share=` links render a clean read-only header with theme toggle only.

- [x] T009 [P] [US2] Create `frontend/src/components/SharePopover.jsx` — compact `Share` button + anchored popover for creating, copying (with toast confirmation), listing, and revoking (`useConfirm`) public share links across `walk`, `daily`, and `range` targets
- [x] T010 [P] [US1] Create `frontend/src/components/LandingPage.jsx` — modern unauthenticated `Walkies` hero highlighting **Exercise Mode** and **Lifestyle Mode** side-by-side, Google Sign-In CTA, public share code entry, and refreshed `PersonasSection`
- [x] T011 [P] [US2] Refresh `frontend/src/components/PersonasSection.jsx` to replace raw emojis with `lucide-react` icons and use semantic Light/Dark CSS tokens
- [x] T012 [US1] Refactor `frontend/src/App.jsx` into the Dual-Mode sticky App Shell: unified `Walkies` wordmark, top-level `Exercise` | `Lifestyle` Mode Switcher pill (`localStorage['walkies.appMode']` + `data-mode`), mode-scoped sub-navigation (`Activities` \| `Routes` vs `Daily Timeline` \| `Multi-Day Trends`), contextual primary CTA (`+ Add Activity` vs `+ Import CGM CSV`), `Sync` drawer trigger, Light/Dark toggle, compact account/settings controls, clean cross-mode Lifestyle → Exercise transition (`returnToMode`), and minimal read-only `?share=` shell

**Checkpoint**: Dual-Mode navigation shell, unified branding, and Light/Dark theme infrastructure are operational.

---

## Phase 4: User Story 3 — Contextual Sync & Mode-Scoped Import Drawers (Priority: P2)

**Goal**: Reclaim above-the-fold vertical space by moving provider sync into a slide-over `SyncDrawer` and splitting workout import (`+ Add Activity`) from 24h CGM CSV import (`+ Import CGM CSV`) in `ImportDrawer`.

**Independent Test**: Open header `Sync` drawer, verify connected/disconnected states and toast feedback on sync; open `+ Add Activity` in Exercise Mode (Garmin picker + FIT upload) and `+ Import CGM CSV` in Lifestyle Mode (CareLink/Dexcom/Tandem CSV upload).

- [x] T013 [P] [US3] Create `frontend/src/components/SyncDrawer.jsx` — slide-over drawer exposing sync lookback selector (`3d`/`7d`/`14d`/`30d`), Garmin / CareLink / Dexcom status badges, per-provider & sync-all buttons with loading spinners, toast feedback, and Settings deep-link when no providers are connected
- [x] T014 [P] [US3] Refactor `frontend/src/components/UploadForm.jsx` to accept `mode="exercise" | "lifestyle"` so Exercise shows Garmin workout selection + FIT/GPX/CSV activity upload and Lifestyle shows standalone multi-provider CGM/Pump CSV import cleanly without redundant wrappers, using semantic theme tokens and `useToast()`
- [x] T015 [US3] Create `frontend/src/components/ImportDrawer.jsx` wrapping `UploadForm` in a clean modal/drawer header (`Add Activity` vs `Import CGM / Pump CSV`), Escape/backdrop dismiss, and connect it into `frontend/src/App.jsx` alongside `SyncDrawer`

**Checkpoint**: Above-the-fold Sync bar and third Upload tab are completely replaced by clean contextual drawers.

---

## Phase 5: User Story 4 — Refreshed Exercise Mode Views (Library, Analysis & Route Compare) (Priority: P2)

**Goal**: Modernize Exercise Mode (`WalkList`, `WalkAnalysisView`, `RouteCompare`) with library KPIs, search + Sport/Modality filter bar, activity hero KPI strip, `SharePopover`, dark-mode-safe Recharts, and zero native `alert()`/`confirm()` calls.

**Independent Test**: Filter/search activities in Light and Dark mode; delete via `ConfirmDialog`; open outdoor GPS & indoor non-GPS activities and verify hero KPIs, 2-click modality override toast, `%HRR` badge, `SharePopover`, and `Routes` comparison charts.

- [x] T016 [P] [US4] Refresh `frontend/src/components/WalkList.jsx`: add Exercise summary KPI strip, search input + Sport/Modality filter bar, modern cards with `SportIcon`, tabular metrics, semantic dark-safe styles, and replace `confirm()` with `useConfirm()` + `useToast()`
- [x] T017 [P] [US4] Refresh `frontend/src/components/RouteCompare.jsx`: replace hardcoded chart/card colors with `useChartTheme()` and semantic CSS variables, and align layout with Exercise Mode `Routes` sub-tab
- [x] T018 [US4] Refresh `frontend/src/components/WalkAnalysisView.jsx`: clean breadcrumb header (supporting `← Back to Lifestyle Daily` when opened from Lifestyle), move share management into `SharePopover`, add tabular KPI hero strip, replace all `alert()` calls with `useToast()`, preserve 2-click modality override / `%HRR` provenance / indoor time-axis / paired sessions, and convert all Recharts axes/grids/tooltips and inline surfaces to `useChartTheme()` and semantic CSS variables

**Checkpoint**: Complete Exercise Mode workspace is modernized and fully verified in Light and Dark modes.

---

## Phase 6: User Story 5 — Refreshed Lifestyle Mode, Settings & System Logs (Priority: P3)

**Goal**: Modernize Lifestyle Mode (`DailyAggregateView`), `UserSettings`, `DexcomSyncModal`, and `SystemLogsSection` with controlled Lifestyle sub-navigation, unified hero KPIs, dark-mode-safe charts/panels, and zero native `alert()`/`confirm()` dialogs.

**Independent Test**: Switch `Daily Timeline` ↔ `Multi-Day Trends` from Lifestyle sub-nav; click `Inspect Activity` to jump to Exercise Mode; open all Settings tabs & System Logs in Light and Dark themes; verify disconnect/clear/delete actions use `ConfirmDialog` + `Toast`.

- [x] T019 [P] [US5] Refresh `frontend/src/components/DailyAggregateView.jsx`: accept controlled `activeTab` (`'daily' | 'trends'`) synced with Lifestyle sub-nav (with fallback internal toggle for public share views), move share management into `SharePopover`, add Lifestyle KPI hero strip, pass `{ fromLifestyle: true }` when clicking `Inspect Activity`, and convert Recharts & inline colors to `useChartTheme()` and semantic CSS tokens
- [x] T020 [P] [US5] Refresh `frontend/src/components/UserSettings.jsx` and `frontend/src/components/DexcomSyncModal.jsx`: convert all inline light-only hex styles to semantic CSS tokens, replace raw emoji headers with `lucide-react` icons, and replace all `window.alert()` / `window.confirm()` calls with `useToast()` and `useConfirm()`
- [x] T021 [P] [US5] Refresh `frontend/src/components/SystemLogsSection.jsx`: convert all inline light-only hex colors (`#f8fafc`, `#fff`, `#1e293b`, etc.) to semantic CSS tokens so both `My Diagnostic Logs` and `Admin Diagnostic Console` render cleanly in Light & Dark modes, and replace `window.confirm()` / `alert()` with `useConfirm()` + `useToast()`

**Checkpoint**: Every authenticated, settings, diagnostic, landing, and public share view conforms to the unified Dual-Mode Light/Dark design system.

---

## Phase 7: Polish, Quality Gates & Documentation Sync

**Purpose**: Verify zero regressions, zero native alerts/confirms, clean lint/build/test gates, and synchronize repo docs.

- [x] T022 Run static grep gate across `frontend/src/` confirming zero remaining `window.alert` / `alert(` / `window.confirm` / `confirm(` calls and zero `Trek GM` brand drift
- [x] T023 Run `npm --prefix frontend run lint` and fix any ESLint 9 errors or React Hook warnings across all new/modified components
- [x] T024 Run `npm --prefix frontend run build` and verify clean Vite production bundle compilation
- [x] T025 Run full backend regression suite `uv run --directory backend pytest -v` and confirm 100% pass rate
- [x] T026 [P] Update `AGENTS.md` and `CLAUDE.md` (if needed) to note the Dual-Mode UI shell (`006-dual-mode-ui-redesign`) and new frontend component layout

---

## Dependencies & Execution Order

- **Phase 1 (Setup)** → **Phase 2 (Foundational)** must complete first (`lucide-react`, fonts, CSS tokens, and `Theme`/`Toast`/`Confirm` providers).
- **Phase 3 (US1 & US2 App Shell)** depends on Phase 2 and establishes the Dual-Mode shell and `SharePopover`.
- **Phase 4 (US3 Drawers)**, **Phase 5 (US4 Exercise Mode)**, and **Phase 6 (US5 Lifestyle/Settings/Logs)** can execute sequentially or in parallel per component file once Phase 3's shell contracts are in place.
- **Phase 7 (Polish & Gates)** runs after all implementation tasks complete.
