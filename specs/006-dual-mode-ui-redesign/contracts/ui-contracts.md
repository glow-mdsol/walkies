# UI Component & Shell Contracts

**Feature Branch**: `006-dual-mode-ui-redesign`  
**Date**: 2026-12-06

All existing REST API contracts (`/api/activities/*`, `/api/walks/*`, `/api/daily/*`, `/api/user/settings`, `/api/garmin/*`, `/api/carelink/*`, `/api/dexcom/*`, `/api/share/*`, `/api/system/logs*`) remain unchanged. Below are the frontend component interfaces and behavioral contracts for the Dual-Mode UI redesign.

---

## 1. Sticky App Shell (`App.jsx`)

### Authenticated Header Layout
- **Left**: `Walkies` brand mark (Activity pulse SVG icon + crisp `Walkies` wordmark; clicking resets `selectedWalkId` to library/home of current mode).
- **Center**: Top-level **Mode Switcher segmented pill**:
  - `Exercise` (emerald accent when active; `Activity` / `Dumbbell` icon)
  - `Lifestyle` (indigo accent when active; `Sun` / `CalendarClock` icon)
- **Right**: Utility cluster:
  - `Sync` button (opens `SyncDrawer`; shows active sync spinner when syncing or connected-provider dot)
  - Light/Dark Theme Toggle icon button (`Sun` / `Moon` with `aria-label="Switch to dark theme"` / `"Switch to light theme"`)
  - `Settings` icon button (or opens Settings overlay/view)
  - Compact User Avatar / Account chip with Sign Out action (replaces standalone `"Signed in as..."` card)

### Mode-Scoped Sub-Navigation Bar (Sticky below header or integrated second row)
- **Exercise Mode (`appMode === 'exercise'`)**:
  - Left tabs: `Activities` | `Routes`
  - Right contextual primary CTA: `+ Add Activity` (opens `ImportDrawer` with `mode="exercise"`)
- **Lifestyle Mode (`appMode === 'lifestyle'`)**:
  - Left tabs: `Daily Timeline` | `Multi-Day Trends`
  - Right contextual primary CTA: `+ Import CGM CSV` (opens `ImportDrawer` with `mode="lifestyle"`)

### Public Share Mode (`?share=<token>`) & Unauthenticated Landing Mode
- **Public Share Mode**: Renders minimal sticky header with `Walkies` wordmark, read-only badge (`Shared Activity` / `Shared Daily Summary` / `Shared Trends`), and Light/Dark theme toggle ONLY. Hides Mode Switcher, Sync, Settings, Import CTAs, and all mutating actions.
- **Unauthenticated Landing**: Minimal header (`Walkies` wordmark + Light/Dark toggle) + modern hero showcasing **Exercise Mode** and **Lifestyle Mode** side-by-side, Google Sign-In button, Share Code lookup input, and refreshed `PersonasSection`.

---

## 2. Shared Infrastructure Components

### `ThemeContext` (`frontend/src/context/ThemeContext.jsx`)
- Exports `ThemeProvider`, `useTheme()` → `{ theme, isDark, toggleTheme, setTheme }`, and `useChartTheme()` → `{ grid, axis, tooltipBg, tooltipBorder, tooltipText, tirFill, hypoFill }`.
- Syncs `document.documentElement.dataset.theme = theme`.

### `ToastContext` (`frontend/src/context/ToastContext.jsx`)
- Exports `ToastProvider`, `useToast()` → `{ toast, success, error, info, warning, dismiss }`.
- Renders floating viewport stack (`z-index: 1100`) with icons (`CheckCircle2`, `AlertCircle`, `Info`, `AlertTriangle`), dismiss button, and keyboard/screen-reader `aria-live="polite"`.

### `ConfirmContext` (`frontend/src/context/ConfirmContext.jsx`)
- Exports `ConfirmProvider`, `useConfirm()` → `confirm({ title, description, confirmLabel, cancelLabel, tone }) => Promise<boolean>`.
- Renders centered accessible modal (`role="alertdialog"`, `aria-modal="true"`, Escape closes with `false`).

### `SyncDrawer` (`frontend/src/components/SyncDrawer.jsx`)
- Props: `{ open, onClose, apiFetch, settings, days, onDaysChange, syncState, onSyncAll, onSyncGarmin, onSyncCarelink, onSyncDexcom, onOpenSettings }`.
- Slide-over panel from right (full-width sheet on mobile `<= 640px`).
- Shows sync lookback selector (`3d`, `7d`, `14d`, `30d`), connected provider status pills (Garmin Connect, Medtronic CareLink, Dexcom Share), individual & combined sync triggers, last sync summary, and quick `"Connect in Settings"` CTAs if no providers are connected.

### `ImportDrawer` (`frontend/src/components/ImportDrawer.jsx`)
- Props: `{ open, mode, onClose, apiFetch, settings, onUploaded }`.
- Wraps refactored `UploadForm` in a clean modal/drawer:
  - `mode="exercise"`: Exposes Garmin workout selector (if Garmin connected) + Manual Activity Upload (FIT/GPX + optional CGM CSV overlay), sport/modality preview, and date/name inputs.
  - `mode="lifestyle"`: Exposes standalone multi-provider 24h CGM/Pump CSV importer (CareLink, Dexcom Clarity, Tandem t:connect) with clear auto-detection guidance and zero FIT/workout-only fields.

### `SharePopover` (`frontend/src/components/SharePopover.jsx`)
- Props: `{ apiFetch, shareType, targetId, label }`.
- Compact `Share` button that toggles an anchored popover card to:
  - Generate a new public share link (`POST /api/share`)
  - Copy existing link URL with toast feedback (`Link copied`)
  - List active links for the current target and revoke (`DELETE /api/share/{token}`) using `useConfirm()`.

---

## 3. Mode Views Contracts

### Exercise Mode: `WalkList.jsx`
- Displays top **Exercise Summary KPI Strip** (Total Activities, Total Distance/Hours, Multi-Sport Breakdown / Avg BG Change if present).
- Filter bar: Text search input (matches name, date, sport) + Sport filter dropdown/chips + Modality filter pills (`All`, `Aerobic`, `Interval`, `Resistance`, `Mixed`).
- Refreshed activity cards with crisp `SportIcon` (`lucide-react`), modality semantic pill, indoor/GPS tag, tabular-mono metrics (distance or duration, HR, glucose delta), star rating, and `Delete` action using `useConfirm()` + `useToast()`.

### Exercise Mode: `WalkAnalysisView.jsx`
- Clean breadcrumb header: `← Back to Activities` (or `← Back to Lifestyle Daily` when `returnToMode === 'lifestyle'`), inline editable title, star rating, 2-click Modality override pill, `%HRR` provenance pill, and `SharePopover` (hidden on public share).
- **KPI Hero Strip** (tabular `JetBrains Mono`): Duration / Distance, Glucose Start→End & Delta (`mmol/L` or `mg/dL`), Time In Range %, Mean/Max HR + `%HRR` Peak, and Exercise Risk / Recovery Carbs badge.
- Preserves 100% of existing charts, indoor time-axis fallback (`xAxisMode="time"`), paired-session banners, SmartGuard events, IOB, weather, and Leaflet GPS map, updated to use `useChartTheme()` and CSS variables (zero hardcoded light-only inline backgrounds).

### Exercise Mode: `RouteCompare.jsx`
- Rendered directly inside Exercise Mode's `Routes` sub-tab (no longer hidden in header).
- Uses `useChartTheme()` for all comparison `LineChart` grids/axes/tooltips and semantic CSS variables for cards/tables.

### Lifestyle Mode: `DailyAggregateView.jsx`
- Accepts controlled prop `activeTab` (`'daily' | 'trends'`, defaulting cleanly to internal state on public `?share=` links where Lifestyle sub-nav is hidden).
- Compact date picker / trend range selector bar + `SharePopover` + Garmin auto-fetch status pill.
- Unified **Lifestyle KPI Hero Strip** (Total Steps, Mean Glucose, TIR %, TBR/TAR %, Active Epochs / Insulin Total).
- Clicking `Inspect Activity` on a recorded workout invokes `onSelectWalk(walkId, { fromLifestyle: true })` to transition into Exercise Mode cleanly.
- All Recharts panels and cards use `useChartTheme()` and semantic CSS variables.

### `UserSettings.jsx` & `SystemLogsSection.jsx`
- Adopt semantic CSS tokens (`--surface`, `--surface-tint`, `--border`, `--text`) so every tab (Clinical Profile, Physiological Profile, Garmin, CareLink, Dexcom, System Logs, Danger Zone) works seamlessly in Light and Dark mode.
- Replace all `alert()` and `confirm()` calls with `useToast()` and `useConfirm()`.
- Preserve RBAC (`is_admin` console vs `My Diagnostic Logs`) and `mmol/L` ↔ `mg/dL` switching verbatim.
