# Phase 0 Research: Dual-Mode Exercise & Lifestyle UI Redesign

**Feature Branch**: `006-dual-mode-ui-redesign`  
**Date**: 2026-12-06

## 1. Information Architecture: Separating Exercise Mode & Lifestyle Mode

### Decision
Introduce a persistent **top-level Mode Switcher segmented pill** (`Exercise` | `Lifestyle`) in a sleek sticky app shell (`56px` desktop header + compact contextual sub-bar), replacing the legacy flat 3-tab strip (`Activities` | `Daily & Trends` | `Add Activity / Import`), hidden header `Routes` button, bulky `"Signed in as..."` card, and always-on `Sync Window` bar.

### Rationale
- **Distinct clinical mental models**: Walkies serves two complementary analytical rhythms:
  1. **Exercise Mode** (emerald/teal accent `--mode-accent`): Event-centric analysis of discrete structured workouts (`Activities` library, activity detail analysis, `Routes` GPS comparison, `+ Add Activity` drawer with Garmin workout picker & FIT/GPX upload).
  2. **Lifestyle Mode** (indigo/sky accent `--mode-accent`): Continuous 24-hour and multi-day living correlation (`Daily Timeline` 15-min epochs + CGM, `Multi-Day Trends` aggregates, `+ Import CGM CSV` drawer for CareLink/Dexcom/Tandem).
- **Controlled sub-navigation**: Elevating `DailyAggregateView`'s internal `'daily' | 'range'` toggle into Lifestyle Mode's sub-nav (`Daily Timeline` | `Multi-Day Trends`) eliminates double-nested navigation bars while preserving full standalone operation on public `?share=` links.
- **Cross-mode deep-linking**: Clicking `Inspect Activity` on a recorded workout inside Lifestyle Mode switches `appMode` to `'exercise'`, selects the activity, and remembers `originMode: 'lifestyle'` so a crisp back breadcrumb returns the user directly to their Lifestyle date if desired.

### Alternatives Considered
- **Persistent left sidebar**: Rejected — consumes 220–260px horizontal width needed by dense Recharts multi-panel time-series and Leaflet maps, especially on laptops (`1280px`) and tablets.
- **Keep flat 4-tab bar**: Rejected — blurs workout tracking with 24h continuous living and leaves no clear home for mode-scoped primary actions (`+ Add Activity` vs `+ Import CGM CSV`).

---

## 2. Visual System: Modern Clinical-Athletic Light + Dark Design Tokens

### Decision
Adopt a pure CSS custom-property design system (`frontend/src/index.css`) controlled by `<html data-theme="light|dark">` and `<body data-mode="exercise|lifestyle">`, paired with:
- **Typography**: Google Fonts `Inter` (weights 400/500/600/700, `display=swap`) for UI prose + `JetBrains Mono` (weights 400/500/600) with `font-variant-numeric: tabular-nums` for KPI hero metrics, glucose readings, timestamps, deltas, and `%HRR` percentages, with system font fallbacks.
- **Iconography**: `lucide-react` (tree-shakeable SVG icons) replacing legacy raw emoji chrome across navigation, sport badges (`ActivityIcon` helper in `utils/activityTypes.js`), alerts, sync triggers, and theme controls.
- **Brand unification**: Consistently display **`Walkies`** in `<title>`, header wordmark, landing hero, and footer (resolving `Walkies` vs `Trek GM` drift).

### Rationale
- **Zero framework churn**: Walkies already uses clean vanilla CSS (`index.css`) with no Tailwind toolchain. Upgrading CSS variables to semantic surface/text/border/status/chart tokens delivers crisp Oura / Linear / Apple Health polish with zero build complexity and instant Light/Dark switching.
- **Chart readability in Dark Mode**: Recharts `<CartesianGrid>`, `<XAxis>`, `<YAxis>`, `<Tooltip>`, and `<ReferenceArea>` currently hardcode light hex values (`#e2e8f0`, `#64748b`, `#ffffff`). Introducing a lightweight `useChartTheme()` hook (reading semantic CSS tokens or theme state) plus semantic CSS variables (`--chart-grid`, `--chart-axis`, `--chart-tooltip-bg`, `--chart-tooltip-border`, `--chart-tir-band`) guarantees legible dark-mode charts without altering any clinical data curves.
- **Clinical semantic colors preserved**: Glycemic zones retain unambiguous clinical color cues across both themes (TIR emerald/green, hypo danger red, hyper amber/orange, insulin violet, HR rose), adjusted for WCAG AA contrast on both light (`#ffffff` / `#f8fafc`) and dark (`#0b0f17` / `#131926`) surfaces.

### Alternatives Considered
- **Adopt Tailwind CSS + shadcn/ui**: Rejected for this PR — would require rewriting build config and every CSS rule across 10+ large components (`WalkAnalysisView.jsx` is ~2,300 lines), increasing regression risk without improving end-user UX over well-structured semantic CSS tokens.

---

## 3. Non-Blocking Feedback & Contextual Drawers

### Decision
- Replace all 16 occurrences of `window.alert()` and `window.confirm()` across `WalkList.jsx`, `WalkAnalysisView.jsx`, `UserSettings.jsx`, and `SystemLogsSection.jsx` with:
  - `ToastProvider` + `useToast()` (`frontend/src/context/ToastContext.jsx`): stacked bottom-right ARIA `role="status"` / `aria-live="polite"` notifications with auto-dismiss and manual close.
  - `ConfirmDialog` (`frontend/src/components/ConfirmDialog.jsx`): accessible modal (`role="alertdialog"`, Escape/backdrop handling, danger/primary action styling) invoked via `useConfirm()` Promise API.
- Move provider sync controls out of the permanent top banner into a slide-over `SyncDrawer` triggered from the header (`Sync` button with subtle status dot / spinning indicator).
- Move `UploadForm` into a contextual `ImportDrawer` modal that adapts cleanly to `mode="exercise"` (Garmin workout picker + manual FIT/GPX/CSV workout upload) vs `mode="lifestyle"` (multi-provider CareLink/Dexcom/Tandem 24h CSV upload).
- Move inline Share Link management cards out of `WalkAnalysisView` and `DailyAggregateView` headers into a compact reusable `SharePopover` component (`Share` button → copy link, view active links, revoke).

### Rationale
- Reclaims ~180–240px of vertical above-the-fold space on desktop and mobile so charts and activity lists appear immediately.
- Eliminates thread-blocking browser popups that break modern UX polish and screen-reader ergonomics.

---

## 4. Clinical & Scientific Literature Gate (Constitution Principle VII)

This feature is strictly a **frontend UI/UX architecture and design-system modernization**. It introduces **zero new physiological, glycemic, or pharmacokinetic formulas** and makes **zero changes** to backend analytics models (`backend/analytics/models/*`), thresholds (`4.0–8.0 mmol/L`, `<= 3.9 mmol/L`, `>= 12.9 mmol/L`), unit conversions (`1 mmol/L = 18.0182 mg/dL`), `%HRR` Karvonen zone math, or clinical guidance rules established in features `001`–`005`. All clinical citations and non-diagnostic disclaimers rendered in the UI remain verbatim and clearly visible in both Light and Dark themes.
