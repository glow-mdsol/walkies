# Feature Specification: Dual-Mode Exercise & Lifestyle UI Redesign

**Feature Branch**: `006-dual-mode-ui-redesign`  
**Created**: 2026-12-06  
**Status**: Draft  
**Input**: User description: "Lets take a look at the UI; there are two modes in the app (exercise based and lifestyle based); these should be separate. The current UI is functional but seems dated"

## Clarifications

### Session 2026-12-06

- Q: How should Exercise Mode and Lifestyle Mode be separated in navigation? → A: A **top-level Mode Switcher pill** (`Exercise` | `Lifestyle`) in a sleek sticky app shell, where each mode exposes its own focused sub-navigation and contextual actions.
- Q: Which visual aesthetic fits best for the redesign? → A: **Modern Clinical-Athletic Light + Dark toggle** — crisp neutral surfaces, emerald/teal (Exercise) + indigo/sky (Lifestyle) accents, loaded `Inter` + `JetBrains Mono` tabular KPIs, and crisp vector icons (`lucide-react`), evoking an Oura / Linear / Apple Health polish.
- Q: How should this redesign be scoped? → A: Full Spec Kit feature on branch `006-dual-mode-ui-redesign` off `main`, redesigning the app shell, Exercise Mode, Lifestyle Mode, Sync/Import drawers, Settings, public share views, and non-blocking toast/confirmation UX.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Separated Exercise Mode & Lifestyle Mode App Shell (Priority: P1)

As a user who both reviews discrete workouts and tracks 24-hour continuous daily glycemic living, I want **Exercise Mode** and **Lifestyle Mode** to be clearly separated via a top-level mode switcher in a modern app shell, so that each workflow has focused navigation, distinct visual context, and zero clutter from unrelated controls.

**Why this priority**: Separating the two core mental models of the application is the foundational structural goal requested by the user.

**Independent Test**: Sign in and switch between `Exercise` and `Lifestyle` in the top-level Mode Switcher pill; verify Exercise Mode displays only Exercise-scoped navigation (`Activities`, `Routes`, and `+ Add Activity`), Lifestyle Mode displays only Lifestyle-scoped navigation (`Daily Timeline`, `Multi-Day Trends`, and `+ Import CGM CSV`), the chosen mode persists across page reloads, and clicking an activity inside Lifestyle Mode transitions seamlessly into that activity's Exercise analysis view.

**Acceptance Scenarios**:

1. **Given** an authenticated user is on the dashboard, **When** they select **Exercise** in the top-level Mode Switcher pill, **Then** the interface displays Exercise Mode sub-navigation (`Activities` | `Routes`), a contextual `+ Add Activity` action, and an emerald/teal mode accent, with no daily-epoch clutter.
2. **Given** an authenticated user selects **Lifestyle** in the top-level Mode Switcher pill, **When** the mode switches, **Then** the interface displays Lifestyle Mode sub-navigation (`Daily Timeline` | `Multi-Day Trends`), a contextual `+ Import CGM CSV` action, and an indigo/sky mode accent.
3. **Given** a user is inspecting a daily summary in Lifestyle Mode containing a linked recorded workout, **When** they click `Inspect Activity`, **Then** the app transitions smoothly into Exercise Mode displaying that activity's full analysis, with a clear back breadcrumb.
4. **Given** a user switches modes and reloads the browser, **When** the app loads, **Then** their last active mode (`Exercise` or `Lifestyle`) is restored automatically.

---

### User Story 2 - Modern Clinical-Athletic Design System & Light/Dark Theme Toggle (Priority: P1)

As a user spending time reviewing dense biometric and glycemic charts, I want a refined, modern visual design with loaded typography (`Inter` + `JetBrains Mono` tabular numbers), crisp vector icons instead of raw emojis, unified `Walkies` branding, and a Light/Dark theme toggle, so that the dashboard feels contemporary, scannable, and comfortable in any lighting condition.

**Why this priority**: Replacing the dated green-gradient header, unloaded fonts, emoji chrome, and inconsistent inline hex colors transforms the entire product's usability and visual credibility.

**Independent Test**: Toggle between Light and Dark themes in the app header; verify all surfaces, borders, text, badges, Recharts axes/grids/tooltips, forms, modals, and settings update cleanly with accessible contrast, the preference persists across reloads, and zero browser `window.alert()` / `window.confirm()` dialogs appear during sync, delete, or override actions.

**Acceptance Scenarios**:

1. **Given** any authenticated or public shared view, **When** the user clicks the Light/Dark theme toggle in the header, **Then** the entire application (shell, cards, tables, modals, and Recharts charts) switches immediately between Light and Dark palettes and persists the preference across reloads.
2. **Given** a user views KPI metrics, glucose deltas, `%HRR` zones, or tables, **When** rendered, **Then** numeric figures use tabular-aligned typography, crisp vector icons replace legacy emoji chrome, and the brand header consistently displays `Walkies`.
3. **Given** a user triggers a provider sync, deletes an activity, revokes a share link, or updates settings, **When** feedback or confirmation is required, **Then** non-blocking toast notifications and accessible in-app confirmation modals are used instead of native `window.alert()` or `window.confirm()`.

---

### User Story 3 - Contextual Sync & Import Drawers (Priority: P2)

As a user who syncs Garmin, CareLink, and Dexcom or uploads FIT/CSV files periodically, I want Sync controls and Upload/Import flows to live inside clean contextual drawers/modals rather than permanently occupying above-the-fold page space, so that my charts and activity lists remain front-and-center.

**Why this priority**: Removing the persistent Sync Window bar and the bulky `"Signed in as..."` card frees significant vertical space on both desktop and mobile while cleanly splitting workout imports (Exercise) from 24h CGM/pump CSV imports (Lifestyle).

**Independent Test**: Open the header **Sync** drawer, trigger a provider sync (or adjust date window), and confirm toast feedback displays without blocking alerts; open `+ Add Activity` in Exercise Mode (showing Garmin workout picker + FIT upload) and `+ Import CGM CSV` in Lifestyle Mode (showing multi-provider CareLink/Dexcom/Tandem CSV import).

**Acceptance Scenarios**:

1. **Given** a user has one or more providers connected (Garmin, CareLink, Dexcom), **When** they open the compact **Sync** button in the header, **Then** a clean drawer/popover exposes the sync date window and per-provider sync actions with loading states and toast status summaries.
2. **Given** a user clicks `+ Add Activity` in Exercise Mode, **When** the drawer/modal opens, **Then** it presents Exercise-focused import tabs (`Select from Garmin` and `Upload FIT Activity`) with sport/modality detection preview and closes cleanly on success.
3. **Given** a user clicks `+ Import CGM CSV` in Lifestyle Mode, **When** the drawer/modal opens, **Then** it presents the multi-provider telemetry CSV importer (CareLink, Dexcom Clarity, Tandem t:connect) without workout-only FIT fields.

---

### User Story 4 - Refreshed Exercise Mode Views (Library, Analysis & Route Compare) (Priority: P2)

As an active user analyzing diverse workouts (walks, runs, rides, strength, HIIT, indoor sessions), I want a modern Exercise workspace featuring a searchable/filterable activity library with summary KPIs, a clean activity detail view with hero KPI strip and share-link popover, and seamless Route Compare access inside Exercise Mode.

**Why this priority**: Exercise Mode is the richest analytical view in Walkies; organizing its header, KPIs, filter bar, share controls, and charts into a cohesive visual hierarchy makes complex data immediately digestible.

**Independent Test**: Browse Exercise Mode (`Activities` and `Routes`), search by activity name and filter by sport/modality, open both an outdoor GPS workout and an indoor non-GPS workout, verify the KPI hero strip, 2-click modality selector, `%HRR` provenance badge, share-link popover, and dark-mode-styled charts all render cleanly.

**Acceptance Scenarios**:

1. **Given** a user opens Exercise Mode → `Activities`, **When** the library renders, **Then** a concise KPI summary strip, text search + Sport/Modality filter pills, and modern activity cards display with tabular metrics and clean sport/modality icons.
2. **Given** a user opens an activity analysis, **When** rendered, **Then** a clean breadcrumb header houses inline rename, rating, 2-click modality override, `%HRR` basis pill, and a compact `Share` popover (keeping share-link management out of the primary header flow), followed by a KPI hero strip and cohesive charts.
3. **Given** a user clicks `Routes` in Exercise Mode sub-navigation, **When** rendered, **Then** Route Comparison loads inside the Exercise workspace with matching theme tokens and direct jump into any compared activity.

---

### User Story 5 - Refreshed Lifestyle Mode Views, Settings & Landing Experience (Priority: P3)

As a user monitoring 24-hour daily living trends or arriving at the app for the first time, I want Lifestyle Mode (`Daily Timeline` and `Multi-Day Trends`), `User Settings`, and the unauthenticated landing page to share the same modern Clinical-Athletic design language, clearly communicating the two modes and preserving 100% of public share-link and RBAC functionality.

**Why this priority**: Visual consistency across Lifestyle Mode, Settings, public share links, and onboarding ensures the entire app feels like one polished product.

**Independent Test**: Inspect Lifestyle Mode (`Daily Timeline` and `Multi-Day Trends`), open `Settings` across all tabs (Clinical + Physiological Profile, Garmin, CareLink, Dexcom, System Logs), view the unauthenticated landing screen, and open a public `?share=<token>` link for both an activity and a daily summary; confirm zero broken layouts in Light and Dark themes.

**Acceptance Scenarios**:

1. **Given** a user is in Lifestyle Mode, **When** switching between `Daily Timeline` and `Multi-Day Trends` in the mode sub-navigation, **Then** the view updates immediately with a unified KPI hero strip, compact date/range controls, dark-mode-ready charts, paired-session callouts, and a clean `Share` popover.
2. **Given** an unauthenticated visitor lands on the app, **When** the landing screen renders, **Then** it showcases `Walkies` with side-by-side **Exercise Mode** and **Lifestyle Mode** highlights, Google Sign-In, public share code entry, and refreshed audience cards.
3. **Given** an unauthenticated visitor opens a public share URL (`?share=<token>`), **When** the page loads, **Then** the read-only activity, daily, or range analysis renders cleanly in the redesigned shell with working Light/Dark toggle and zero login prompts or tenant leakage.

---

### Edge Cases

- **Mobile / Narrow Viewports (`<= 640px`)**: Top-level Mode Switcher pill, mode sub-navigation, KPI strips, and drawers MUST stack or scroll cleanly without horizontal overflow or overlapping controls.
- **No Connected Providers**: When a user has neither Garmin, CareLink, nor Dexcom configured, the header `Sync` drawer MUST clearly show quick links to connect providers in Settings rather than appearing broken or empty.
- **System Theme Preference (`prefers-color-scheme: dark`)**: First-time visitors without a saved `walkies.theme` key default cleanly to their OS color scheme and can override it at any time.
- **Public Share Links & Read-Only Mode**: Public `?share=` sessions MUST hide authenticated-only controls (Mode Switcher, Sync drawer, Add/Import actions, Settings, Delete, Modality override) while still supporting the Light/Dark theme toggle.
- **Zero Backend Regressions**: All existing `/api/activities/*`, `/api/walks/*`, `/api/daily/*`, `/api/user/settings`, `/api/garmin/*`, `/api/carelink/*`, `/api/dexcom/*`, `/api/share/*`, and `/api/system/logs*` contracts MUST remain 100% intact.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The application shell MUST feature a top-level **Mode Switcher** (`Exercise` | `Lifestyle`) persisted across reloads (`localStorage`), with distinct accent styling and mode-scoped sub-navigation (`Exercise`: `Activities`, `Routes`; `Lifestyle`: `Daily Timeline`, `Multi-Day Trends`).
- **FR-002**: The application MUST replace the legacy gradient header, `"Signed in as..."` banner card, and persistent inline Sync bar with a sleek sticky header containing unified `Walkies` branding, the Mode Switcher, a compact `Sync` drawer trigger, a Light/Dark theme toggle, and an account/settings menu.
- **FR-003**: The application MUST split data ingestion into mode-appropriate drawers/modals: `+ Add Activity` in Exercise Mode (Garmin workout picker + manual FIT/GPX/CSV upload) and `+ Import CGM CSV` in Lifestyle Mode (multi-provider CareLink/Dexcom/Tandem CSV import).
- **FR-004**: The application MUST support a full **Light + Dark** Clinical-Athletic theme (`data-theme="light" | "dark"`), respecting OS `prefers-color-scheme` by default, persisting user choice, and styling all surfaces, borders, badges, modals, tables, and Recharts charts cleanly in both modes.
- **FR-005**: The application MUST load `Inter` (UI text) and `JetBrains Mono` (tabular numeric KPIs, glucose readings, timestamps, `%HRR` percentages) with `font-variant-numeric: tabular-nums` and replace legacy emoji UI chrome with crisp vector icons (`lucide-react`).
- **FR-006**: The application MUST replace all `window.alert()` and `window.confirm()` calls across frontend components with non-blocking toast notifications and accessible in-app confirmation modals.
- **FR-007**: Exercise Mode (`WalkList`, `WalkAnalysisView`, `RouteCompare`) MUST provide activity search + Sport/Modality filtering, a library KPI summary strip, an activity analysis KPI hero strip, a compact `Share` popover, and preserved 2-click modality override, `%HRR` zones, indoor time-axis support, and paired-session banners.
- **FR-008**: Lifestyle Mode (`DailyAggregateView`) MUST elevate `Daily Timeline` and `Multi-Day Trends` into Lifestyle sub-navigation, provide a cohesive KPI hero strip and `Share` popover, and smoothly transition into Exercise Mode when inspecting a linked activity.
- **FR-009**: The unauthenticated landing page, `PersonasSection`, `UserSettings`, `SystemLogsSection`, and public `?share=` views MUST adopt the unified design system and Light/Dark theme while preserving all existing RBAC (`is_admin` log console), `mmol/L` vs `mg/dL` switching, and read-only share security guarantees.
- **FR-010**: All frontend changes MUST pass ESLint (`npm --prefix frontend run lint`) with zero errors and Vite production compilation (`npm --prefix frontend run build`) cleanly, with zero backend test regressions (`uv run pytest -v`).

### Key Entities *(frontend UI state)*

- **AppMode**: `"exercise" | "lifestyle"` persisted in `localStorage` (`walkies.appMode`); determines active sub-navigation (`exerciseTab: "activities" | "routes"`, `lifestyleTab: "daily" | "trends"`), accent token, and contextual primary CTA.
- **ThemePreference**: `"light" | "dark"` persisted in `localStorage` (`walkies.theme`, defaulting to `prefers-color-scheme`) and mirrored to `document.documentElement.dataset.theme`.
- **ToastMessage**: Ephemeral notification `{ id, type: "success" | "error" | "info", title, description?, durationMs? }` rendered in a non-blocking ARIA live region.
- **ConfirmDialogState**: Accessible confirmation modal payload `{ title, description, confirmLabel, tone: "danger" | "primary", onConfirm }`.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: Users can switch between Exercise Mode and Lifestyle Mode in 1 click from any authenticated view, with 100% separation between Exercise navigation (`Activities`, `Routes`, `+ Add Activity`) and Lifestyle navigation (`Daily Timeline`, `Multi-Day Trends`, `+ Import CGM CSV`).
- **SC-002**: 100% of views (Landing, Exercise Library/Analysis/Routes, Lifestyle Daily/Trends, Sync/Import drawers, Settings, System Logs, Public Share views) render cleanly in both Light and Dark themes with zero unreadable text or unstyled white-on-white/dark-on-dark panels.
- **SC-003**: Zero `window.alert()` or `window.confirm()` calls remain anywhere in `frontend/src/`.
- **SC-004**: `npm --prefix frontend run lint`, `npm --prefix frontend run build`, and `uv run --directory backend pytest -v` all exit `0` with zero errors.
- **SC-005**: 100% of existing capabilities (multi-sport FIT/Garmin import, indoor time-axis charts, `%HRR` zones, 2-click modality override, paired sessions, `mmol/L`/`mg/dL` units, auto-fetch Garmin history, scoped system logs, and public share links) continue working seamlessly.

## Assumptions

- This feature is a frontend UX/architecture and design-system modernization; no backend API or database schema changes are required.
- Adding `lucide-react` as a lightweight, tree-shakeable icon dependency in `frontend/package.json` keeps bundle impact minimal while replacing ad-hoc emojis with consistent vector iconography.
- Google Fonts (`Inter` and `JetBrains Mono`) are loaded with `display=swap` and clean system fallbacks (`-apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif` and `'SFMono-Regular', Consolas, monospace`) so offline/restricted networks still render crisply.
