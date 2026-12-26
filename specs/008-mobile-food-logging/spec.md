# Feature Specification: Mobile Food Logging, Prior Food Recall & Hybrid Lookup

**Feature Branch**: `008-mobile-food-logging`  
**Created**: 2026-12-21  
**Status**: Approved  

## Summary

Signed-in Walkies users need a fast, thumb-friendly mobile view to record food and exercise fueling on the go (time, description, amount/unit, optional carbs/macros, meal context, and location), automatically recall prior foods and locations for one-tap re-logging, look up foods via a hybrid personal-first + Open Food Facts + built-in catalog search, and see logged food markers aligned alongside their 24-hour CGM trace in Lifestyle mode.

## User Stories

### US1 — Fast Mobile Food Entry with Time, Amount & Location (P1)
- Signed-in users can open a mobile-optimized **Food Log** view via a thumb-friendly mobile bottom navigation bar (`Exercise` | `Lifestyle` | `Log Food` on viewports `<= 768px`), as well as from desktop navigation (`Lifestyle → Food Log` and quick-log header button).
- Users can record:
  - **Description** (required, e.g., `"Porridge with berries"`, `"Banana"`, `"SIS Energy Gel"`)
  - **Amount & Unit** (e.g., `1 serving`, `250 g`, `1 bar`, `2 pieces`) with quick portion multipliers (`0.5×`, `1×`, `1.5×`, `2×`)
  - **Time** (defaults to current time, with `-15m`, `-30m`, `Now` quick chips and full date/time picker)
  - **Meal Context** (`Meal`, `Snack`, `Pre-Exercise`, `During Exercise`, `Post-Exercise`, `Hypo Treatment`)
  - **Location** (optional free-text place label, recalled recent location chips, and one-tap **Use GPS** capturing lat/lon + reverse-geocoded place name via OpenStreetMap Nominatim with graceful offline fallback)
  - **Optional Carbs (g), Protein (g), Fat (g), Calories (kcal), and Notes** (expandable macros/notes drawer to keep mobile forms clean)
- Users can browse entries by date, edit any entry, delete any entry, or tap **Log Again** to immediately re-record an entry at the current time.

### US2 — Prior Food Recall & Hybrid Nutrition Lookup (P1)
- Typing in the search/lookup bar immediately returns matching **Prior Foods** (user's own history ranked by usage count and recency, pre-filling last amount, unit, carbs, macros, and meal context) above **Built-in Everyday & Exercise Fueling Staples** and live **Open Food Facts** search results (free, no API key, graceful offline fallback).
- Frequently logged personal foods appear as one-tap **Quick Re-log** chips when the search bar is empty.
- Recently used locations appear as one-tap **Recent Location** chips.

### US3 — Lifestyle 24-Hour CGM Timeline Integration (P2)
- Logged food entries for a given `local_date` are returned alongside `GET /api/daily/{date}/analysis` (and redacted of GPS coordinates in public share views).
- `DailyAggregateView` displays subtle food markers on the 24-hour CGM & step timeline chart (with description, amount, carbs, and meal context in tooltips) and a compact **Logged Food & Fueling** list below the chart without modifying pump-recorded bolus/carb calculations or `ANALYTICS_VERSION`.

### US4 — Strict Tenant Isolation & Data Privacy (P1)
- All food entries, prior-food recall queries, and recent locations are strictly scoped to the authenticated user's `user_sub`.
- Deleting a user account (`DELETE /api/user/account`) permanently deletes all `food_entries` for that `user_sub`.
- External lookup calls (Open Food Facts & Nominatim) use short timeouts, polite headers, never send PII, and are fully mocked in unit tests.
