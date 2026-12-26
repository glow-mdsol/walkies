# Tasks: Mobile Food Logging (`008-mobile-food-logging`)

- [x] T001 Add `food_entries` schema, CRUD helpers, `search_prior_foods`, `list_recent_food_locations`, and `delete_user_data` cleanup in `backend/analytics/db.py` (exported in `backend/analytics/__init__.py`)
- [x] T002 Create `backend/telemetry/food_lookup.py` with built-in fueling/everyday catalog, cached Open Food Facts search with graceful offline fallback, hybrid lookup orchestrator, and Nominatim reverse geocoder
- [x] T003 Create `backend/telemetry/food_router.py` exposing `/api/food/entries`, `/api/food/recent`, `/api/food/lookup`, and `/api/food/reverse-geocode`
- [x] T004 Mount food router in `backend/main.py` and attach `food_entries` to `GET /api/daily/{date}/analysis` and public daily shares (stripping GPS coordinates from public shares)
- [x] T005 Add mobile PWA `frontend/public/manifest.json`, update `frontend/index.html`, and add responsive mobile bottom-nav & food-logger styles in `frontend/src/index.css`
- [x] T006 Create `frontend/src/components/MobileBottomNav.jsx` and `frontend/src/components/FoodLogView.jsx` (hybrid lookup, prior food recall chips, portion scaling, time chips, meal context, GPS + recent location chips, daily diary with edit/delete/re-log)
- [x] T007 Wire `FoodLogView` and `MobileBottomNav` into `frontend/src/App.jsx` and add food markers + logged-food summary card to `frontend/src/components/DailyAggregateView.jsx`
- [x] T008 Add comprehensive tests in `backend/tests/test_food_logging.py` and run all verification gates (`pytest`, `ruff`, `eslint`, `vite build`)
- [x] T009 Update `AGENTS.md`, `CLAUDE.md`, and check off tasks in `specs/008-mobile-food-logging/tasks.md`
