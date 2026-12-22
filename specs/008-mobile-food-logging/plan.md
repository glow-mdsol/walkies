# Implementation Plan: Mobile Food Logging (`008-mobile-food-logging`)

## Architecture & Module Layout

### Backend
1. **`backend/analytics/db.py`** (+ exports in `backend/analytics/__init__.py`):
   - Table `food_entries` (`id TEXT PRIMARY KEY`, `user_sub TEXT NOT NULL`, `logged_at_utc TEXT NOT NULL`, `local_date TEXT NOT NULL`, `tz_offset_mins INTEGER DEFAULT 0`, `description TEXT NOT NULL`, `amount REAL`, `unit TEXT`, `carbs_g REAL`, `protein_g REAL`, `fat_g REAL`, `calories_kcal REAL`, `meal_context TEXT DEFAULT 'meal'`, `location_label TEXT`, `latitude REAL`, `longitude REAL`, `source TEXT DEFAULT 'manual'`, `external_food_id TEXT`, `notes TEXT`, `created_at TEXT NOT NULL`, `updated_at TEXT NOT NULL`).
   - Indexes: `(user_sub, local_date, logged_at_utc DESC)` and `(user_sub, lower(description))`.
   - CRUD & recall helpers: `create_food_entry`, `get_food_entry`, `list_food_entries`, `update_food_entry`, `delete_food_entry`, `search_prior_foods`, `list_recent_food_locations`, plus `DELETE FROM food_entries WHERE user_sub = ?` in `delete_user_data()`.
2. **`backend/telemetry/food_lookup.py`**:
   - Built-in everyday + endurance/diabetes fueling catalog (~45 staples with realistic serving size, unit, carbs, protein, fat, kcal, default meal context).
   - `search_open_food_facts(query, limit)` using `httpx.Client(timeout=4.0)` against `https://world.openfoodfacts.org/cgi/search.pl` with small in-memory TTL cache and graceful fallback on network/timeout errors.
   - `hybrid_food_lookup(user_sub, query, include_remote=True, limit=15)` combining personal prior recall → built-in catalog → Open Food Facts with deduplication.
   - `reverse_geocode_location(lat, lon)` using Nominatim (`timeout=3.0`) with graceful coordinate-string fallback.
3. **`backend/telemetry/food_router.py`**:
   - `build_food_router(require_user)` mounted in `backend/main.py`:
     - `GET /api/food/entries`
     - `POST /api/food/entries`
     - `PUT /api/food/entries/{entry_id}`
     - `DELETE /api/food/entries/{entry_id}`
     - `GET /api/food/recent`
     - `GET /api/food/lookup`
     - `GET /api/food/reverse-geocode`
4. **`backend/main.py`**:
   - Mount `build_food_router(_require_user)`.
   - Attach `food_entries` onto `GET /api/daily/{date}/analysis` (and sanitized `food_entries` without GPS lat/lon onto shared daily views) without altering cached clinical metrics or `ANALYTICS_VERSION`.

### Frontend
1. **`frontend/public/manifest.json` & `frontend/index.html`**:
   - Mobile PWA web manifest + viewport-fit / theme-color / apple-mobile-web-app meta tags.
2. **`frontend/src/components/MobileBottomNav.jsx`**:
   - Fixed mobile-only (`<= 768px`) bottom navigation bar with safe-area padding (`Exercise`, `Lifestyle`, and prominent `Log Food` button).
3. **`frontend/src/components/FoodLogView.jsx`**:
   - Mobile-first food logger: hybrid search dropdown (Prior Foods → Built-in → Open Food Facts), one-tap Quick Re-log chips, portion multiplier scaling (`0.5×`/`1×`/`1.5×`/`2×`), time quick chips (`Now`, `-15m`, `-30m`), meal context pills, one-tap GPS + recent location chips, expandable macros/notes, and date-browsable daily food diary with edit/delete/re-log.
4. **`frontend/src/App.jsx` & `frontend/src/components/DailyAggregateView.jsx` & CSS**:
   - Wire `food` tab inside Lifestyle mode (`Daily Timeline` | `Multi-Day Trends` | `Food Log`), quick `+ Log Food` mobile bottom nav & desktop access, and food markers + compact logged-food summary inside `DailyAggregateView`.

### Verification
- `backend/tests/test_food_logging.py` covering CRUD, strict tenant isolation, prior-food recall ranking, recent locations, hybrid lookup (mocked Open Food Facts + offline fallback), mocked reverse geocode, daily timeline attachment, and account deletion cleanup.
- `uv run --directory backend pytest -v`, `uv run --project backend --group dev ruff check backend/`, `npm --prefix frontend run lint`, `npm --prefix frontend run build`.
