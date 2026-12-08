# Quickstart & Verification Scenarios: Dual-Mode Exercise & Lifestyle UI Redesign

**Feature Branch**: `006-dual-mode-ui-redesign`  
**Date**: 2026-12-06

## 1. Local Development Startup

```bash
# 1. Install frontend dependencies (including lucide-react)
npm --prefix frontend install

# 2. Run backend in dev bypass mode (terminal 1)
WALKIES_DEV_BYPASS_AUTH=1 uv run --directory backend uvicorn main:app --host 0.0.0.0 --port 8000 --reload

# 3. Run frontend Vite dev server (terminal 2)
npm --prefix frontend run dev
```
Open `http://localhost:5173`.

---

## 2. Manual Visual & Functional Verification Matrix

| # | Scenario | Expected Result |
|---|---|---|
| 1 | **Mode Switcher Separation** | Click `Exercise` → sub-nav shows `Activities` \| `Routes` + `+ Add Activity` (emerald accent). Click `Lifestyle` → sub-nav shows `Daily Timeline` \| `Multi-Day Trends` + `+ Import CGM CSV` (indigo accent). Reload page → last mode persists. |
| 2 | **Light / Dark Theme Toggle** | Click Sun/Moon toggle in header across Exercise Library, Activity Analysis, Routes, Lifestyle Daily, Lifestyle Trends, Sync Drawer, Import Drawer, Settings, and System Logs. Zero white-on-white or dark-on-dark panels; all Recharts grids, ticks, and tooltips remain crisp and legible. Reload → theme persists without flash. |
| 3 | **Sync & Import Drawers** | Click header `Sync` → slide-over drawer displays lookback selector and provider sync buttons (or quick links to Settings if disconnected). Trigger sync → toast notification appears (no `window.alert`). Click `+ Add Activity` in Exercise → FIT/Garmin workout drawer. Click `+ Import CGM CSV` in Lifestyle → CareLink/Dexcom/Tandem CSV drawer. |
| 4 | **Exercise Library & Detail** | Search by activity name, filter by Sport & Modality, open an outdoor GPS workout and an indoor non-GPS workout. Verify hero KPIs use tabular monospace digits, 2-click modality override works with toast confirmation, `%HRR` badge renders, and `Share` popover creates/copies/revokes links without cluttering the header. |
| 5 | **Cross-Mode Lifestyle → Exercise Jump** | In Lifestyle → `Daily Timeline`, click `Inspect Activity` on a recorded workout → switches to Exercise Mode analysis with `← Back to Lifestyle Daily` breadcrumb. |
| 6 | **Public Share View (`?share=<token>`)** | Open a generated share link in an incognito window → renders read-only activity/daily/trends view with `Walkies` header and working Light/Dark toggle; hides Mode Switcher, Sync, Import, Settings, Delete, and Modality override. |
| 7 | **Zero Native Alerts/Confirms** | Delete an activity, revoke a share link, clear system logs, disconnect a provider → all use in-app `ConfirmDialog` + `Toast` notifications. |
| 8 | **Mobile Responsive (`<= 640px`)** | Resize viewport to `390x844` → Mode Switcher, sub-nav, KPI strips, and drawers stack/scroll cleanly with zero horizontal page overflow. |

---

## 3. Automated Verification Gates

```bash
# 1. Confirm zero window.alert / window.confirm calls remain in frontend/src
# PowerShell:
Select-String -Path "frontend\src\**\*.js*" -Pattern "\b(alert|confirm)\("

# 2. Frontend ESLint (must exit 0 with zero errors)
npm --prefix frontend run lint

# 3. Frontend Vite production build (must exit 0)
npm --prefix frontend run build

# 4. Backend regression test suite (all 105+ tests passing)
uv run --directory backend pytest -v
```
