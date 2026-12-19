# Frontend UI State Model & Theme Token Map

**Feature Branch**: `006-dual-mode-ui-redesign`  
**Date**: 2026-12-06

> No backend database tables, SQL migrations, or REST response schemas are modified in this feature. This document defines the canonical frontend UI state entities, `localStorage` keys, and Light/Dark CSS custom-property token contract.

## 1. Frontend State Entities

### `AppMode` & Navigation State
| Field | Type | Persistence | Default | Notes |
|---|---|---|---|---|
| `appMode` | `'exercise' \| 'lifestyle'` | `localStorage['walkies.appMode']` | `'exercise'` | Controlled by top-level Mode Switcher pill; mirrored to `document.documentElement.dataset.mode` |
| `exerciseTab` | `'activities' \| 'routes'` | React state | `'activities'` | Sub-nav inside Exercise Mode |
| `lifestyleTab` | `'daily' \| 'trends'` | React state | `'daily'` | Sub-nav inside Lifestyle Mode (maps to `DailyAggregateView` `viewMode`: `'daily' \| 'range'`) |
| `selectedWalkId` | `string \| null` | React state | `null` | Active activity detail inside Exercise Mode |
| `returnToMode` | `'lifestyle' \| null` | React state | `null` | Set when jumping from Lifestyle Daily view → `Inspect Activity` so back breadcrumb restores Lifestyle |
| `activeDrawer` | `null \| 'sync' \| 'import-exercise' \| 'import-lifestyle' \| 'settings'` | React state | `null` | Ensures only one drawer/overlay is open at a time |

### `ThemePreference` (`ThemeContext`)
| Field | Type | Persistence | Default | Notes |
|---|---|---|---|---|
| `theme` | `'light' \| 'dark'` | `localStorage['walkies.theme']` | OS `prefers-color-scheme: dark` match | Mirrored to `document.documentElement.dataset.theme` before first paint (via inline init script in `index.html` to prevent light-flash in dark mode) |
| `toggleTheme` | `() => void` | — | — | Flips `'light' <-> 'dark'` and writes `localStorage` |

### `ToastMessage` (`ToastContext`)
```js
{
  id: string,           // unique monotonic or crypto id
  type: 'success' | 'error' | 'info' | 'warning',
  title: string,
  description?: string,
  durationMs?: number,  // default 4200 (6500 for errors)
}
```

### `ConfirmDialogState` (`ConfirmContext`)
```js
{
  title: string,
  description: string,
  confirmLabel?: string, // default 'Confirm'
  cancelLabel?: string,  // default 'Cancel'
  tone?: 'danger' | 'primary',
}
```
Exposed as `const confirmed = await confirm({ title, description, confirmLabel, tone })` returning `Promise<boolean>`.

---

## 2. Semantic CSS Custom Property Token Map (`frontend/src/index.css`)

### Surface, Border & Text Tokens
| Token | Light (`[data-theme="light"]`) | Dark (`[data-theme="dark"]`) | Usage |
|---|---|---|---|
| `--bg` | `#f6f8fa` | `#0b0f17` | Page canvas background |
| `--surface` | `#ffffff` | `#121826` | Primary cards, header, drawers, modals |
| `--surface-elevated` | `#ffffff` | `#182032` | Popovers, tooltips, dropdowns |
| `--surface-tint` | `#f1f5f9` | `#1a2234` | Subtle inner panels, KPI tiles, table headers |
| `--surface-hover` | `#e9eff6` | `#222c42` | Hover state on interactive rows/pills |
| `--border` | `#e2e8f0` | `#243047` | Default hairline borders |
| `--border-strong` | `#cbd5e1` | `#33415c` | Focused inputs, segmented controls |
| `--text` | `#0f172a` | `#f1f5f9` | Primary headings & values |
| `--text-secondary` | `#334155` | `#cbd5e1` | Body copy & form labels |
| `--text-muted` | `#64748b` | `#94a3b8` | Captions, metadata, timestamps |

### Mode Accent Tokens (`[data-mode="exercise"]` vs `[data-mode="lifestyle"]`)
| Token | Exercise Light / Dark | Lifestyle Light / Dark | Usage |
|---|---|---|---|
| `--mode-accent` | `#059669` / `#10b981` | `#4f46e5` / `#818cf8` | Active switcher pill, primary CTA, active sub-tab indicator |
| `--mode-accent-hover` | `#047857` / `#34d399` | `#4338ca` / `#a5b4fc` | Primary CTA hover |
| `--mode-accent-soft` | `rgba(5,150,105,0.10)` / `rgba(16,185,129,0.16)` | `rgba(79,70,229,0.10)` / `rgba(129,140,248,0.16)` | Tinted mode badges, active pill fill |
| `--mode-accent-border` | `rgba(5,150,105,0.28)` / `rgba(16,185,129,0.35)` | `rgba(79,70,229,0.28)` / `rgba(129,140,248,0.35)` | Active callout/pill border |

### Clinical Status & Chart Tokens
| Token | Light | Dark | Usage |
|---|---|---|---|
| `--status-ok` / `--status-ok-bg` | `#059669` / `#ecfdf5` | `#34d399` / `rgba(16,185,129,0.14)` | In-range TIR, healthy status |
| `--status-warn` / `--status-warn-bg` | `#d97706` / `#fffbeb` | `#fbbf24` / `rgba(245,158,11,0.14)` | Hyperglycemia, caution alerts |
| `--status-danger` / `--status-danger-bg` | `#dc2626` / `#fef2f2` | `#f87171` / `rgba(239,68,68,0.15)` | Hypoglycemia, destructive actions |
| `--status-info` / `--status-info-bg` | `#2563eb` / `#eff6ff` | `#60a5fa` / `rgba(59,130,246,0.15)` | Informational / paired sessions |
| `--chart-grid` | `#e2e8f0` | `#243047` | Recharts `<CartesianGrid>` stroke |
| `--chart-axis` | `#64748b` | `#94a3b8` | Recharts axis tick labels |
| `--chart-tooltip-bg` | `#ffffff` | `#182032` | Recharts `<Tooltip>` surface |
| `--chart-tooltip-border` | `#e2e8f0` | `#33415c` | Recharts `<Tooltip>` border |
| `--chart-tir-fill` | `rgba(16,185,129,0.10)` | `rgba(52,211,153,0.12)` | Target glucose band `<ReferenceArea>` |
| `--font-sans` | `'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif` | same | UI text |
| `--font-mono` | `'JetBrains Mono', ui-monospace, 'SFMono-Regular', Consolas, monospace` | same | Tabular numeric KPIs & clinical readings |
