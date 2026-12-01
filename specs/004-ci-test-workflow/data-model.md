# Phase 1 Data Model: Automated CI Test, Lint, and Build Verification Workflow

**Feature**: `004-ci-test-workflow`  
**Date**: 2026-11-28  
**Status**: Completed

---

## 1. Entities & Configuration Schemas

This feature introduces CI/CD workflow definitions, linter configuration, and pre-commit hook specifications rather than runtime application database tables. No changes to `analytics.sqlite3` / PostgreSQL schemas are required.

### Entity 1: Verification Run (`.github/workflows/ci.yml`)

Represents a single automated execution of the repository quality pipeline.

| Field | Type / Value | Constraints & Validation Rules |
|-------|--------------|-------------------------------|
| `name` | String (`"CI"`) | Human-readable workflow display name |
| `triggers` | `pull_request (main)`, `push (main)`, `workflow_dispatch` | Must cover PRs to `main`, pushes to `main`, and manual runs (`FR-001`–`FR-004`) |
| `permissions` | `{ contents: read }` | Strictly read-only least-privilege (`FR-008`) |
| `concurrency.group` | `ci-${{ github.workflow }}-${{ github.event.pull_request.number \|\| github.ref }}` | Scopes cancellation per PR or per branch ref |
| `concurrency.cancel-in-progress` | `${{ github.ref != 'refs/heads/main' }}` | Cancels superseded PR runs; never cancels `main` (`FR-009`) |

**Lifecycle States**: `queued` → `in_progress` → (`success` | `failure` | `cancelled` | `timed_out`)

---

### Entity 2: Verification Stage (Parallel CI Jobs)

Each verification run executes three independent parallel jobs (`FR-005`, `FR-006`, `FR-012`):

| Job ID | Display Name (Status Check) | Timeout | Dependencies Installed | Primary Verification Command |
|--------|-----------------------------|---------|------------------------|------------------------------|
| `backend-tests` | `Backend Tests` | 15 min | `uv sync --frozen` (Python 3.12, cached via `backend/uv.lock`) | `uv run pytest -v` (with `WALKIES_DEV_BYPASS_AUTH=1`) |
| `frontend-build` | `Frontend Build` | 15 min | `npm ci` (Node 20, cached via `frontend/package-lock.json`) | `npm run build` |
| `lint` | `Code Lint` | 15 min | `uv sync --frozen --group dev` + `npm ci` (both cached) | `uv run --group dev ruff check .` & `npm run lint` |

**Validation Rules**:
- No `needs:` dependencies between the three jobs so all stages complete independently (`FR-006`).
- Zero `secrets.*` references anywhere in `.github/workflows/ci.yml` (`FR-007`, `SC-004`).
- No `paths:` filters that could leave required status checks pending on docs-only or single-side PRs.

---

### Entity 3: Parked Deployment Artifact (`.github/workflows/deploy.yml.disabled`)

Represents the preserved but disabled production deployment workflow (`FR-013`).

| Attribute | Value / Constraint |
|-----------|--------------------|
| Active workflow file (`.github/workflows/deploy.yml`) | **Must NOT exist** while parked (`SC-006`) |
| Parked file (`.github/workflows/deploy.yml.disabled`) | **Must exist**, preserving GCP Cloud Run + Firebase Hosting deployment steps verbatim with a header comment explaining re-enablement |

**State Transition**:
- `active` (`.github/workflows/deploy.yml`) → `parked` (`.github/workflows/deploy.yml.disabled`, this feature) → `active` (future explicit PR once feature complete).

---

### Entity 4: Shared Lint Configuration & Pre-Commit Hooks

Ensures identical lint rules execute locally on staged commits and remotely in CI (`FR-014`, `FR-015`).

| Component | File Path | Scope | Auto-Fix Behavior |
|-----------|-----------|-------|-------------------|
| Backend Linter Config | `backend/pyproject.toml` (`[tool.ruff]`) | `backend/**/*.py` | CI: check-only (`ruff check .`); Pre-commit: auto-fix (`ruff check --fix`) |
| Frontend Linter Config | `frontend/eslint.config.js` | `frontend/src/**/*.{js,jsx}` | CI: check-only (`npm run lint`); Pre-commit: auto-fix (`npm run lint:fix`) |
| Pre-Commit Manifest | `.pre-commit-config.yaml` | Staged files matching backend Python, frontend JS/JSX, and workflow YAML | Auto-fixes fixable violations on commit; halts commit with diagnostics on unfixable violations |
