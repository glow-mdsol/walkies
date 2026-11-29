# Phase 1 Interface Contracts: CI Workflow, Linting, Pre-Commit, and Parked Deployment

**Feature**: `004-ci-test-workflow`  
**Date**: 2026-11-28  
**Status**: Completed

---

## 1. GitHub Actions CI Workflow Contract (`.github/workflows/ci.yml`)

### Triggers & Governance
- `pull_request` on `branches: [main]`
- `push` on `branches: [main]`
- `workflow_dispatch` (manual on-demand trigger on any branch)
- `permissions`: `contents: read` (top-level read-only)
- `concurrency`:
  - `group`: `ci-${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}`
  - `cancel-in-progress`: `${{ github.ref != 'refs/heads/main' }}`

### Exposed Required Status Check Names
Branch protection rules on `main` may require the exact job display names:
1. `Backend Tests`
2. `Frontend Build`
3. `Code Lint`

### Execution Environment & Hermetic Guarantees
- `Backend Tests`:
  - Working directory: `backend`
  - Environment: `WALKIES_DEV_BYPASS_AUTH=1`
  - Command: `uv sync --frozen` followed by `uv run pytest -v`
  - Secrets required: **None**
  - Timeout: `15` minutes
- `Frontend Build`:
  - Working directory: `frontend`
  - Command: `npm ci` followed by `npm run build`
  - Secrets required: **None**
  - Timeout: `15` minutes
- `Code Lint`:
  - Backend check (`backend/`): `uv sync --frozen --group dev` followed by `uv run --group dev ruff check .`
  - Frontend check (`frontend/`): `npm ci` followed by `npm run lint`
  - Secrets required: **None**
  - Timeout: `15` minutes

---

## 2. Parked Deployment Contract

- Active path `.github/workflows/deploy.yml` MUST NOT exist while parked.
- Parked path `.github/workflows/deploy.yml.disabled` MUST preserve the full Cloud Run + Firebase Hosting deployment definition with a top comment stating:
  - Deployment is parked until the project is feature complete.
  - To re-enable: `git mv .github/workflows/deploy.yml.disabled .github/workflows/deploy.yml`.

---

## 3. Local CLI & Taskfile Contracts

### Backend (`backend/pyproject.toml`)
- Dependency group `[dependency-groups] dev` provides `ruff` and `pre-commit`.
- Check command (CI & local): `uv run --group dev ruff check .` (from `backend/`)
- Auto-fix command (local): `uv run --group dev ruff check --fix .` (from `backend/`)

### Frontend (`frontend/package.json`)
- `"lint": "eslint ."` — zero-tolerance check (exits non-zero on lint errors).
- `"lint:fix": "eslint . --fix"` — auto-fixes fixable issues and exits non-zero if unfixable errors remain.

### Taskfile (`Taskfile.yml`)
- `task lint` — runs both `lint:backend` and `lint:frontend`.
- `task lint:fix` — runs auto-fixers on both backend and frontend.
- `task pre-commit:install` — installs the git pre-commit hook via `uv run --directory backend --group dev pre-commit install`.

---

## 4. Pre-Commit Hook Contract (`.pre-commit-config.yaml`)

| Hook ID | Target Files | Command / Behavior | Failure Contract |
|---------|--------------|--------------------|------------------|
| `ruff-check-fix` | `^backend/.*\.py$` | Runs `uv run --directory backend --group dev ruff check --fix` on staged backend Python files | Auto-fixes fixable issues (requiring re-stage) and blocks commit on unfixable lint errors |
| `eslint-fix` | `^frontend/src/.*\.(js\|jsx)$` | Runs `npx --prefix frontend eslint --fix` on staged frontend JS/JSX files | Auto-fixes fixable issues (requiring re-stage) and blocks commit on unfixable lint errors |
| `check-yaml` | `\.ya?ml$` (excluding templates with non-YAML placeholders if any) | Validates YAML syntax for CI workflows and config manifests | Blocks commit on malformed YAML |
