# Quickstart Validation Guide: Automated CI Test, Lint, and Build Verification Workflow

**Feature**: `004-ci-test-workflow`  
**Date**: 2026-11-28  
**Status**: Completed

---

## 1. Prerequisites

- Python 3.12+ managed via `uv` in `backend/`
- Node.js 20+ and `npm` in `frontend/`
- Git repository checkout

---

## 2. Local Verification Scenarios

### Scenario 1: Backend Automated Test Suite (Mirrors `Backend Tests` CI Job)
```bash
cd backend
uv sync --frozen --group dev
uv run pytest -v
```
**Expected outcome**: All backend tests (including workflow/config validation tests in `backend/tests/test_ci_workflow_config.py`) pass with 0 failures and 0 external network/credential dependencies.

### Scenario 2: Frontend Production Build (Mirrors `Frontend Build` CI Job)
```bash
npm --prefix frontend ci
npm --prefix frontend run build
```
**Expected outcome**: Production assets compile cleanly into `frontend/dist/` with exit code `0`.

### Scenario 3: Full-Repository Code Linting (Mirrors `Code Lint` CI Job)
```bash
# Backend lint check
cd backend && uv run --group dev ruff check . && cd ..

# Frontend lint check
npm --prefix frontend run lint
```
**Expected outcome**: Both commands exit with code `0` and report 0 violations across all existing backend and frontend source files (`SC-007`).

### Scenario 4: Local Pre-Commit Auto-Linting Hook (`FR-015`)
1. Install the pre-commit hook:
   ```bash
   uv run --project backend --group dev pre-commit install
   ```
2. Run against all tracked files or a staged file with an intentional unused import:
   ```bash
   uv run --project backend --group dev pre-commit run --all-files
   ```
**Expected outcome**: Clean files pass; staged files with fixable lint issues are auto-fixed before commit, and unfixable violations halt the commit with file/line diagnostics.

### Scenario 5: Parked Deployment Verification (`FR-013`, `SC-006`)
- Confirm `.github/workflows/deploy.yml` does **not** exist.
- Confirm `.github/workflows/deploy.yml.disabled` exists and retains the full GCP Cloud Run + Firebase Hosting deployment configuration.

### Scenario 6: GitHub Pull Request Verification (`SC-001`–`SC-005`)
1. Push the feature branch and open a pull request targeting `main`.
2. Confirm three independent status checks appear and pass on the PR:
   - `Backend Tests`
   - `Frontend Build`
   - `Code Lint`
3. Push a follow-up commit while a run is active to verify the superseded PR run cancels automatically.
4. Confirm no deployment workflow triggers on merge to `main`.
