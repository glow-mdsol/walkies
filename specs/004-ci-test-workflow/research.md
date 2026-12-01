# Phase 0 Research: Automated CI Test, Lint, and Build Verification Workflow

**Feature**: `004-ci-test-workflow`  
**Date**: 2026-11-28  
**Status**: Completed

---

## 1. CI Platform & Workflow Structure

- **Decision**: Create `.github/workflows/ci.yml` on GitHub Actions using three independent parallel jobs (`Backend Tests`, `Frontend Build`, `Code Lint`) on `ubuntu-latest`, triggered on `pull_request` (`branches: [main]`), `push` (`branches: [main]`), and `workflow_dispatch`.
- **Rationale**:
  - Matches existing repository hosting and `.github/workflows/deploy.yml` conventions (zero added external services or cost).
  - Running three distinct, parallel jobs ensures `FR-005` (independent status check names suitable for branch protection), `FR-006` (sibling stages complete even if one fails), and `SC-002` (<5 minute warm-cache runtime).
  - Omitting `paths:` filters guarantees that single-side or documentation-only PRs still produce deterministic green checks rather than hanging required branch protection checks.
- **Alternatives Considered**:
  - *Single monolithic job running lint + pytest + vite build sequentially*: Slower wall-clock feedback and fails fast before reporting frontend build status if backend tests fail (violates `FR-006`).
  - *Path-filtered jobs (`paths: ['backend/**']`)*: Causes required GitHub branch protection checks to remain perpetually "Expected — Waiting for status to be reported" on frontend-only or docs-only PRs.

---

## 2. Parking Existing Production Deployment (`FR-013`)

- **Decision**: Rename `.github/workflows/deploy.yml` to `.github/workflows/deploy.yml.disabled` (preserving full deployment steps verbatim with a header comment explaining how to re-enable once feature complete).
- **Rationale**:
  - GitHub Actions only registers files ending in `.yml` or `.yaml` inside `.github/workflows/`.
  - Renaming to `.disabled` guarantees **zero** automatic deployments on merges to `main` AND removes the manual "Run workflow" button until explicitly renamed back to `deploy.yml` in a future PR — directly fulfilling `FR-013` and `SC-006`.
  - Preserves 100% of GCP Cloud Run + Firebase Hosting deployment configuration in git with trivial re-enablement (`git mv .github/workflows/deploy.yml.disabled .github/workflows/deploy.yml`).
- **Alternatives Considered**:
  - *Switching `deploy.yml` to `on: workflow_dispatch` only*: Still permits manual deployment execution, which conflicts with the user's decision (Clarification Q1 Option B) to disable both automatic and manual deployment until feature complete.
  - *Deleting `deploy.yml`*: Loses ready-to-restore Cloud Run and Firebase configuration and requires digging through git history later.
  - *Adding `if: false` to jobs inside `deploy.yml`*: Still triggers noisy skipped workflow runs on every push to `main` or leaves manual dispatch visible in the UI.

---

## 3. Backend Python Linting (`ruff`)

- **Decision**: Adopt **`ruff`** (declared in `backend/pyproject.toml` under `[dependency-groups] dev` with `[tool.ruff]` configuration) for backend Python linting and auto-fixing.
- **Rationale**:
  - Single ultra-fast Rust-backed open-source linter (`<1s` across the entire Walkies backend), natively supported by `uv` (`uv run --group dev ruff check .` and `uv run --group dev ruff check --fix .`).
  - Zero external services or licensing costs; unifies flake8/pyflakes/pycodestyle-errors/isort checks in one tool.
  - Configuring `[tool.ruff]` in `backend/pyproject.toml` guarantees a single source of truth shared between CI and local pre-commit hooks (`FR-015`).
  - Starting with a clean, high-signal baseline rule set (`E`, `F`, `W` with pragmatic line-length tolerance e.g. `line-length = 120` or ignoring `E501` where clinical strings/SQL queries exceed 88 chars) avoids cosmetic churn while catching real bugs (unused imports, undefined names, syntax/shadowing bugs, bare excepts).
- **Alternatives Considered**:
  - *Flake8 + isort + black separately*: Slower, requires coordinating three separate configs and plugins.
  - *Pylint*: Slow and overly noisy for fast-moving FastAPI/pandas-style analytics codebases.

---

## 4. Frontend JavaScript / React Linting (`eslint`)

- **Decision**: Adopt **ESLint 9** with flat config (`frontend/eslint.config.js`), `@eslint/js`, `globals`, `eslint-plugin-react`, and `eslint-plugin-react-hooks`, exposed via `npm run lint` (`eslint .`) and `npm run lint:fix` (`eslint . --fix`) in `frontend/package.json`.
- **Rationale**:
  - Matches `frontend/package.json` (`"type": "module"`, React 19, Vite 6).
  - ESLint 9 flat config is the current standard and requires minimal boilerplate (`eslint.config.js` only).
  - `eslint-plugin-react-hooks` catches critical React hook dependency and rules-of-hooks bugs directly in components like `DailyAggregateView.jsx` and `WalkAnalysisView.jsx`.
  - Runs identically in CI (`npm --prefix frontend run lint`) and local pre-commit hooks (`npm --prefix frontend run lint:fix`).
- **Alternatives Considered**:
  - *Biome*: Fast, but less mature React 19 hooks-rule parity compared to `eslint-plugin-react-hooks`.
  - *Legacy `.eslintrc.cjs` with ESLint 8*: Deprecated upstream.

---

## 5. Local Pre-Commit Auto-Linting (`pre-commit`)

- **Decision**: Provide `.pre-commit-config.yaml` at the repository root using the standard open-source `pre-commit` framework (added to `backend/pyproject.toml` `[dependency-groups] dev` so `uv run --group dev pre-commit install` works cross-platform on Windows, macOS, and Linux without needing global Python installs).
- **Rationale**:
  - Uses local/repository-aligned hooks:
    - Backend hook invokes `uv run --directory backend --group dev ruff check --fix` on staged `backend/**/*.py` files so the exact `ruff` version locked in `backend/uv.lock` and rules in `backend/pyproject.toml` are used.
    - Frontend hook invokes `npx --prefix frontend eslint --fix` on staged `frontend/src/**/*.{js,jsx}` files so the exact ESLint version in `frontend/package-lock.json` and `frontend/eslint.config.js` are used.
    - Lightweight YAML syntax validation (`check-yaml`) on `.github/workflows/` and `.pre-commit-config.yaml`.
  - Guarantees 100% rule and tool-version parity between local pre-commit checks and CI (`FR-015`).
  - Works seamlessly on Windows (the developer's active OS) as well as Linux/macOS without requiring bash-only custom scripts.
- **Alternatives Considered**:
  - *Husky + lint-staged (Node-only)*: Awkward for managing Python `uv`/`ruff` hooks and requires Node hooks to invoke Python venvs.
  - *Raw `.git/hooks/pre-commit` shell script*: Not tracked by Git automatically and brittle across Windows PowerShell vs. POSIX shells.

---

## 6. Security, Caching, Concurrency & Action Pinning

- **Decision**:
  - Pin all GitHub Actions in `.github/workflows/ci.yml` to immutable commit SHAs with version comments (matching `.github/workflows/deploy.yml`'s existing supply-chain security practice).
  - Set workflow-level `permissions: contents: read` (`FR-008`).
  - Set `concurrency` with `group: ci-${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}` and `cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}` (`FR-009`).
  - Set `timeout-minutes: 15` on every job (`FR-012`).
  - Enable lockfile-based dependency caching via `astral-sh/setup-uv` (`enable-cache: true`, `cache-dependency-glob: "backend/uv.lock"`) and `actions/setup-node` (`cache: 'npm'`, `cache-dependency-path: frontend/package-lock.json`) (`FR-010`).
  - Run `uv sync --frozen` and `npm ci` to guarantee strict lockfile reproducibility (Edge Case: lockfile drift).
- **Rationale**: Minimizes CI supply-chain attack surface, prevents secret exfiltration from fork PRs, keeps warm-cache runs well under 5 minutes, and protects `main` health records from cancellation.
- **Alternatives Considered**:
  - *Floating major tags (`@v4`)*: Less secure and inconsistent with the repository's existing SHA-pinned `deploy.yml`.

---

## 7. Baseline Lint Cleanup Strategy (`FR-016`)

- **Decision**: Configure clean, practical lint baselines in `backend/pyproject.toml` (`[tool.ruff]`) and `frontend/eslint.config.js`, run auto-fix (`ruff check --fix`, `eslint --fix`), manually resolve any remaining real violations without changing behavior, and verify the full 85-test `pytest` suite + `npm --prefix frontend run build` pass with zero regressions.
- **Rationale**: Directly satisfies `FR-016` and `SC-007` so full-repo CI linting starts 100% green on day one.
