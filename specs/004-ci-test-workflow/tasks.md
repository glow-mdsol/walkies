# Tasks: Automated CI Test, Lint, and Build Verification Workflow

**Input**: Design documents from `/specs/004-ci-test-workflow/`  
**Prerequisites**: `plan.md`, `spec.md`, `research.md`, `data-model.md`, `contracts/ci-contracts.md`, `quickstart.md`  
**Tests**: Automated pytest workflow/config contract tests included per Constitution Principle IV (`backend/tests/test_ci_workflow_config.py`).  
**Organization**: Tasks are grouped by user story in priority order to enable independent implementation and testing of each increment.

## Format: `[ID] [P?] [Story] Description with file path`

- **[P]**: Can run in parallel (different files, no dependencies on incomplete tasks)
- **[Story]**: Which user story this task belongs to (`[US1]`, `[US2]`, `[US3]`, `[US4]`, `[US5]`)
- Every task includes exact file paths

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Prepare feature branch workspace and verify pinned third-party GitHub Action SHAs matching `.github/workflows/deploy.yml` conventions.

- [X] T001 Verify feature branch `004-ci-test-workflow` and inspect existing workflow directory `.github/workflows/`
- [X] T002 [P] Resolve immutable commit SHAs for `actions/checkout`, `astral-sh/setup-uv`, and `actions/setup-node` to match SHA-pinning policy in `.github/workflows/deploy.yml`

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Configure shared backend and frontend linting dependencies and rule files that block both CI linting and local pre-commit hooks.

**⚠️ CRITICAL**: Complete these dependency and configuration files before implementing CI lint jobs or baseline lint cleanup.

- [X] T003 [P] Add `[dependency-groups] dev` (`ruff`, `pre-commit`, `pyyaml`) and single-source `[tool.ruff]` baseline configuration in `backend/pyproject.toml` and refresh `backend/uv.lock`
- [X] T004 [P] Add ESLint 9 devDependencies (`eslint`, `@eslint/js`, `globals`, `eslint-plugin-react`, `eslint-plugin-react-hooks`) and `"lint": "eslint ."` / `"lint:fix": "eslint . --fix"` scripts in `frontend/package.json` and refresh `frontend/package-lock.json`
- [X] T005 [P] Create ESLint 9 flat configuration for React 19, JSX, and React Hooks in `frontend/eslint.config.js`

**Checkpoint**: Foundation ready — backend and frontend linter toolchains and lockfiles are installed and locked. User story implementation can proceed.

---

## Phase 3: User Story 1 - Automated Verification on Pull Requests (Priority: P1) 🎯 MVP

**Goal**: Automatically run the full backend pytest suite and frontend production build as independent status checks (`Backend Tests`, `Frontend Build`) whenever a pull request targeting `main` is opened, updated, or reopened.

**Independent Test**: Validate `.github/workflows/ci.yml` via `backend/tests/test_ci_workflow_config.py` and run `cd backend && uv run pytest -v` and `npm --prefix frontend run build` locally to confirm both PR checks execute hermetically with exit code 0.

### Tests for User Story 1

> **NOTE: Write these tests FIRST, ensure they FAIL before implementation**

- [X] T006 [P] [US1] Create CI workflow contract tests asserting `pull_request` trigger on `branches: [main]`, distinct parallel jobs `Backend Tests` and `Frontend Build` (no `needs:` dependencies, no `paths:` filters), zero `secrets.*` references, and `timeout-minutes: 15` in `backend/tests/test_ci_workflow_config.py`

### Implementation for User Story 1

- [X] T007 [US1] Create `.github/workflows/ci.yml` with `pull_request` (`branches: [main]`) trigger and parallel `backend-tests` (`Backend Tests`: `uv sync --frozen` + `uv run pytest -v` with `WALKIES_DEV_BYPASS_AUTH=1`) and `frontend-build` (`Frontend Build`: `npm ci` + `npm run build`) jobs using SHA-pinned actions
- [X] T008 [US1] Verify hermetic local parity for `Backend Tests` (`backend/tests/`) and `Frontend Build` (`frontend/dist/`) without external secrets

**Checkpoint**: User Story 1 (MVP) is functional and independently testable — PRs targeting `main` automatically verify backend tests and frontend production compilation.

---

## Phase 4: User Story 2 - Primary Branch Health & On-Demand Verification (Priority: P2)

**Goal**: Run the same verification suite automatically on pushes to `main` and allow maintainers to trigger on-demand runs against any branch.

**Independent Test**: Verify `.github/workflows/ci.yml` declares both `push` (`branches: [main]`) and `workflow_dispatch` triggers via `backend/tests/test_ci_workflow_config.py`.

### Tests for User Story 2

- [X] T009 [P] [US2] Add assertions verifying `push` (`branches: [main]`) and `workflow_dispatch` triggers on `.github/workflows/ci.yml` in `backend/tests/test_ci_workflow_config.py`

### Implementation for User Story 2

- [X] T010 [US2] Add `push` (`branches: [main]`) and `workflow_dispatch` triggers to `.github/workflows/ci.yml`

**Checkpoint**: User Stories 1 and 2 are complete — both PRs and `main` branch merges/manual runs receive full verification.

---

## Phase 5: User Story 4 - Park Production Deployment Until Feature Complete (Priority: P2)

**Goal**: Fully disable automatic and manual production deployment in the repository while preserving deployment configuration for future explicit re-enablement (`FR-013`, `SC-006`).

**Independent Test**: Verify `.github/workflows/deploy.yml` no longer exists (so GitHub Actions registers neither automatic nor manual deployment triggers) while `.github/workflows/deploy.yml.disabled` preserves the full Cloud Run + Firebase Hosting workflow.

### Tests for User Story 4

- [X] T011 [P] [US4] Add assertions verifying `.github/workflows/deploy.yml` does not exist and `.github/workflows/deploy.yml.disabled` exists with preserved deployment steps and parked header comment in `backend/tests/test_ci_workflow_config.py`

### Implementation for User Story 4

- [X] T012 [US4] Rename `.github/workflows/deploy.yml` to `.github/workflows/deploy.yml.disabled` and prepend a header comment documenting parked status and `git mv` re-enablement instructions in `.github/workflows/deploy.yml.disabled`

**Checkpoint**: Production deployments are fully parked until feature complete.

---

## Phase 6: User Story 5 - Code Linting in CI and Local Auto-Linting Pre-Commit Checks (Priority: P2)

**Goal**: Enforce backend (`ruff`) and frontend (`eslint`) code linting as a required `Code Lint` CI gate, configure local pre-commit auto-linting hooks sharing the identical ruleset, and clean up all pre-existing baseline lint violations without behavior changes (`FR-014`–`FR-016`, `SC-007`).

**Independent Test**: Run `cd backend && uv run --group dev ruff check .`, `npm --prefix frontend run lint`, and `uv run --directory backend --group dev pre-commit run --all-files`; confirm 0 violations and 100% pytest pass rate.

### Tests for User Story 5

- [X] T013 [P] [US5] Add assertions verifying the `Code Lint` job in `.github/workflows/ci.yml`, `[tool.ruff]` in `backend/pyproject.toml`, `frontend/eslint.config.js`, and hooks (`ruff-check-fix`, `eslint-fix`, `check-yaml`) in `.pre-commit-config.yaml` within `backend/tests/test_ci_workflow_config.py`

### Implementation for User Story 5

- [X] T014 [US5] Add parallel `lint` (`Code Lint`) job (`timeout-minutes: 15`, `uv sync --frozen --group dev` + `uv run --group dev ruff check .`, `npm ci` + `npm run lint`) to `.github/workflows/ci.yml`
- [X] T015 [P] [US5] Create `.pre-commit-config.yaml` configuring local `ruff-check-fix` (`^backend/.*\.py$`), `eslint-fix` (`^frontend/src/.*\.(js|jsx)$`), and `check-yaml` hooks using the shared CI rulesets
- [X] T016 [P] [US5] Add `lint`, `lint:backend`, `lint:frontend`, `lint:fix`, and `pre-commit:install` developer commands in `Taskfile.yml`
- [X] T017 [P] [US5] Run `ruff check --fix .` and resolve remaining baseline Python lint violations without behavior changes across `backend/` (`backend/main.py`, `backend/analytics/`, `backend/telemetry/`, `backend/tests/`, `backend/sources_review/`)
- [X] T018 [P] [US5] Run `npm --prefix frontend run lint:fix` and resolve remaining baseline JS/JSX lint violations without behavior changes across `frontend/src/`

**Checkpoint**: Full-repo backend and frontend linting passes cleanly in CI and locally via auto-fixing pre-commit hooks.

---

## Phase 7: User Story 3 - Fast, Hermetic, and Resource-Efficient Execution (Priority: P3)

**Goal**: Harden `.github/workflows/ci.yml` with read-only permissions, PR-only concurrency cancellation, lockfile caching, SHA-pinned actions, and 15-minute job timeouts (`FR-007`–`FR-012`, `SC-002`, `SC-004`, `SC-005`).

**Independent Test**: Verify via `backend/tests/test_ci_workflow_config.py` that `.github/workflows/ci.yml` enforces `permissions: { contents: read }`, PR-only `cancel-in-progress`, lockfile-keyed caching for both `uv` and `npm`, `timeout-minutes: 15` on every job, and 40-char SHA pinning on all `uses:` references.

### Tests for User Story 3

- [X] T019 [P] [US3] Add assertions verifying `permissions: { contents: read }`, PR-only concurrency (`cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}`), `uv`/`npm` lockfile caching, `timeout-minutes: 15`, and 40-char commit SHA pinning on all `uses:` actions in `backend/tests/test_ci_workflow_config.py`

### Implementation for User Story 3

- [X] T020 [US3] Configure top-level `permissions: { contents: read }`, `concurrency` (`group: ci-${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}`, `cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}`), lockfile caching (`enable-cache: true` with `backend/uv.lock` and `cache: 'npm'` with `frontend/package-lock.json`), and `timeout-minutes: 15` across all jobs in `.github/workflows/ci.yml`

**Checkpoint**: All five user stories are implemented, hardened, and independently verified.

---

## Phase 8: Polish & Cross-Cutting Concerns

**Purpose**: Documentation updates and full end-to-end validation across all quickstart scenarios.

- [X] T021 [P] Update `DEVELOPMENT.md`, `AGENTS.md`, and `CLAUDE.md` with CI workflow status checks, parked deployment note, lint commands, and pre-commit hook setup (`uv run --directory backend --group dev pre-commit install`)
- [X] T022 Run complete backend test suite (`cd backend && uv run pytest -v`) and verify 100% pass rate including `backend/tests/test_ci_workflow_config.py` (`SC-007`)
- [X] T023 Run full-repository backend and frontend lint checks (`cd backend && uv run --group dev ruff check .` and `npm --prefix frontend run lint`) and verify 0 violations (`SC-007`)
- [X] T024 Run frontend production build (`npm --prefix frontend run build`) and execute all local validation scenarios in `specs/004-ci-test-workflow/quickstart.md` (including `pre-commit run --all-files`)

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: Starts immediately (`T001`–`T002`).
- **Foundational (Phase 2)**: Depends on Phase 1 (`T003`–`T005` all parallelizable).
- **User Story 1 (Phase 3 — P1 MVP)**: Depends on Phase 1 & Phase 2 (`T006`–`T008`).
- **User Story 2 (Phase 4 — P2)**: Depends on `.github/workflows/ci.yml` from Phase 3 (`T009`–`T010`).
- **User Story 4 (Phase 5 — P2)**: Independent of Phase 2/3 (`T011`–`T012` can run in parallel with US1/US2).
- **User Story 5 (Phase 6 — P2)**: Depends on Phase 2 (`T003`–`T005`) and `.github/workflows/ci.yml` (`T007`) for `T014`; `T015`, `T016`, `T017`, `T018` can all run in parallel.
- **User Story 3 (Phase 7 — P3)**: Depends on `.github/workflows/ci.yml` (`T007`, `T010`, `T014`) to harden all three jobs together (`T019`–`T020`).
- **Polish (Phase 8)**: Depends on completion of all desired user stories (`T021`–`T024`).

```mermaid
flowchart TD
    Setup["Phase 1: Setup (T001-T002)"] --> Foundational["Phase 2: Linter Toolchains (T003-T005)"]
    Foundational --> US1["Phase 3: US1 PR Tests & Build MVP (T006-T008)"]
    Setup --> US4["Phase 5: US4 Park Deployment (T011-T012)"]
    US1 --> US2["Phase 4: US2 Main & Manual Triggers (T009-T010)"]
    US1 --> US5["Phase 6: US5 CI Lint, Pre-Commit & Cleanup (T013-T018)"]
    US2 --> US3["Phase 7: US3 Concurrency, Cache & Hardening (T019-T020)"]
    US5 --> US3
    US3 --> Polish["Phase 8: Docs & E2E Verification (T021-T024)"]
    US4 --> Polish
```

---

## Parallel Execution Examples

```bash
# Phase 2 Foundational (run in parallel):
T003: Configure ruff + pre-commit in backend/pyproject.toml
T004: Add ESLint 9 devDependencies + lint scripts in frontend/package.json
T005: Create frontend/eslint.config.js

# Phase 6 User Story 5 (run in parallel after T003-T005):
T015: Create .pre-commit-config.yaml
T016: Add lint & pre-commit tasks in Taskfile.yml
T017: Clean up baseline backend Python lint violations in backend/
T018: Clean up baseline frontend JS/JSX lint violations in frontend/src/
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)
1. Complete Phase 1 (`T001`–`T002`) and Phase 2 (`T003`–`T005`).
2. Complete Phase 3 (`T006`–`T008`) to deliver automated PR backend tests and frontend build verification.
3. **Validate MVP**: Run `uv run pytest -v` and `npm --prefix frontend run build`.

### Full Incremental Delivery
1. Add Phase 4 (`US2`: `main` push + manual dispatch) and Phase 5 (`US4`: park `deploy.yml` → `deploy.yml.disabled`).
2. Add Phase 6 (`US5`: `Code Lint` CI job, `.pre-commit-config.yaml`, `Taskfile.yml`, and baseline backend/frontend lint cleanup).
3. Add Phase 7 (`US3`: read-only permissions, PR concurrency cancellation, caching, SHA pinning, timeouts).
4. Finish with Phase 8 (`T021`–`T024`) for docs and full end-to-end validation.
