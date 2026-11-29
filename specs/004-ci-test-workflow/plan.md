# Implementation Plan: Automated CI Test, Lint, and Build Verification Workflow

**Branch**: `004-ci-test-workflow` | **Date**: 2026-11-28 | **Spec**: [spec.md](file:///c:/Users/grlow.LAPTOP-FRGT971S/Documents/Projects/walkies/specs/004-ci-test-workflow/spec.md)

**Input**: Feature specification from `/specs/004-ci-test-workflow/spec.md`

## Summary

Establish automated continuous integration verification for Walkies via GitHub Actions (`.github/workflows/ci.yml`) running three independent, parallel, secret-free quality gates — **Backend Tests** (`uv run pytest -v`), **Frontend Build** (`npm run build`), and **Code Lint** (`ruff` + `eslint`) — on pull requests targeting `main`, pushes to `main`, and manual dispatches. Simultaneously park the existing automatic production deployment workflow by renaming `.github/workflows/deploy.yml` to `.github/workflows/deploy.yml.disabled` until feature complete, configure shared local pre-commit auto-linting hooks (`.pre-commit-config.yaml`), and clean up pre-existing baseline lint violations across backend and frontend so full-repo CI linting passes immediately.

## Technical Context

**Language/Version**: Python 3.12 (`backend/`, managed via `uv`), JavaScript / JSX ES2022+ (`frontend/`, Node.js 20 + npm), YAML (GitHub Actions & pre-commit)

**Primary Dependencies**:
- **CI Runtime**: GitHub Actions (`ubuntu-latest`), SHA-pinned `actions/checkout`, `astral-sh/setup-uv`, `actions/setup-node`
- **Backend Testing & Linting**: `pytest>=9.2.0`, `ruff`, `pre-commit` (in `backend/pyproject.toml` `[dependency-groups] dev`)
- **Frontend Build & Linting**: `vite@^6.3.2`, `eslint`, `@eslint/js`, `globals`, `eslint-plugin-react`, `eslint-plugin-react-hooks` (in `frontend/package.json` `devDependencies`)

**Storage**: N/A (ephemeral test SQLite files created inside pytest temp directories; no production database required)

**Testing**:
- `uv run pytest -v` (85+ existing tests + new `backend/tests/test_ci_workflow_config.py` verifying CI YAML structure, parked deployment state, and lint/pre-commit config integrity)
- `uv run --group dev ruff check .` (backend lint)
- `npm --prefix frontend run lint` & `npm --prefix frontend run build` (frontend lint + Vite production build)

**Target Platform**: GitHub Actions Linux runners (`ubuntu-latest`) for CI; cross-platform developer workstations (Windows, macOS, Linux) for local pre-commit hooks

**Project Type**: Full-stack web application (`backend/` FastAPI + `frontend/` React/Vite SPA) with repository-level CI/CD and developer tooling

**Performance Goals**:
- `<5 minutes` end-to-end warm-cache CI run (`SC-002`)
- `<30 seconds` cancellation of superseded PR runs (`SC-005`)
- `15 minutes` hard timeout per job (`FR-012`)

**Constraints**:
- Zero production secrets, OAuth credentials, or live external wearable/CGM API calls (`FR-007`, `SC-004`)
- Least-privilege `permissions: contents: read` (`FR-008`)
- Strict lockfile reproducibility (`uv sync --frozen`, `npm ci`)
- Production deployment fully disabled (both auto and manual) until explicitly re-enabled (`FR-013`, `SC-006`)
- Zero behavioral regressions during baseline lint cleanup (`FR-016`, `SC-007`)

**Scale/Scope**: Repository-wide verification covering ~25 backend Python files (~85+ pytest cases) and ~15 frontend React/JS source files

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| Principle | Pre-Research Check | Post-Design Check | Notes |
| :--- | :---: | :---: | :--- |
| **I. Clinical & Metabolic Accuracy** | ✅ PASS | ✅ PASS | Baseline lint cleanup strictly avoids altering clinical/glycemic calculations; full pytest suite verifies zero regressions. |
| **II. Data Privacy, Security & Tenant Isolation** | ✅ PASS | ✅ PASS | CI runs with `permissions: contents: read`, zero secrets, SHA-pinned third-party actions, and no private medical data. |
| **III. Deterministic & Versioned Analytics** | ✅ PASS | ✅ PASS | Analytics engine behavior untouched; deterministic test suite verified on every PR and `main` push. |
| **IV. Test-Verified Quality & External Mocking** | ✅ PASS | ✅ PASS | Directly enforces this principle automatically on every PR; adds automated workflow/config contract tests in `backend/tests/test_ci_workflow_config.py`. |
| **V. Discrete Scope, Branch & Pull Request Discipline** | ✅ PASS | ✅ PASS | Developed on dedicated branch `004-ci-test-workflow` and merged via PR; parks `deploy.yml` cleanly as requested. |
| **VI. Direct Provider Integration & Multi-Modal Telemetry (USP)** | ✅ PASS | ✅ PASS | All provider sync tests (Garmin, CareLink, Dexcom, Tandem) execute automatically with mocks in CI. |
| **VII. Evidence-Based Design & Scientific Literature Review** | ✅ PASS | ✅ PASS | No physiological/glycemic analytical models are introduced or modified (infrastructure/CI scope only). |

*Gate Result*: **PASS** — Zero constitution violations.

## Project Structure

### Documentation (this feature)

```text
specs/004-ci-test-workflow/
├── plan.md                  # This file (/speckit-plan output)
├── research.md              # Phase 0 tooling, security, and deployment-parking decisions
├── data-model.md            # Phase 1 CI run/stage/lint/pre-commit entities & validation rules
├── quickstart.md            # Phase 1 end-to-end validation guide
├── contracts/
│   └── ci-contracts.md      # Phase 1 workflow status check, CLI, pre-commit, and parked-deploy contracts
├── checklists/
│   └── requirements.md      # Specification quality checklist (16/16 passing)
└── tasks.md                 # Phase 2 task breakdown (created by /speckit-tasks)
```

### Source Code (repository root)

```text
.github/
└── workflows/
    ├── ci.yml                              # NEW: Parallel Backend Tests, Frontend Build, Code Lint workflow
    └── deploy.yml.disabled                 # RENAMED from deploy.yml: parked until feature complete
.pre-commit-config.yaml                     # NEW: Local auto-linting pre-commit hooks (ruff + eslint + yaml)
Taskfile.yml                                # UPDATED: Add lint, lint:fix, pre-commit:install helper tasks
backend/
├── pyproject.toml                          # UPDATED: Add [dependency-groups] dev (ruff, pre-commit) & [tool.ruff]
├── uv.lock                                 # UPDATED: Locked dev dependencies
├── main.py / analytics/ / telemetry/       # UPDATED (minimal): Baseline ruff lint cleanup (no behavior change)
└── tests/
    └── test_ci_workflow_config.py          # NEW: Pytest validation of CI workflow, parked deploy, and lint config
frontend/
├── package.json                            # UPDATED: Add ESLint devDependencies and lint / lint:fix scripts
├── package-lock.json                       # UPDATED: Locked ESLint devDependencies
├── eslint.config.js                        # NEW: ESLint 9 flat config for React 19 + JSX + React Hooks
└── src/                                    # UPDATED (minimal): Baseline ESLint cleanup (no behavior change)
```

**Structure Decision**: Full-stack repository layout preserving existing `backend/` and `frontend/` directories, adding GitHub Actions CI under `.github/workflows/ci.yml`, parking deployment as `.github/workflows/deploy.yml.disabled`, and sharing single-source lint configurations (`backend/pyproject.toml`, `frontend/eslint.config.js`) across CI and `.pre-commit-config.yaml`.

## Complexity Tracking

*No constitution violations or unjustified architectural patterns.*
