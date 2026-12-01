"""Contract tests for CI workflow, parked deployment, linter configs, and pre-commit hooks.

Covers Spec 004-ci-test-workflow (US1-US5, FR-001 through FR-016).
"""

from __future__ import annotations

import json
import re
import tomllib
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CI_WORKFLOW = REPO_ROOT / ".github" / "workflows" / "ci.yml"
DEPLOY_ACTIVE = REPO_ROOT / ".github" / "workflows" / "deploy.yml"
DEPLOY_DISABLED = REPO_ROOT / ".github" / "workflows" / "deploy.yml.disabled"
PRE_COMMIT_CONFIG = REPO_ROOT / ".pre-commit-config.yaml"
BACKEND_PYPROJECT = REPO_ROOT / "backend" / "pyproject.toml"
FRONTEND_PACKAGE_JSON = REPO_ROOT / "frontend" / "package.json"
FRONTEND_ESLINT_CONFIG = REPO_ROOT / "frontend" / "eslint.config.js"

SHA_PIN_RE = re.compile(r"^[^@\s]+@[0-9a-f]{40}$")


def _load_ci_workflow() -> dict:
    assert CI_WORKFLOW.exists(), f"Missing CI workflow at {CI_WORKFLOW}"
    raw = CI_WORKFLOW.read_text(encoding="utf-8")
    data = yaml.safe_load(raw)
    assert isinstance(data, dict)
    return data


def _get_on_block(workflow: dict) -> dict:
    # PyYAML 1.1 parses unquoted `on:` as boolean True
    on_block = workflow.get("on", workflow.get(True))
    assert isinstance(on_block, dict), "CI workflow must define an `on:` trigger mapping"
    return on_block


def test_ci_triggers_cover_pr_main_push_and_manual_dispatch():
    """US1 & US2 (FR-001..FR-004): CI runs on PRs to main, pushes to main, and workflow_dispatch."""
    wf = _load_ci_workflow()
    on_block = _get_on_block(wf)

    assert "pull_request" in on_block
    assert "main" in on_block["pull_request"].get("branches", [])
    assert "paths" not in on_block["pull_request"], "Do not skip required checks via path filters"

    assert "push" in on_block
    assert "main" in on_block["push"].get("branches", [])
    assert "paths" not in on_block["push"]

    assert "workflow_dispatch" in on_block


def test_ci_jobs_are_independent_parallel_hermetic_and_timed():
    """US1, US3, US5 (FR-005..FR-008, FR-010, FR-012): Distinct jobs, no secrets, caching, timeouts, SHA pins."""
    raw = CI_WORKFLOW.read_text(encoding="utf-8")
    assert "secrets." not in raw, "CI verification workflow must not depend on production secrets (FR-007)"

    wf = _load_ci_workflow()
    assert wf.get("permissions") == {"contents": "read"}, "CI must use least-privilege read-only permissions (FR-008)"

    concurrency = wf.get("concurrency")
    assert isinstance(concurrency, dict)
    assert "group" in concurrency
    assert "refs/heads/main" in str(concurrency.get("cancel-in-progress", ""))

    jobs = wf.get("jobs", {})
    assert set(jobs.keys()) == {"backend-tests", "frontend-build", "lint"}

    expected_names = {
        "backend-tests": "Backend Tests",
        "frontend-build": "Frontend Build",
        "lint": "Code Lint",
    }
    for job_id, display_name in expected_names.items():
        job = jobs[job_id]
        assert job.get("name") == display_name
        assert "needs" not in job, f"Job {job_id} must run independently without blocking on sibling stages (FR-006)"
        assert isinstance(job.get("timeout-minutes"), int) and 1 <= job["timeout-minutes"] <= 30

        steps = job.get("steps", [])
        uses_refs = [s["uses"] for s in steps if "uses" in s]
        assert uses_refs, f"Job {job_id} should include checkout/setup actions"
        for ref in uses_refs:
            assert SHA_PIN_RE.match(ref), f"Action {ref} must be pinned to a 40-char commit SHA"

    # Verify backend tests run frozen sync + pytest
    backend_runs = "\n".join(s.get("run", "") for s in jobs["backend-tests"]["steps"])
    assert "uv sync --frozen" in backend_runs
    assert "uv run pytest" in backend_runs

    # Verify frontend build runs npm ci + npm run build
    frontend_runs = "\n".join(s.get("run", "") for s in jobs["frontend-build"]["steps"])
    assert "npm ci" in frontend_runs
    assert "npm run build" in frontend_runs

    # Verify lint job runs both ruff and npm run lint
    lint_runs = "\n".join(s.get("run", "") for s in jobs["lint"]["steps"])
    assert "ruff check" in lint_runs
    assert "npm run lint" in lint_runs

    # Verify lockfile caching is configured for both uv and npm
    assert "enable-cache: true" in raw
    assert "backend/uv.lock" in raw
    assert "frontend/package-lock.json" in raw


def test_production_deployment_workflow_is_parked():
    """US4 (FR-013, SC-006): Active deploy.yml is disabled; deploy.yml.disabled preserves deployment config."""
    assert not DEPLOY_ACTIVE.exists(), "Active .github/workflows/deploy.yml must be parked until feature complete"
    assert DEPLOY_DISABLED.exists(), "Parked .github/workflows/deploy.yml.disabled must preserve deployment workflow"

    disabled_text = DEPLOY_DISABLED.read_text(encoding="utf-8")
    assert "PARKED" in disabled_text.upper()
    assert "git mv" in disabled_text
    assert "gcloud run deploy" in disabled_text
    assert "firebase deploy" in disabled_text


def test_lint_and_pre_commit_configurations_aligned():
    """US5 (FR-014, FR-015): Shared ruff, ESLint, and pre-commit configs exist and align."""
    # Backend pyproject.toml ruff + dev dependencies
    pyproject = tomllib.loads(BACKEND_PYPROJECT.read_text(encoding="utf-8"))
    dev_deps = pyproject.get("dependency-groups", {}).get("dev", [])
    assert any(d.startswith("ruff") for d in dev_deps)
    assert any(d.startswith("pre-commit") for d in dev_deps)
    assert "ruff" in pyproject.get("tool", {})

    # Frontend package.json + eslint.config.js
    pkg = json.loads(FRONTEND_PACKAGE_JSON.read_text(encoding="utf-8"))
    scripts = pkg.get("scripts", {})
    assert scripts.get("lint") == "eslint ."
    assert scripts.get("lint:fix") == "eslint . --fix"
    assert FRONTEND_ESLINT_CONFIG.exists()

    # Pre-commit config
    assert PRE_COMMIT_CONFIG.exists()
    pc = yaml.safe_load(PRE_COMMIT_CONFIG.read_text(encoding="utf-8"))
    hook_ids = {h["id"] for repo in pc.get("repos", []) for h in repo.get("hooks", [])}
    assert {"ruff-check-fix", "eslint-fix", "check-yaml"}.issubset(hook_ids)
