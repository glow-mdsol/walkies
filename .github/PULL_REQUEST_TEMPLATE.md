## Summary

<!-- Briefly describe what this PR changes and why. -->

- **Spec / Issue**: <!-- e.g., `specs/004-ci-test-workflow/` or `#123` -->

## Type of Change

- [ ] Feature (`feat`)
- [ ] Bug fix (`fix`)
- [ ] CI / Tooling / Chore (`ci` / `chore`)
- [ ] Refactor (`refactor`)
- [ ] Documentation (`docs`)

## Key Changes

- 

## Clinical & Scientific Notes *(if applicable)*

<!-- Cite any peer-reviewed literature / DOIs / PMIDs (Constitution Principle VII) and note if `ANALYTICS_VERSION` was incremented. Leave N/A for non-clinical changes. -->

- N/A

## Verification

<!-- Summarize test, lint, and build verification performed locally. -->

- [ ] Backend tests: `cd backend && uv run pytest -v`
- [ ] Backend lint: `uv run --project backend --group dev ruff check backend/`
- [ ] Frontend lint: `npm --prefix frontend run lint`
- [ ] Frontend build: `npm --prefix frontend run build`

## Checklist

- [ ] Changes are tightly scoped to a single feature/fix on a dedicated branch (no unrelated changes)
- [ ] External services (Garmin, CareLink, Dexcom, Tandem, Google OAuth) are mocked in automated tests
- [ ] No private health data (`.fit`, `.csv`, `.gpx`), credentials, session tokens, or OAuth secrets are committed
- [ ] All user data queries and storage paths remain strictly tenant-isolated by `user_sub` *(or N/A)*
- [ ] Canonical `mmol/L` storage, UTC timestamps, and `mmol/L` / `mg/dL` display unit support are preserved *(or N/A)*
- [ ] Relevant docs / Spec Kit artifacts (`tasks.md`, `DEVELOPMENT.md`, `AGENTS.md`, `CLAUDE.md`) are updated
