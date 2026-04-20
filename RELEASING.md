# Releasing

## Before you cut a release

1. Update `CHANGELOG.md`.
2. Bump `version` in `pyproject.toml` and `src/actorflow/version.py`.
3. Run the full local validation suite:

```bash
python -m pip install -e .[dev]
ruff check .
ruff format --check .
mypy src
pytest
python -m build
python -m twine check dist/*
```

4. Commit the version bump and changelog.
5. Create and push a Git tag like `v0.1.0`.

## GitHub Actions release flow

The `publish.yml` workflow is configured to publish when a `v*` tag is pushed, or manually with `workflow_dispatch`.

Recommended secure setup:
- use PyPI Trusted Publishing for this repository
- avoid storing long-lived API tokens unless required

## Docs release

The docs workflow publishes MkDocs to GitHub Pages from the default branch.
