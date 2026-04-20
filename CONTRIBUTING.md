# Contributing

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -U pip
python -m pip install -e .[dev]
```

## Development commands

```bash
ruff check .
ruff format .
mypy src
pytest
```

## Project expectations

- Keep the public API small and intentional.
- Add or update docs when behavior changes.
- Add tests for new runtime, workflow, or transport behavior.
- Preserve backwards compatibility where practical, or document breakage clearly.

## Pull requests

Please include:
- a clear summary of the change
- tests for behavior changes
- documentation updates when user-facing behavior changes
- changelog notes for notable additions or breaking changes
