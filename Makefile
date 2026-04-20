PYTHON ?= python3

install:
	$(PYTHON) -m pip install -e .[dev]

format:
	ruff format .

lint:
	ruff check .
	mypy src

test:
	PYTHONPATH=src pytest -q

docs:
	mkdocs serve
