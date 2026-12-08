.PHONY: install lint fmt test test-unit precommit

install:
	pip install -r requirements-dev.txt
	pre-commit install

lint:
	ruff check .
	ruff format --check .

fmt:
	ruff check --fix .
	ruff format .

test:
	python -m compileall -q 01_download.py 02_unzip.py 03_bronze_ingest.py 04_silver_clean.py 05_gold_join.py transformations.py
	pytest tests -v --ignore=tests/unit

test-unit:
	pytest tests/unit -v

precommit:
	pre-commit run --all-files
