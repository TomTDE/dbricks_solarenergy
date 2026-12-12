.PHONY: install lint fmt test run run-http

install:
	pip install -r requirements.txt -r requirements-dev.txt

lint:
	ruff check .
	ruff format --check .

fmt:
	ruff check --fix .
	ruff format .

test:
	pytest tests -v

run:
	python server.py

run-http:
	MCP_TRANSPORT=http python server.py
