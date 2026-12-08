.PHONY: install lint fmt typecheck test check demo down

install:
	pip install -e ".[dev]"

lint:
	ruff check .
	ruff format --check .

fmt:
	ruff check --fix .
	ruff format .

typecheck:
	mypy

test:
	pytest

check: lint typecheck test

demo:
	docker compose up --build -d
	@echo "mesh is up: fra :7401  dub :7402  msk :7403  nyc :7404  sgp :7405"

down:
	docker compose down -v
