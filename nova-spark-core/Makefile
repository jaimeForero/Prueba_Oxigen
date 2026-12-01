.PHONY: install lint format test build publish-dry-run simulate-release

install:
	poetry install

lint:
	poetry check --lock
	poetry run ruff check .
	poetry run ruff format --check .

format:
	poetry run ruff check --fix .
	poetry run ruff format .

test:
	poetry run pytest --cov --cov-report=term-missing

build:
	poetry build

publish-dry-run: build
	DRY_RUN=true ./scripts/publish.sh

# Run the release job end to end on a throwaway clone (no push, dry-run publish).
simulate-release:
	./scripts/simulate-release.sh
