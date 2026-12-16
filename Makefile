# Convenience targets (Linux/macOS/WSL/CI). On Windows without make, run the
# docker commands shown in the README directly.
IMAGE ?= claims-lakehouse
DOCKER_RUN = docker run --rm -v "$(CURDIR)/data:/app/data" --env-file .env $(IMAGE)

.PHONY: build test lint shell

build:
	docker build -t $(IMAGE) .

lint:
	ruff check .
	ruff format --check .

test:
	pytest -q

shell: build
	$(DOCKER_RUN) bash
