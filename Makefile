COMPOSE = docker compose run --rm spark
ROWS ?= 2000000

.PHONY: build lint test run run-small clean

build:
	docker compose build

lint:
	$(COMPOSE) ruff check src tests

test:
	$(COMPOSE) pytest -q

run:
	$(COMPOSE) python -m medallion.run_pipeline --rows $(ROWS)

run-small:
	$(COMPOSE) python -m medallion.run_pipeline --rows 50000 --skip-benchmark

clean:
	rm -rf data spark-warehouse metastore_db derby.log
