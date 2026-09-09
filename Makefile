.PHONY: install run test clean

install:
	pip install -r requirements-dev.txt

run:
	python -m src.pipeline.run

test:
	pytest -q

clean:
	rm -rf data warehouse .pytest_cache
	find . -name __pycache__ -type d -exec rm -rf {} +
