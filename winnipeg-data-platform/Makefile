PY ?= python
.PHONY: install demo test lint clean
install:
	$(PY) -m pip install -r requirements.txt
demo:
	$(PY) -m src.demo
test:
	$(PY) -m pytest -q
lint:
	$(PY) -m ruff check src tests
clean:
	rm -rf data warehouse reports .pytest_cache
