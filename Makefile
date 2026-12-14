.PHONY: test test-sql test-python

test: test-sql test-python

test-sql:
	python3 scripts/verify_sql.py

test-python:
	python3 scripts/verify_python.py
