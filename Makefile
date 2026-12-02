# The source tree contains tracked .pyc files. Keep checks read-only there.
export PYTHONDONTWRITEBYTECODE := 1

.PHONY: check check-static

check: check-static
	uv run --locked --group dev pytest -q

check-static:
	uv run --locked --group dev ruff check .
	uv run --locked --group dev pyright
	uv run --locked --group dev lint-imports
