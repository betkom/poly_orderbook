# Bookrec

A local-first Polymarket order book recorder, S3 archive, and visual replay explorer.

Implementation is organized around a **functional core**: the book reducer takes a previous
state and recorded events and returns a new state. Network, clock, SQLite, and AWS operations
stay at the application boundaries. The recorder and replay engine share the same reducer,
so there is only one definition of how a market update changes a book.

Development: `uv sync --group dev`, then `uv run pytest`, `uv run ruff check .`, and
`uv run mypy`. Python 3.12 is selected by `.python-version`.
