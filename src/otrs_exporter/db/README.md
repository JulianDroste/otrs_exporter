# Database metrics

Here we handle all metrics that are easier accessible via the database.

This package currently only contains the query scaffolding — no database backed metrics are exported
yet. All metrics served today come from the OTRS CLI and its log files (see
[`../otrs/README.md`](../otrs/README.md)). The first planned consumers are ticket and queue
statistics, which would replace a Telegraf / InfluxDB pipeline.

## `api.py`

A thin, typed layer on top of [SQLModel](https://sqlmodel.tiangolo.com/) and SQLAlchemy Core. Tables
are reflected lazily and cached per process, so no schema has to be maintained by hand and no
connection is opened at import time.

| Function | Description |
| --- | --- |
| `get_engine()` | Returns the cached SQLModel engine for the OTRS MySQL database, built from the `OTRS_EXP_DB_*` settings. Raises `DatabaseNotConfiguredError` if no password is configured. |
| `session_scope()` | Context manager yielding a `Session`; commits when the block exits successfully. |
| `select_where(table_name, **filters)` | Reads all rows matching the keyword filters (combined with `AND`), returned as a list of column-name → value dicts. Without filters the whole table is returned. |
| `delete_where(table_name, **filters)` | Same filtering as `select_where`, but returns the rows it deleted. |
| `get_db_columns(table_name)` | Column names of the table as reported by the database. |

### Usage

```python
from otrs_exporter.db import api

tickets = api.select_where("ticket", queue_id=1)
state_ids = {row["id"] for row in tickets}
```

### Behaviour worth knowing

- **No string built SQL.** Filter keys are validated against the reflected table columns (an unknown
  column raises `ValueError`) and values are passed as bound parameters, so filter input can never
  change the query structure.
- **Errors are logged, not raised.** `select_where` / `delete_where` catch `SQLAlchemyError`, log it
  through structlog and return an empty list, so a broken query does not fail a whole scrape.
- **Lazy connections.** Nothing connects until `get_engine()` is first called, which keeps the
  exporter importable and startable on hosts without database access. `pool_pre_ping` makes the
  engine transparently reconnect after the MySQL server dropped idle connections.
- **Password check.** `OTRS_EXP_DB_PW` is read through the pydantic `Settings` model and kept as a
  `SecretStr`. When it is missing or empty, `get_engine()` logs an error and raises
  `DatabaseNotConfiguredError`.
- **Driver.** The engine uses the `mysql+mysqlconnector` SQLAlchemy dialect, i.e. the
  `mysql-connector-python` dependency.

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `OTRS_EXP_DB_HOST` | `127.0.0.1` | MySQL host |
| `OTRS_EXP_DB_NAME` | `otrs` | Database name |
| `OTRS_EXP_DB_USER` | `otrs` | Database user |
| `OTRS_EXP_DB_PW` | _unset_ | Database password; required for any query |

## Adding a database metric

1. Define the tables you need, either as `SQLModel` table models or by reusing the reflected tables
   from `api._reflect_table()`.
2. Add a typed getter next to the existing helpers, e.g. `count_tickets(queue_id: int) -> int`, and
   query it inside `session_scope()`.
3. Expose it through a `_metric_*()` method on `OtrsConnector` in `../otrs/collector.py`, exactly
   like the CLI based metrics, and cover it with a unit test.
