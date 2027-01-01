"""Database access helpers for the OTRS database, backed by SQLModel sessions."""

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from functools import cache
from typing import Any

import structlog
from sqlalchemy import MetaData, Table
from sqlalchemy import delete as sql_delete
from sqlalchemy import inspect as sql_inspect
from sqlalchemy import select as sql_select
from sqlalchemy.engine import URL, Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlmodel import Session, create_engine

from otrs_exporter.settings import settings

LOG = structlog.get_logger(__name__)


class DatabaseNotConfiguredError(RuntimeError):
    """Raised when the database is queried without a configured password."""


@cache
def get_engine() -> Engine:
    """Return the lazily created engine for the OTRS database.

    Returns:
        The SQLModel engine connected to the configured MySQL database.

    Raises:
        DatabaseNotConfiguredError: If no database password is configured.
    """
    password = settings.db_password
    if password is None:
        msg = "No password for database provided in OTRS_EXP_DB_PW! Skipping DB connection!"
        LOG.error(msg)
        raise DatabaseNotConfiguredError(msg)
    url = URL.create(
        drivername="mysql+mysqlconnector",
        username=settings.db_user,
        password=password,
        host=settings.db_host,
        database=settings.db_name,
    )
    return create_engine(url, pool_pre_ping=True)


@contextmanager
def session_scope() -> Generator[Session]:
    """Open a SQLModel session, committing when the block finishes successfully.

    Yields:
        The session to query the OTRS database with.
    """
    with Session(get_engine()) as session:
        yield session
        session.commit()


@cache
def _reflect_table(table_name: str) -> Table:
    """Reflect a table from the OTRS database so queries can be built with bound parameters.

    Args:
        table_name: Name of the table to reflect.

    Returns:
        The reflected table definition.
    """
    return Table(table_name, MetaData(), autoload_with=get_engine())


def _where_clauses(table: Table, filters: Mapping[str, object]) -> list[Any]:
    """Translate keyword filters into SQLAlchemy conjunctions.

    Args:
        table: Table the filters are applied to.
        filters: Mapping of column names to the value they must equal.

    Returns:
        The conditions to combine into a `WHERE` clause.

    Raises:
        ValueError: If a filter references a column that does not exist on the table.
    """
    clauses: list[Any] = []
    for column_name, value in filters.items():
        if column_name not in table.c:
            msg = f"Table {table.name} has no column {column_name}."
            raise ValueError(msg)
        clauses.append(table.c[column_name] == value)
    return clauses


def select_where(table_name: str, **filters: object) -> list[dict[str, Any]]:
    """Read all rows of `table_name` that match the given filters.

    If no filters are specified, the entire table is returned (often a good idea, as Python is
    probably faster than the database, plus SQL is a pain to write more complex functions with).

    Args:
        table_name: Table on which the query should be executed.
        **filters: Column names and the values they must equal, combined with `AND`.

    Returns:
        List of `dict`s, where each `dict` represents a row from the table. Keys are column names.
    """
    table = _reflect_table(table_name)
    statement = sql_select(table).where(*_where_clauses(table, filters))
    try:
        with session_scope() as session:
            return [dict(row) for row in session.connection().execute(statement).mappings()]
    except SQLAlchemyError:
        LOG.exception("Select failed", table=table_name)
        return []


def delete_where(table_name: str, **filters: object) -> list[dict[str, Any]]:
    """Delete all rows of `table_name` that match the given filters.

    Works like `select_where`, but removes the matching records instead of only returning them.

    Args:
        table_name: Table on which the query should be executed.
        **filters: Column names and the values they must equal, combined with `AND`.

    Returns:
        List of `dict`s, where each `dict` represents a deleted row from the table. Keys are
        column names.
    """
    table = _reflect_table(table_name)
    conditions = _where_clauses(table, filters)
    try:
        with session_scope() as session:
            statement = sql_select(table).where(*conditions)
            deleted = [dict(row) for row in session.connection().execute(statement).mappings()]
            session.connection().execute(sql_delete(table).where(*conditions))
            return deleted
    except SQLAlchemyError:
        LOG.exception("Delete failed", table=table_name)
        return []


def get_db_columns(table_name: str) -> list[str]:
    """Look up the column names of a table in the OTRS database.

    Args:
        table_name: Name of the table to inspect.

    Returns:
        The column names in the order the database reports them.
    """
    inspector = sql_inspect(get_engine())
    return [column["name"] for column in inspector.get_columns(table_name)]
