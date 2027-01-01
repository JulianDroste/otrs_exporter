"""Tests for the database access helpers."""

from collections.abc import Generator

import pytest
from sqlalchemy import Column, Integer, MetaData, Table

from otrs_exporter.db import api


@pytest.fixture(autouse=True)
def _clear_engine_cache() -> Generator[None]:
    """Drop the cached engine before and after each test."""
    api.get_engine.cache_clear()
    yield
    api.get_engine.cache_clear()


def test_engine_requires_password(monkeypatch: pytest.MonkeyPatch) -> None:
    """Querying the database without a password fails loudly."""
    monkeypatch.setattr(api.settings, "db_pw", None)

    with pytest.raises(api.DatabaseNotConfiguredError):
        api.get_engine()


def test_where_clauses_accept_known_columns() -> None:
    """Known columns are translated into equality conditions."""
    table = Table("ticket", MetaData(), Column("id", Integer))

    assert len(api._where_clauses(table, {"id": 42})) == 1


def test_where_clauses_reject_unknown_columns() -> None:
    """Unknown columns are rejected instead of being interpolated into SQL."""
    table = Table("ticket", MetaData(), Column("id", Integer))

    with pytest.raises(ValueError, match="has no column"):
        api._where_clauses(table, {"id; DROP TABLE ticket": 42})
