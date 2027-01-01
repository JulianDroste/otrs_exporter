"""Tests for the environment based settings."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from otrs_exporter.settings import Settings


def test_defaults() -> None:
    """An empty environment falls back to the documented defaults."""
    settings = Settings.from_env({})

    assert settings.port == 9875
    assert settings.ip == "0.0.0.0"
    assert settings.debug is True
    assert settings.db_user == "otrs"
    assert settings.db_password is None
    assert settings.db_name == "otrs"
    assert settings.db_host == "127.0.0.1"
    assert settings.logwatch == Path("/opt/otrs/var/log/Daemon/SchedulerTaskWorkerERR.log")


def test_environment_overrides() -> None:
    """Every setting can be provided through its OTRS_EXP_* variable."""
    settings = Settings.from_env(
        {
            "OTRS_EXP_PORT": "8080",
            "OTRS_EXP_IP": "127.0.0.1",
            "OTRS_EXP_DEBUG": "false",
            "OTRS_EXP_DB_USER": "reader",
            "OTRS_EXP_DB_PW": "secret",
            "OTRS_EXP_DB_NAME": "otrs_test",
            "OTRS_EXP_DB_HOST": "db",
            "OTRS_EXP_LOG_PATH": "/tmp/otrs.log",
            "OTRS_EXP_LOG_OFFSET": "/tmp/otrs.offset",
            "OTRS_EXP_OTRS_CONSOLE": "/usr/bin/otrs.Console.pl",
        }
    )

    assert settings.port == 8080
    assert settings.ip == "127.0.0.1"
    assert settings.debug is False
    assert settings.db_user == "reader"
    assert settings.db_password == "secret"
    assert settings.db_name == "otrs_test"
    assert settings.db_host == "db"
    assert settings.logwatch == Path("/tmp/otrs.log")
    assert settings.log_offset == Path("/tmp/otrs.offset")
    assert settings.otrs_console == Path("/usr/bin/otrs.Console.pl")


def test_password_is_not_exposed_by_repr() -> None:
    """The database password stays hidden when settings are rendered."""
    settings = Settings.from_env({"OTRS_EXP_DB_PW": "secret"})

    assert "secret" not in repr(settings)


@pytest.mark.parametrize("raw_password", ["", None])
def test_empty_password_is_treated_as_unset(raw_password: str | None) -> None:
    """An empty password variable means "no password configured"."""
    settings = Settings.from_env({"OTRS_EXP_DB_PW": raw_password} if raw_password is not None else {})

    assert settings.db_password is None


def test_invalid_port_is_rejected() -> None:
    """Out of range ports fail validation instead of binding to nonsense."""
    with pytest.raises(ValidationError):
        Settings.from_env({"OTRS_EXP_PORT": "70000"})
