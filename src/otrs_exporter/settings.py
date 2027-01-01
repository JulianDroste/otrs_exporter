"""Configuration of the OTRS Prometheus exporter.

Every setting can be overridden through an ``OTRS_EXP_*`` environment variable, most of which are
named after the field they populate.
"""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Self

from pydantic import BaseModel, Field, SecretStr, field_validator

DEFAULT_OTRS_CONSOLE = Path("/opt/otrs/bin/otrs.Console.pl")
DEFAULT_LOG_PATH = Path("/opt/otrs/var/log/Daemon/SchedulerTaskWorkerERR.log")
# The offset lives on tmpfs so it survives neither reboot nor log rotation, which is what we want.
DEFAULT_LOG_OFFSET = Path("/dev/shm/logfile.offset")  # noqa: S108

_ENV_PREFIX = "OTRS_EXP_"
# Settings whose environment variable does not follow the OTRS_EXP_<FIELD_NAME> pattern.
_ENV_OVERRIDES: dict[str, str] = {
    "logwatch": "OTRS_EXP_LOG_PATH",
}


class Settings(BaseModel):
    """Runtime configuration of the exporter, parsed and validated from the environment."""

    port: int = Field(default=9875, ge=1, le=65535)
    # Exporters are scraped over the network, binding all interfaces is intentional.
    ip: str = "0.0.0.0"  # noqa: S104
    debug: bool = True
    db_user: str = "otrs"
    db_pw: SecretStr | None = None
    db_name: str = "otrs"
    db_host: str = "127.0.0.1"
    logwatch: Path = DEFAULT_LOG_PATH
    log_offset: Path = DEFAULT_LOG_OFFSET
    otrs_console: Path = DEFAULT_OTRS_CONSOLE

    @field_validator("db_pw", mode="before")
    @classmethod
    def _empty_password_is_unset(cls, value: object) -> object:
        """Treat an empty password environment variable as "no password configured"."""
        if value is None or value == "":
            return None
        return value

    @property
    def db_password(self) -> str | None:
        """Return the database password in plain text, or ``None`` if none is configured."""
        return self.db_pw.get_secret_value() if self.db_pw is not None else None

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Self:
        """Build the settings from environment variables.

        Args:
            env: Environment to read from. Defaults to ``os.environ``.

        Returns:
            The validated settings.
        """
        source = os.environ if env is None else env
        values: dict[str, str] = {}
        for field_name in cls.model_fields:
            env_name = _ENV_OVERRIDES.get(field_name, _ENV_PREFIX + field_name.upper())
            raw_value = source.get(env_name)
            if raw_value is not None:
                values[field_name] = raw_value
        return cls.model_validate(values)


settings = Settings.from_env()
