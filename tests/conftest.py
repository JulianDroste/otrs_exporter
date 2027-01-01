"""Shared pytest configuration."""

import pytest
import structlog


@pytest.fixture(autouse=True)
def _discard_logs() -> None:
    """Discard structlog output so test results stay readable."""
    structlog.configure(logger_factory=structlog.ReturnLoggerFactory())
