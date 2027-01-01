"""Process wide logging setup, backed by structlog."""

import logging
import sys

import structlog


def configure_logging(*, debug: bool = False) -> None:
    """Configure structlog to emit human readable log lines to stdout.

    Args:
        debug: Whether to log at ``DEBUG`` level instead of ``INFO``.
    """
    level = logging.DEBUG if debug else logging.INFO
    logging.basicConfig(level=level, format="%(message)s", stream=sys.stdout, force=True)
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.dev.ConsoleRenderer(colors=False),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        cache_logger_on_first_use=False,
    )
