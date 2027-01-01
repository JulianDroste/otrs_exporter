"""Shared pytest configuration and fixtures."""

from pathlib import Path

import pytest
import structlog

from otrs_exporter.otrs import collector
from otrs_exporter.settings import settings as exporter_settings

_FIXTURES_DIR = Path(__file__).parent / "fixtures"
_CONSOLE_FIXTURES: dict[str, str] = {
    "Maint::Database::Check": "database_check.txt",
    "Maint::Email::MailQueue": "mail_queue.txt",
    "Maint::DocumentSearch::Check": "document_search_check.txt",
    "Maint::DocumentSearch::IndexManagement": "index_management.txt",
    "Maint::Daemon::Summary": "daemon_summary.txt",
    "Admin::Config::ListInvalid": "config_list_invalid.txt",
}
_LOG_FIXTURE = _FIXTURES_DIR / "logs" / "scheduler_task_worker_err.log"


@pytest.fixture(autouse=True)
def _discard_logs() -> None:
    """Discard structlog output so test results stay readable."""
    structlog.configure(logger_factory=structlog.ReturnLoggerFactory())


@pytest.fixture(scope="session")
def canned_console_output() -> dict[str, str]:
    """Return the canned OTRS console output per console command."""
    return {
        command: (_FIXTURES_DIR / "otrs_console" / filename).read_text(encoding="utf-8")
        for command, filename in _CONSOLE_FIXTURES.items()
    }


@pytest.fixture
def fake_otrs_cli(monkeypatch: pytest.MonkeyPatch, canned_console_output: dict[str, str]) -> dict[str, str]:
    """Serve the canned console output instead of running the OTRS console binary."""
    monkeypatch.setattr(collector, "call_otrs_cli", lambda command, *_: canned_console_output.get(command, ""))
    return canned_console_output


@pytest.fixture
def log_file(tmp_path: Path) -> Path:
    """Return a writable copy of the canned scheduler worker log."""
    target = tmp_path / _LOG_FIXTURE.name
    target.write_text(_LOG_FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    return target


@pytest.fixture
def isolated_settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, log_file: Path) -> Path:
    """Point the exporter settings at the temporary log file and its offset file."""
    monkeypatch.setattr(exporter_settings, "logwatch", log_file)
    monkeypatch.setattr(exporter_settings, "log_offset", tmp_path / "logfile.offset")
    return log_file
