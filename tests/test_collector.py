"""Tests for the OTRS metric collection helpers."""

import pytest
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.parser import text_string_to_metric_families

from otrs_exporter.otrs import collector

_CLI_OUTPUTS: dict[str, str] = {
    "Maint::Database::Check": ("Connection successful.\nDatabase Size: 8 MB (OK)\nCharset: utf8 (Info)\n"),
    "Maint::Email::MailQueue": "Mail queue is empty.",
    "Maint::DocumentSearch::Check": (
        "  | Node   | node1   |\n  | Status | On-line |\n  | Status | Green   |\nConnection successful.\n"
    ),
    "Maint::DocumentSearch::IndexManagement": "  | Ticket | 10 | 8 |\n",
    "Maint::Daemon::Summary": (
        "| SchedulerTaskWorker | 2024-01-01 10:00:00 | Success |\n| GenericTask | 2024-01-01 10:00:00 | Fail |\n"
    ),
    "Admin::Config::ListInvalid": "All settings are valid.",
}


def _fake_cli(cli_endpoint: str, *args: str) -> str:
    """Return canned OTRS console output for the given command.

    Args:
        cli_endpoint: The OTRS console command being called.
        *args: Additional CLI arguments, ignored.

    Returns:
        The canned output for the command.
    """
    return _CLI_OUTPUTS.get(cli_endpoint, "")


def test_parse_db_stat_with_unit() -> None:
    """Values with a unit are converted to bytes."""
    stat = collector.parse_db_stat("8 MB (OK)")

    assert stat.value == "8 MB"
    assert stat.status == "OK"
    assert stat.numeric == 8 * 1024 * 1024


def test_parse_db_stat_without_unit() -> None:
    """Plain numeric values are kept as numbers."""
    stat = collector.parse_db_stat("42 (OK)")

    assert stat.numeric == 42.0


def test_parse_db_stat_textual() -> None:
    """Non numeric values are reported as text only."""
    stat = collector.parse_db_stat("Connection successful (OK)")

    assert stat.value == "Connection successful"
    assert stat.status == "OK"
    assert stat.numeric is None


def test_db_status(monkeypatch: pytest.MonkeyPatch) -> None:
    """A successful connection check is reported as 1."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    assert collector.get_db_status() == 1


def test_db_status_without_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed connection check is reported as 0."""
    monkeypatch.setattr(collector, "call_otrs_cli", lambda *_: "Connection failed.")

    assert collector.get_db_status() == 0


def test_mail_queue_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    """An empty mail queue is reported as 1."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    assert collector.get_mail_queue_empty() == 1


def test_additional_db_stats(monkeypatch: pytest.MonkeyPatch) -> None:
    """Additional DB stats are parsed into numeric and textual values."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)
    stats = collector.get_additional_db_stats()

    assert stats["database_size"].numeric == 8 * 1024 * 1024
    assert stats["charset"] == collector.DbStat(value="utf8", status="Info", numeric=None)


def test_elastic_index_states(monkeypatch: pytest.MonkeyPatch) -> None:
    """Index document counts are exposed as integers with snake_cased keys."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    assert collector.get_elastic_index_states() == {"ticket_indexed": 8, "ticket_avail": 10}


def test_elastic_overall_cluster_status(monkeypatch: pytest.MonkeyPatch) -> None:
    """The cluster status is mapped onto the traffic light state set."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    assert collector.get_elastic_overall_cluster_status() == {"Green": True, "Yellow": False, "Red": False}


def test_elastic_overall_nodes_status(monkeypatch: pytest.MonkeyPatch) -> None:
    """A cluster with only on-line nodes is fully healthy."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    assert collector.get_elastic_overall_nodes_status() == 1.0


def test_elastic_all_nodes_states(monkeypatch: pytest.MonkeyPatch) -> None:
    """Node names are mapped to their reported state."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    assert collector.get_elastic_all_nodes_states() == {"node1": "On-line"}


def test_failing_and_successful_crons(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cron jobs are classified by their result column."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    assert collector.get_failing_crons() == {"GenericTask": "0"}
    assert collector.get_successful_crons() == {"SchedulerTaskWorker": "1"}


def test_job_success_rate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Half of the reported jobs succeeded."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    assert collector.get_job_success_rate() == 0.5


def test_job_success_rate_without_jobs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without any reported job the daemon is considered healthy."""
    monkeypatch.setattr(collector, "call_otrs_cli", lambda *_: "")

    assert collector.get_job_success_rate() == 1.0


def test_config_valid(monkeypatch: pytest.MonkeyPatch) -> None:
    """A valid OTRS configuration is reported as 1."""
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    assert collector.is_config_valid() == 1


def test_mail_fetcher_errors() -> None:
    """Only lines matching a known mail problem are counted."""
    lines = ["Got no email for ticket 1", "All good", "PostMaster failed"]

    assert collector.get_mail_fetcher_errors(lines) == 2


def test_collect_serializes_all_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    """The collector exposes its metrics in Prometheus exposition format."""
    monkeypatch.setattr(collector, "Pygtail", lambda *_, **__: iter(()))
    monkeypatch.setattr(collector, "call_otrs_cli", _fake_cli)

    registry = CollectorRegistry(auto_describe=True)
    registry.register(collector.OtrsConnector())
    exposition = generate_latest(registry).decode("utf-8")
    samples = {
        (sample.name, tuple(sorted(sample.labels.items()))): sample.value
        for family in text_string_to_metric_families(exposition)
        for sample in family.samples
    }

    assert samples[("otrs_db_status_ok", ())] == 1.0
    assert samples[("otrs_mail_queue_empty", ())] == 1.0
    assert samples[("otrs_config_valid", ())] == 1.0
    assert samples[("otrs_daemon_summary", ())] == 0.5
    assert samples[("otrs_mail_error", ())] == 0.0
    assert samples[("otrs_additional_db_stats_database_size", ())] == 8 * 1024 * 1024
    assert samples[("otrs_daemon_cron_jobs_info", (("GenericTask", "0"),))] == 1.0
    assert samples[("otrs_additional_db_stats_charset_info", (("status", "Info"), ("value", "utf8")))] == 1.0
    assert samples[("otrs_elastic_status_ok", ())] == 1.0
    assert samples[("otrs_elastic_cluster_status", (("otrs_elastic_cluster_status", "Green"),))] == 1.0
    assert samples[("otrs_elastic_cluster_status", (("otrs_elastic_cluster_status", "Red"),))] == 0.0
    assert samples[("otrs_elastic_node_status", ())] == 1.0
    assert samples[("otrs_elastic_failed_nodes_info", (("node1", "On-line"),))] == 1.0
    assert samples[("otrs_elastic_index_states_ticket_indexed", ())] == 8.0
    assert samples[("otrs_elastic_index_states_ticket_avail", ())] == 10.0
    assert samples[("otrs_elastic_index_ticket_percentage", ())] == 0.8
