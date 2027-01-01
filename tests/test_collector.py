"""Tests for the OTRS metric collection helpers."""

from pathlib import Path

import pytest
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.parser import text_string_to_metric_families

from otrs_exporter.otrs import collector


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


def test_db_status(fake_otrs_cli: dict[str, str]) -> None:
    """A successful connection check is reported as 1."""
    assert collector.get_db_status() == 1


def test_db_status_without_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed connection check is reported as 0."""
    monkeypatch.setattr(collector, "call_otrs_cli", lambda *_: "Connection failed.")

    assert collector.get_db_status() == 0


def test_mail_queue_empty(fake_otrs_cli: dict[str, str]) -> None:
    """An empty mail queue is reported as 1."""
    assert collector.get_mail_queue_empty() == 1


def test_additional_db_stats(fake_otrs_cli: dict[str, str]) -> None:
    """Additional DB stats are parsed into numeric and textual values."""
    stats = collector.get_additional_db_stats()

    assert stats["database_size"].numeric == 8 * 1024 * 1024
    assert stats["charset"] == collector.DbStat(value="utf8", status="Info", numeric=None)


def test_elastic_index_states(fake_otrs_cli: dict[str, str]) -> None:
    """Index document counts are exposed as integers with snake_cased keys."""
    assert collector.get_elastic_index_states() == {"ticket_indexed": 8, "ticket_avail": 10}


def test_elastic_overall_cluster_status(fake_otrs_cli: dict[str, str]) -> None:
    """The cluster status is mapped onto the traffic light state set."""
    assert collector.get_elastic_overall_cluster_status() == {"Green": True, "Yellow": False, "Red": False}


def test_elastic_overall_nodes_status(fake_otrs_cli: dict[str, str]) -> None:
    """A cluster with only on-line nodes is fully healthy."""
    assert collector.get_elastic_overall_nodes_status() == 1.0


def test_elastic_all_nodes_states(fake_otrs_cli: dict[str, str]) -> None:
    """Node names are mapped to their reported state."""
    assert collector.get_elastic_all_nodes_states() == {"node1": "On-line"}


def test_failing_and_successful_crons(fake_otrs_cli: dict[str, str]) -> None:
    """Cron jobs are classified by their result column."""
    assert collector.get_failing_crons() == {"GenericTask": "0"}
    assert collector.get_successful_crons() == {"SchedulerTaskWorker": "1"}


def test_job_success_rate(fake_otrs_cli: dict[str, str]) -> None:
    """Half of the reported jobs succeeded."""
    assert collector.get_job_success_rate() == 0.5


def test_job_success_rate_without_jobs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without any reported job the daemon is considered healthy."""
    monkeypatch.setattr(collector, "call_otrs_cli", lambda *_: "")

    assert collector.get_job_success_rate() == 1.0


def test_config_valid(fake_otrs_cli: dict[str, str]) -> None:
    """A valid OTRS configuration is reported as 1."""
    assert collector.is_config_valid() == 1


def test_mail_fetcher_errors() -> None:
    """Only lines matching a known mail problem are counted."""
    lines = ["Got no email for ticket 1", "All good", "PostMaster failed"]

    assert collector.get_mail_fetcher_errors(lines) == 2


def test_connector_setup_does_not_touch_log_files(isolated_settings: Path, tmp_path: Path) -> None:
    """Creating the collector must not read the offset or the log file."""
    (tmp_path / "logfile.offset").write_text("1 2\n", encoding="utf-8")
    isolated_settings.unlink()

    connector = collector.OtrsConnector()

    assert list(connector.describe()) == []


def test_collect_serializes_all_metrics(
    fake_otrs_cli: dict[str, str],
    isolated_settings: Path,
    tmp_path: Path,
) -> None:
    """A full scrape exposes all metrics in Prometheus exposition format."""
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
    assert samples[("otrs_mail_error", ())] == 3.0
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
    assert (tmp_path / "logfile.offset").exists()
