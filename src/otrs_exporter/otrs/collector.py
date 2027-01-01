"""Metrics gathered from OTRS via its console CLI and its log files."""

import re
import subprocess
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import structlog
from prometheus_client.core import (
    GaugeMetricFamily,
    InfoMetricFamily,
    Metric,
    StateSetMetricFamily,
)
from pygtail import Pygtail

from otrs_exporter.settings import settings

LOG = structlog.get_logger(__name__)

# How long cached OTRS CLI results are reused, to keep scrapes cheap.
_CACHE_TTL = timedelta(minutes=15)

_CLUSTER_STATES = ("Green", "Yellow", "Red")
_MAIL_ERROR_PATTERNS = (
    "Got no email",
    "S/MIME",
    "Could not re-process email",
    "PostMaster",
)
_UNIT_FACTORS: dict[str, float] = {
    "B": 1.0,
    "KB": 1024.0,
    "MB": 1024.0**2,
    "GB": 1024.0**3,
    "TB": 1024.0**4,
}


@dataclass(frozen=True)
class DbStat:
    """A single statistic reported by the OTRS database check."""

    value: str
    status: str
    numeric: float | None


def call_otrs_cli(cli_endpoint: str, *args: str) -> str:
    """Run an OTRS console command and return its standard output.

    Args:
        cli_endpoint: The OTRS console command to run, e.g. ``Maint::Database::Check``.
        *args: Additional arguments passed to the OTRS console command.

    Returns:
        The decoded standard output of the command.
    """
    completed = subprocess.run(  # noqa: S603
        [str(settings.otrs_console), cli_endpoint, *args],
        stdout=subprocess.PIPE,
        check=False,
    )
    return completed.stdout.decode("utf-8")


class OtrsConnector:
    """Prometheus custom collector exposing OTRS application metrics."""

    def __init__(self) -> None:
        """Set up the metric caches and the log file tail."""
        self._last_db_check_performed: datetime | None = None
        self._last_db_ok_check_performed: datetime | None = None
        self._last_mail_error_occurred: datetime | None = None
        self._db_stats_cache: dict[str, DbStat] = {}
        self._db_ok_cache: int = 0
        self._mail_fetcher_errors: int = 0
        self._log_tail: Pygtail | None = None

    def describe(self) -> Iterator[Metric]:
        """Yield no metric descriptions.

        Metric names are dynamic (they depend on the OTRS indices and database checks), so they
        cannot be described ahead of collection. Leaving this empty keeps registration cheap and
        avoids querying OTRS while the exporter starts up.
        """
        return iter(())

    def collect(self) -> Iterator[Metric]:
        """Yield all metrics exposed by this collector."""
        yield self._metric_mail_error_count()
        yield self._metric_mail_queue_empty()
        yield self._metric_failing_crons()
        yield self._metric_config_valid()
        yield self._metric_db_status_ok()
        yield from self._metric_db_additional_stats()
        yield self._metric_daemon_summary()
        yield self._metric_elastic_status_ok()
        yield self._metric_elastic_cluster_status()
        yield self._metric_elastic_all_nodes_status()
        yield self._metric_elastic_overall_node_status()
        yield from self._metric_elastic_index_states()

    def _new_log_lines(self) -> Iterator[str]:
        """Return the log lines written since the last scrape.

        The log tail is created on first use so that importing or starting the exporter does not
        touch the log file or its offset file.

        Returns:
            The new log lines.
        """
        if self._log_tail is None:
            self._log_tail = Pygtail(str(settings.logwatch), offset_file=str(settings.log_offset))
        return iter(self._log_tail)

    def _metric_mail_error_count(self) -> GaugeMetricFamily:
        metric = GaugeMetricFamily(
            "otrs_mail_error",
            "Determine via OTRS logs whether there are issues with E-Mail",
        )
        LOG.debug("Added mail error count metric")
        now = datetime.now(tz=UTC)
        new_errors = get_mail_fetcher_errors(self._new_log_lines())
        within_window = self._last_mail_error_occurred is not None and now - self._last_mail_error_occurred < _CACHE_TTL
        if within_window:
            self._mail_fetcher_errors += new_errors
        else:
            self._mail_fetcher_errors = new_errors
        if new_errors > 0:
            self._last_mail_error_occurred = now
        metric.add_metric([], self._mail_fetcher_errors)
        return metric

    def _metric_config_valid(self) -> GaugeMetricFamily:
        metric = GaugeMetricFamily("otrs_config_valid", "Return 1 if OTRS config is valid and 0 if not")
        LOG.debug("Added OTRS valid config metric")
        metric.add_metric([], is_config_valid())
        return metric

    def _metric_daemon_summary(self) -> GaugeMetricFamily:
        metric = GaugeMetricFamily(
            "otrs_daemon_summary",
            "The OTRS Daemon Success Rate - How many tasks monitored in the Daemon command fail.",
        )
        LOG.debug("Added OTRS daemon success rate metric")
        metric.add_metric([], get_job_success_rate())
        return metric

    def _metric_failing_crons(self) -> InfoMetricFamily:
        metric = InfoMetricFamily("otrs_daemon_cron_jobs", "List all failing OTRS Daemon Cron Jobs")
        LOG.debug("Added failing cron job metric")
        metric.add_metric([], get_failing_crons())
        return metric

    def _metric_db_status_ok(self) -> GaugeMetricFamily:
        metric = GaugeMetricFamily("otrs_db_status_ok", "Return 1 if connection successful and 0 if not")
        LOG.debug("Added Db status ok metric")
        now = datetime.now(tz=UTC)
        if self._last_db_ok_check_performed is None or now - self._last_db_ok_check_performed > _CACHE_TTL:
            self._db_ok_cache = get_db_status()
            self._last_db_ok_check_performed = now
        metric.add_metric([], self._db_ok_cache)
        return metric

    def _metric_db_additional_stats(self) -> Iterator[Metric]:
        LOG.debug("Added additional db stats metric")
        now = datetime.now(tz=UTC)
        if self._last_db_check_performed is None or now - self._last_db_check_performed > _CACHE_TTL:
            self._db_stats_cache = get_additional_db_stats()
            self._last_db_check_performed = now
        for name, stat in self._db_stats_cache.items():
            metric_name = f"otrs_additional_db_stats_{name}"
            documentation = f"OTRS database check statistic {name} ({stat.status or 'unknown'} status)"
            if stat.numeric is not None:
                gauge = GaugeMetricFamily(metric_name, documentation)
                gauge.add_metric([], stat.numeric)
                yield gauge
            else:
                info = InfoMetricFamily(metric_name, documentation)
                info.add_metric([], {"value": stat.value, "status": stat.status})
                yield info

    def _metric_elastic_status_ok(self) -> GaugeMetricFamily:
        metric = GaugeMetricFamily("otrs_elastic_status_ok", "Return 1 if elastic status is ok, 0 if not")
        LOG.debug("Added elastic status ok metric")
        metric.add_metric([], get_elastic_status())
        return metric

    def _metric_elastic_cluster_status(self) -> StateSetMetricFamily:
        metric = StateSetMetricFamily(
            "otrs_elastic_cluster_status",
            "Return the cluster health with the traffic light schema used by ElasticSearch",
        )
        LOG.debug("Added elastic cluster status metric")
        metric.add_metric([], get_elastic_overall_cluster_status())
        return metric

    def _metric_elastic_overall_node_status(self) -> GaugeMetricFamily:
        metric = GaugeMetricFamily(
            "otrs_elastic_node_status",
            "Return the overall node health with the traffic light schema used by ElasticSearch",
        )
        LOG.debug("Added elastic node status metric")
        metric.add_metric([], get_elastic_overall_nodes_status())
        return metric

    def _metric_elastic_all_nodes_status(self) -> InfoMetricFamily:
        metric = InfoMetricFamily(
            "otrs_elastic_failed_nodes",
            "Return the granular node health with the traffic light schema used by ElasticSearch",
        )
        LOG.debug("Added elastic node status metric")
        metric.add_metric([], get_elastic_all_nodes_states())
        return metric

    def _metric_elastic_index_states(self) -> Iterator[Metric]:
        LOG.debug("Added elastic index status metric")
        indices = get_elastic_index_states()
        for key, value in indices.items():
            metric = GaugeMetricFamily(f"otrs_elastic_index_states_{key}", f"Document count of Elastic index state {key}")
            metric.add_metric([], float(value))
            yield metric
        for key, available in indices.items():
            if not key.endswith("_avail"):
                continue
            index = key.removesuffix("_avail")
            indexed = indices.get(f"{index}_indexed", 0)
            percentage = float(indexed) / float(available) if available else 1.0
            metric = GaugeMetricFamily(f"otrs_elastic_index_{index}_percentage", f"Indexing percentage of Elastic index {index}")
            metric.add_metric([], percentage)
            yield metric

    def _metric_mail_queue_empty(self) -> GaugeMetricFamily:
        metric = GaugeMetricFamily("otrs_mail_queue_empty", "Return 1 if mail queue empty, 0 if not")
        LOG.debug("Added mail queue empty metric")
        metric.add_metric([], get_mail_queue_empty())
        return metric


def get_mail_queue_empty() -> int:
    """Determine if mail queue is empty, for mail issue diagnosis.

    Returns:
        Empty (1), Non-Empty (0).
    """
    otrs_cli_out = call_otrs_cli("Maint::Email::MailQueue", "--list")
    return 1 if "Mail queue is empty." in otrs_cli_out else 0


def get_elastic_index_states() -> dict[str, int]:
    """Parse the document indexing status for all OTRS Elastic Search Indices.

    Returns:
        Indices _avail and _indexed document count per index.
    """
    otrs_cli_out = call_otrs_cli("Maint::DocumentSearch::IndexManagement", "--index-status", "all")
    indices: list[tuple[str, str, str]] = re.compile(r"^\s+\|\s+(\w+)\s+\|\s+(\d+)\s+\|\s+(\d+)\s+\|.*$", re.MULTILINE).findall(
        otrs_cli_out
    )
    states: dict[str, int] = {}
    for raw_index, available, indexed in indices:
        index = re.sub(r"(?<!^)(?=[A-Z])", "_", raw_index).lower()
        states[f"{index}_indexed"] = int(indexed)
        states[f"{index}_avail"] = int(available)
    return states


def get_elastic_all_nodes_states() -> dict[str, str]:
    """List all individual node states in the Elastic Search Traffic Light Pattern.

    Returns:
        Mapping from node name to state.
    """
    otrs_cli_out = call_otrs_cli("Maint::DocumentSearch::Check")
    nodes: list[str] = re.compile(r"^\s+\|\s+Node\s+\|\s+(\w+)\s+\|$", re.MULTILINE).findall(otrs_cli_out)
    states: list[str] = re.compile(r"^\s+\|\s+Status\s+\|\s+(\w+\W\w+)\s+\|$", re.MULTILINE).findall(otrs_cli_out)
    return dict(zip(nodes, states, strict=False))


def get_elastic_overall_nodes_status() -> float:
    """Determine a general status from looking at all nodes individually.

    "On-line" is good / expected, everything else might lead to errors.

    Returns:
        1 for a fully healthy cluster, 0.5 for a partially degraded one and 0 if no node is on-line.
    """
    otrs_cli_out = call_otrs_cli("Maint::DocumentSearch::Check")
    states: list[str] = re.compile(r"^\s+\|\s+Status\s+\|\s+(\w+\W\w+)\s+\|$", re.MULTILINE).findall(otrs_cli_out)
    unique_status = set(states)
    if "On-line" not in unique_status:
        return 0.0
    # If one node goes bad, the overall node state should turn bad
    if len(unique_status) > 1:
        return 0.5
    return 1.0


def get_elastic_overall_cluster_status() -> dict[str, bool]:
    """Retrieve the overall Elastic Cluster Status from OTRS.

    Returns:
        Mapping of the traffic light states to whether they are the current cluster state.
    """
    otrs_cli_out = call_otrs_cli("Maint::DocumentSearch::Check")
    matching: list[str] = re.compile(r"^\s+\|\s+Status\s+\|\s+(\w+)\s+\|$", re.MULTILINE).findall(otrs_cli_out)
    states = set(matching)
    status = {state: state in states for state in _CLUSTER_STATES}
    status.update({state: True for state in states if state not in status})
    return status


def get_elastic_status() -> int:
    """Retrieve if the connection to the ElasticSearch Cluster is up or not.

    Analogous to the get_db_status() method.

    Returns:
        Connection Status (True/False).
    """
    otrs_cli_out = call_otrs_cli("Maint::DocumentSearch::Check")
    return 1 if "Connection successful." in otrs_cli_out else 0


def get_additional_db_stats() -> dict[str, DbStat]:
    """The OTRS DB Check retrieves additional stats (takes a long time) which we print here.

    Returns:
        Mapping of checks (i.e. their snake_cased names) to their parsed results.
    """
    otrs_cli_out = call_otrs_cli("Maint::Database::Check")
    matching: list[tuple[str, str]] = re.compile(r"^(\w[\w\s]+)\: (.*)$", re.MULTILINE).findall(otrs_cli_out)
    stats: dict[str, DbStat] = {}
    for raw_name, raw_value in matching:
        name = raw_name.lower().replace(" ", "_")
        stats[name] = parse_db_stat(raw_value)
    return stats


def parse_db_stat(raw_value: str) -> DbStat:
    """Parse a single ``<value> (<status>)`` result of the OTRS database check.

    Args:
        raw_value: The raw value as printed by the OTRS console.

    Returns:
        The parsed statistic, with ``numeric`` set when the value could be interpreted as a number
        (with optional unit, e.g. ``8 MB``).
    """
    value_text, _, status_text = raw_value.strip().partition("(")
    value = value_text.strip()
    status = status_text.rstrip(")").strip()
    numeric: float | None = None
    amount, _, unit = value.partition(" ")
    try:
        number = float(amount)
    except ValueError:
        number = None
    if number is not None:
        numeric = number * _UNIT_FACTORS.get(unit.strip().upper(), 1.0)
    return DbStat(value=value, status=status, numeric=numeric)


def get_db_status() -> int:
    """Determine via OTRS CLI if the database is connected properly or not.

    Returns:
        Connection okay (1) or not okay (0).
    """
    otrs_cli_out = call_otrs_cli("Maint::Database::Check")
    return 1 if "Connection successful." in otrs_cli_out else 0


def get_successful_crons() -> dict[str, str]:
    """Get the names of all cron jobs that are marked with "Success".

    Returns:
        Mapping of cron job names to 1.
    """
    otrs_cli_out = call_otrs_cli("Maint::Daemon::Summary")
    matching: list[str] = re.compile(r"^\s*\|\s*([A-Za-z0-9]+)\s*\|\s*[\s\d:\-]*\|\s*Success", re.MULTILINE).findall(otrs_cli_out)
    return dict.fromkeys(matching, "1")


def get_failing_crons() -> dict[str, str]:
    """Get the names of all cron jobs that are marked with "Fail".

    Returns:
        Mapping of cron job names to 0.
    """
    otrs_cli_out = call_otrs_cli("Maint::Daemon::Summary")
    matching: list[str] = re.compile(r"^\s*\|\s*([A-Za-z0-9]+)\s*\|\s*[\s\d:\-]*\|\s*Fail", re.MULTILINE).findall(otrs_cli_out)
    return dict.fromkeys(matching, "0")


def get_job_success_rate() -> float:
    """Return the OTRS Daemon Total Job Success Rate.

    All occurrences of "Success" are counted and divided by the total amount of jobs, which is
    determined by adding the jobs marked as "Fail".

    Returns:
        OTRS Daemon Job Success Rate. If no jobs were reported, the rate is 1.
    """
    otrs_cli_out = call_otrs_cli("Maint::Daemon::Summary")
    daemon_success = otrs_cli_out.count("Success")
    daemon_total = daemon_success + otrs_cli_out.count("Fail")
    if daemon_total == 0:
        return 1.0
    return daemon_success / daemon_total


def is_config_valid() -> int:
    """Parse the output of the Config Check and determine if said config is valid or not.

    Returns:
        Valid (1) or invalid (0) config.
    """
    otrs_cli_out = call_otrs_cli("Admin::Config::ListInvalid")
    return 1 if "All settings are valid." in otrs_cli_out else 0


def get_mail_fetcher_errors(lines: Iterable[str]) -> int:
    """Count log lines indicating issues with mail processing.

    Args:
        lines: The log lines to inspect, e.g. the ones written to the scheduler worker log since
            the last call.

    Returns:
        Occurrence of the mail errors in the inspected lines.
    """
    return sum(1 for line in lines if any(pattern in line for pattern in _MAIL_ERROR_PATTERNS))
