"""Command line entry point of the OTRS Prometheus exporter."""

import time

import structlog
import typer
from prometheus_client import REGISTRY, CollectorRegistry, generate_latest, start_http_server

from otrs_exporter.logging_config import configure_logging
from otrs_exporter.otrs.collector import OtrsConnector
from otrs_exporter.settings import settings

app = typer.Typer(add_completion=False, help="Prometheus exporter for OTRS application metrics.")
LOG = structlog.get_logger(__name__)


def notify_systemd_ready() -> None:
    """Tell systemd that the exporter finished starting up (best effort)."""
    try:
        import systemd
    except ImportError:
        LOG.warning("Only partial systemd integration")
        return
    systemd.daemon.notify(systemd.daemon.Notification.READY)


@app.command()
def serve() -> None:
    """Start the HTTP server and export OTRS metrics."""
    configure_logging(debug=settings.debug)
    REGISTRY.register(OtrsConnector())
    start_http_server(settings.port, settings.ip)
    notify_systemd_ready()
    LOG.info("OTRS Prometheus Exporter started", ip=settings.ip, port=settings.port)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        LOG.info("OTRS Prometheus Exporter stopped")


@app.command()
def check() -> None:
    """Collect all metrics once and print them in Prometheus exposition format."""
    configure_logging(debug=settings.debug)
    registry = CollectorRegistry(auto_describe=True)
    registry.register(OtrsConnector())
    typer.echo(generate_latest(registry).decode("utf-8"), nl=False)


if __name__ == "__main__":
    app()
