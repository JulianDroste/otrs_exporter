# OTRS Prometheus Exporter

The OTRS Prometheus Exporter has been created to facilitate monitoring of certain aspects of the applications' functionality, as well as some usage statistics.

## Usage

```sh
# Export metrics on http://0.0.0.0:9875/metrics
uv run otrs-exporter serve

# Collect the metrics once and print them in Prometheus exposition format
uv run otrs-exporter check
```

The exporter can also be started with `python -m otrs_exporter serve` after installing it into an
environment.

## Configuration

Every setting can be overridden through an environment variable:

| Variable | Default | Description |
| --- | --- | --- |
| `OTRS_EXP_PORT` | `9875` | Port the metrics endpoint listens on |
| `OTRS_EXP_IP` | `0.0.0.0` | Interface the metrics endpoint binds to |
| `OTRS_EXP_DEBUG` | `true` | Log at `DEBUG` level |
| `OTRS_EXP_DB_USER` | `otrs` | Database user |
| `OTRS_EXP_DB_PW` | _unset_ | Database password; database metrics are skipped while unset |
| `OTRS_EXP_DB_NAME` | `otrs` | Database name |
| `OTRS_EXP_DB_HOST` | `127.0.0.1` | Database host |
| `OTRS_EXP_LOG_PATH` | `/opt/otrs/var/log/Daemon/SchedulerTaskWorkerERR.log` | Log file scanned for mail errors |
| `OTRS_EXP_LOG_OFFSET` | `/dev/shm/logfile.offset` | Offset file used to tail the log file |
| `OTRS_EXP_OTRS_CONSOLE` | `/opt/otrs/bin/otrs.Console.pl` | OTRS console binary queried for metrics |

## Development

The test suite uses canned console output, log files and settings fixtures, so no OTRS/Znuny
installation, database or `/opt/otrs` directory is required. One command installs the dev
dependencies and runs all tests:

```sh
uv run pytest
```

Lint and type checks (run in CI on every push and pull request):

```sh
uv run ruff check .
uv run ruff format --check .
uv run ty check
```

The source lives in `src/otrs_exporter`, the test fixtures live in `tests/fixtures`.

## Planned features

* systemd - Integration
  * Monitor if otrs-webserver & otrs-daemon systemd services are up and running and fully functional
  * Run this exporter via systemd
* Monitor if e-mail fetching is working as intended
  * based on log-file
* Export ticket / queue statistics from MySQL DB -> potentially replacing Telegraf / InfluxDB completely
