# `otrs_exporter`

The exporter is a [custom Prometheus collector](https://prometheus.io/docs/instrumenting/writing_exporters/):
on every scrape, `OtrsConnector.collect()` queries the OTRS console CLI, tails the OTRS daemon log
and (in the future) reads the OTRS database, then yields the resulting metric families.

See the [project README](../../README.md) for installation, CLI usage (`serve` / `check`) and the
list of environment variables.

## Architecture

```mermaid
graph TD
    cli["main.py: typer CLI serve / check"]
    logging["logging_config.py: structlog setup"]
    settings["settings.py: pydantic Settings"]
    collector["otrs/collector.py: OtrsConnector"]
    dbapi["db/api.py: SQLModel query helpers"]
    otrscli["otrs.Console.pl"]
    logfile["OTRS daemon log file"]
    mysql["OTRS MySQL database"]
    registry["prometheus_client REGISTRY"]

    cli --> logging
    cli --> settings
    cli --> collector
    cli --> registry
    collector --> settings
    collector -->|runs commands| otrscli
    collector -->|tails via pygtail| logfile
    collector -.->|planned| dbapi
    dbapi --> settings
    dbapi -->|SQLModel engine| mysql
```

## Data flow

```mermaid
flowchart TD
    subgraph sources["OTRS sources"]
        commands["Console CLI commands"]
        logtail["SchedulerTaskWorkerERR.log"]
        database["MySQL database - planned"]
    end

    subgraph parsing["Parsing"]
        regex["get_* helpers with regex parsers"]
        parse_stat["parse_db_stat"]
    end

    subgraph families["Metric families"]
        gauge["GaugeMetricFamily"]
        info["InfoMetricFamily"]
        stateset["StateSetMetricFamily"]
    end

    scrape["Prometheus scrape"] --> collect["OtrsConnector.collect"]
    collect --> commands
    collect --> logtail
    collect -.-> database
    commands --> regex
    logtail --> regex
    database -.-> parse_stat
    regex --> gauge
    regex --> info
    regex --> stateset
    parse_stat -.-> gauge
    parse_stat -.-> info
    cache[("15 minute cache")]
    collect <--> cache
    gauge --> exposition["/metrics exposition"]
    info --> exposition
    stateset --> exposition
    exposition --> answer["HTTP response to Prometheus"]
```

## Command lifecycle

```mermaid
flowchart TD
    serve["otrs-exporter serve"] --> configure["configure_logging"]
    configure --> register["REGISTRY.register OtrsConnector"]
    register --> server["start_http_server on settings.ip:settings.port"]
    server --> ready["notify systemd READY"]
    ready --> loop["sleep loop until interrupted"]

    check["otrs-exporter check"] --> configure_check["configure_logging"]
    configure_check --> gather["collect once into a fresh CollectorRegistry"]
    gather --> print["typer.echo exposition to stdout"]
```

## Metrics

All metrics carry the `otrs_` prefix. Values marked _cached_ are reused for 15 minutes to keep a
scrape from repeatedly running the (slow) OTRS checks; the cache is invalidated per process, not
persisted.

| Metric | Type | OTRS source | Meaning |
| --- | --- | --- | --- |
| `otrs_mail_error` | gauge | daemon log file | Mail processing error lines seen in the current 15 minute window |
| `otrs_mail_queue_empty` | gauge | `Maint::Email::MailQueue --list` | `1` if the outgoing mail queue is empty, `0` otherwise |
| `otrs_daemon_summary` | gauge | `Maint::Daemon::Summary` | Share of daemon tasks that finished with `Success` (1 when no tasks exist) |
| `otrs_daemon_cron_jobs` | info | `Maint::Daemon::Summary` | One sample per failing cron job, value `0` |
| `otrs_config_valid` | gauge | `Admin::Config::ListInvalid` | `1` if all OTRS settings are valid |
| `otrs_db_status_ok` | gauge | `Maint::Database::Check` | `1` if the database connection check succeeded (cached) |
| `otrs_additional_db_stats_<name>` | gauge / info | `Maint::Database::Check` | One metric per reported check, e.g. `otrs_additional_db_stats_database_size` in bytes, textual checks as info with `value` and `status` labels (cached) |
| `otrs_elastic_status_ok` | gauge | `Maint::DocumentSearch::Check` | `1` if the Elasticsearch connection is up |
| `otrs_elastic_cluster_status` | stateset | `Maint::DocumentSearch::Check` | Cluster health as one-hot `Green` / `Yellow` / `Red` |
| `otrs_elastic_node_status` | gauge | `Maint::DocumentSearch::Check` | `1` if all nodes are `On-line`, `0.5` if some are not, `0` if none are |
| `otrs_elastic_failed_nodes` | info | `Maint::DocumentSearch::Check` | Node name → reported node state |
| `otrs_elastic_index_states_<index>_indexed` / `_avail` | gauge | `Maint::DocumentSearch::IndexManagement --index-status all` | Indexed vs. available document count per index |
| `otrs_elastic_index_<index>_percentage` | gauge | derived | `indexed / avail`, `1.0` when the index is empty |

Because several metric names depend on runtime data (index names, database check names),
`OtrsConnector.describe()` intentionally yields nothing; metric names are only known after
collection. Registration therefore stays cheap and does not touch OTRS at startup.

## Adding a metric

1. Add a getter in `otrs/collector.py` that runs the OTRS command via `call_otrs_cli()` and returns
   a typed, parsed value (keep parsing separate from metric construction — the parsing helpers are
   unit tested).
2. Add a `_metric_<name>()` method on `OtrsConnector` that builds the `*MetricFamily` and adds the
   sample, then yield it from `OtrsConnector.collect()`.
3. Extend `tests/test_collector.py`: one test for the parser against canned CLI output and one
   assertion in `test_collect_serializes_all_metrics` so the exposition format is covered.
