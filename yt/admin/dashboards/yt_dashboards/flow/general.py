# flake8: noqa
# I'd like to disable only E124 and E128 but flake cannot ignore specific
# warnings for the entire file at the moment.
# [E124] closing bracket does not match visual indentation
# [E128] continuation line under-indented for visual indent
# [E131] continuation line unaligned for hanging indent

from ..common.sensors import FlowController, FlowWorker

from .common import (
    create_dashboard,
    build_resource_usage,
    add_ready_backlog_count_cell,
    add_ready_backlog_size_cell,
)

from .computation import ComputationCellGenerator
from .controller import add_partitions_by_current_job_status_cell, add_controller_failed_iterations_cell

from yt_dashboard_generator.dashboard import Rowset
from yt_dashboard_generator.backends.monitoring.sensors import MonitoringExpr
from yt_dashboard_generator.sensor import MultiSensor
from yt_dashboard_generator.taggable import NotEquals

from textwrap import dedent


COMPUTATION_CELL_GENERATOR = ComputationCellGenerator(has_computation_id_tag=False)


def build_flow_status(backend):

    def recovery_by_reason(statuses, alias):
        return (MonitoringExpr(FlowController("|".join(f"yt.flow.controller.job_status.{status}" for status in statuses)))
            .aggr("computation_id")
            .all("previous_job_finish_reason")
            .series_sum("previous_job_finish_reason")
            .alias(alias))

    recovery_by_reason_description = dedent("""\
        **Expect to see zero on this panel if pipeline is stably working.**

        **Recovering** — the partition has no job yet, or its new job is preloading data.
        **Warming up** — current job is working ≤ 5 minutes.

        A partition moved by the balancer appears here only once its new job is created: while the
        old job is finishing the epoch it is `Gracefully moving` on the neighbouring panel.

        **after Failed** — previous job failed.
        **after LostWorker** — previous job worker is gone (release/reallocation/OOM/crash/...).
        **after ExpiredLease** — job lease is expired or aborted (problems with YT / manual lease aborting / ...).
        **after Rebalanced** — previous job was stopped by balancer.
        **after Unknown** — partition is newly created or last job finish reason is unknown.
        **after Stopped** — pipeline is pausing / stopping.
        **after PartitionStateChanged** — partition changed its status (to completing or interrupting).
    """)

    return (Rowset()
        .stack(False)
        .row()
            .apply_func(add_partitions_by_current_job_status_cell)
            .cell("Recovering/warming up by reason",
                MultiSensor(
                    recovery_by_reason(["unknown", "preparing"], "Recovering after {{previous_job_finish_reason}}"),
                    recovery_by_reason(["working_young"], "Warming up after {{previous_job_finish_reason}}"))
                    .stack(True)
                    .unit("UNIT_COUNT"),
                display_legend=False,
                description=recovery_by_reason_description,
                colors={
                    "Recovering after Failed": "#610000",
                    "Recovering after LostWorker": "#2d89e5",
                    "Recovering after ExpiredLease": "#e5e500",
                    "Recovering after PartitionStateChanged": "#e59400",
                    "Recovering after Rebalanced": "#b70000",
                    "Recovering after Stopped": "#00e500",
                    "Recovering after Unknown": "#0000e5",
                    "Warming up after Failed": "#d09999",
                    "Warming up after LostWorker": "#add6ff",
                    "Warming up after ExpiredLease": "#ffff66",
                    "Warming up after PartitionStateChanged": "#ffdb99",
                    "Warming up after Rebalanced": "#ea9999",
                    "Warming up after Stopped": "#99ff99",
                    "Warming up after Unknown": "#9999ff",
                })
            .cell("Registered workers count", FlowController("yt.flow.controller.worker_count").unit("UNIT_COUNT"))
            .apply_func(lambda row: add_controller_failed_iterations_cell(row, backend=backend))
    ).owner


def build_status_profiler():
    broken_description = dedent("""\
        Number of status-profiler components (queue/table connectors, key visitors, companion,
        controller activities, ...) currently reporting an error, broken down by path.

        **Expect an empty panel when the pipeline is healthy.** The stack total is the number of
        problematic places right now.
    """)

    return (Rowset()
        .stack(True)
        .row()
            .cell(
                "Components in error state",
                MultiSensor(
                    MonitoringExpr(FlowWorker("yt.flow.worker.status_profiler.broken"))
                        .aggr("host")
                        .all("path")
                        .alias("worker {{path}}"),
                    MonitoringExpr(FlowController("yt.flow.controller.status_profiler.broken"))
                        .aggr("host")
                        .all("path")
                        .alias("controller {{path}}"))
                    .unit("UNIT_COUNT"),
                description=broken_description)
    )


def build_lags():
    return (Rowset()
        .stack(False)
        .all("stream_id")
        .row()
            .cell(
                "Ready time lag",
                MonitoringExpr(FlowController("yt.flow.controller.streams.ready_time_lag"))
                    .value("stream_id", NotEquals("__united*__"))
                    .alias("{{stream_id}}")
                    .unit("UNIT_SECONDS")
                    .precision(1),
                description=(
                    "Estimated longest time an unprocessed message has been ready for processing. "
                    "No value is shown if this wait cannot be estimated. "
                    "For timer details, see [documentation]"
                    "(https://yt.yandex-team.ru/docs/flow/concepts/timers#monitoring)."))
            .cell(
                "Event watermark lag",
                MultiSensor(
                    MonitoringExpr(FlowController("yt.flow.controller.streams.user_time_lag"))
                        .all("user_timestamp_id")
                        .alias("{{stream_id}} - {{user_timestamp_id}}"),
                    MonitoringExpr(FlowController("yt.flow.controller.streams.event_time_lag"))
                        .alias("{{stream_id}}"),
                )
                    .unit("UNIT_SECONDS")
                    .precision(1))
            .apply_func(add_ready_backlog_count_cell)
            .apply_func(add_ready_backlog_size_cell)
    )


def build_epoch_timings(backend="monitoring"):
    return (Rowset()
        .row()
            .apply_func(COMPUTATION_CELL_GENERATOR.add_epoch_parts_time_cell)
            .apply_func(COMPUTATION_CELL_GENERATOR.add_epoch_parts_max_time_cell)
            .apply_func(COMPUTATION_CELL_GENERATOR.add_epoch_duration_max_time_cell)
            .apply_func(lambda row: COMPUTATION_CELL_GENERATOR.add_epoch_duration_difference_cell(row, backend))
    )


def build_logging():
    return (Rowset()
        .row()
            .cell(
                "Controller top logging (warning+)",
                MonitoringExpr(
                    FlowController("yt.logging.written_events.rate")
                        .value("level", "warning|error|alert|fatal|maximum")
                        .value("category", "!-"))
                    .aggr("host")
                    .top()
                    .stack(False))
            .cell(
                "Worker top logging (warning+)",
                MonitoringExpr(
                    FlowWorker("yt.logging.written_events.rate")
                        .value("level", "warning|error|alert|fatal|maximum")
                        .value("category", "!-"))
                    .aggr("host")
                    .top()
                    .stack(False))
            .cell(
                "Controller top logging",
                MonitoringExpr(
                    FlowController("yt.logging.written_events.rate")
                        .value("level", "!-")
                        .value("category", "!-"))
                    .aggr("host")
                    .top()
                    .stack(False))
            .cell(
                "Worker top logging",
                MonitoringExpr(
                    FlowWorker("yt.logging.written_events.rate")
                        .value("level", "!-")
                        .value("category", "!-"))
                    .aggr("host")
                    .top()
                    .stack(False))
    )


def build_flow_general(backend="monitoring"):
    def fill(d):
        d.add(build_lags())
        d.add(COMPUTATION_CELL_GENERATOR.build_event_lag_rowset(backend))
        d.add(build_resource_usage("controller", add_component_to_title=True, backend=backend))
        d.add(build_resource_usage("worker", add_component_to_title=True, backend=backend))
        d.add(build_flow_status(backend))
        d.add(build_status_profiler())
        d.add(COMPUTATION_CELL_GENERATOR.build_message_rate_rowset())
        d.add(build_epoch_timings(backend))
        d.add(COMPUTATION_CELL_GENERATOR.build_resources_rowset())
        d.add(COMPUTATION_CELL_GENERATOR.build_partition_aggregates_rowset(backend))
        d.add(COMPUTATION_CELL_GENERATOR.build_partition_store_operations_rowset())
        d.add(build_logging())

    return create_dashboard("general", fill, backend=backend)
