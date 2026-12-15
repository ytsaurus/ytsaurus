# flake8: noqa
# I'd like to disable only E124 and E128 but flake cannot ignore specific
# warnings for the entire file at the moment.
# [E124] closing bracket does not match visual indentation
# [E128] continuation line under-indented for visual indent
# [E131] continuation line unaligned for hanging indent

from ..common.sensors import FlowController, FlowWorker

from .common import create_dashboard
from .computation import ComputationCellGenerator

from yt_dashboard_generator.dashboard import Rowset
from yt_dashboard_generator.backends.monitoring.sensors import MonitoringExpr
from yt_dashboard_generator.sensor import EmptyCell, MultiSensor


COMPUTATION_CELL_GENERATOR = ComputationCellGenerator(has_computation_id_tag=False)


def build_message_distributor():
    return (Rowset()
        .stack(False)
        .all("host")
        .row()
            .cell(
                "Distributor: push messages timeout",
                MonitoringExpr(FlowWorker("yt.flow.worker.message_distributor.push_messages_timeout_count.rate"))
                    .top()
                    .unit("UNIT_REQUESTS_PER_SECOND"))
            .cell(
                "Distributor: retransmits count rate",
                MonitoringExpr(FlowWorker("yt.flow.worker.message_distributor.retransmit_count.rate"))
                    .top()
                    .unit("UNIT_COUNTS_PER_SECOND"))
            .cell(
                "Distributor: unknown messages queue size",
                MonitoringExpr(FlowWorker("yt.flow.worker.message_distributor.unknown_task_queue_size"))
                    .top()
                    .unit("UNIT_COUNT"))
            .cell(
                "Distributor: unknown messages rate",
                MultiSensor(
                    MonitoringExpr(FlowWorker("yt.flow.worker.message_distributor.added_unknown_tasks.rate")),
                    MonitoringExpr(FlowWorker("yt.flow.worker.message_distributor.fully_removed_unknown_tasks.rate")))
                .aggr("host")
                .unit("UNIT_COUNT"))
        .row()
            .cell(
                "Distributor: added -> accepted time",
                MonitoringExpr(FlowWorker("yt.flow.worker.message_distributor.message_accepted_time.max"))
                    .top()
                    .unit("UNIT_SECONDS"))
            .cell(
                "Distributor: added -> processed time",
                MonitoringExpr(FlowWorker("yt.flow.worker.message_distributor.message_processing_finished_time.max"))
                    .top()
                    .unit("UNIT_SECONDS"))
            .cell(
                "Distributor: queued message count",
                MonitoringExpr(FlowWorker("yt.flow.worker.message_distributor.queued_messages_count"))
                    .aggr("host")
                    .all("stream_id")
                    .top()
                    .stack(True)
                    .unit("UNIT_COUNT"))
            .cell(
                "Distributor: inflight message count",
                MonitoringExpr(FlowWorker("yt.flow.worker.message_distributor.inflight_messages_count"))
                    .aggr("host")
                    .all("stream_id")
                    .top()
                    .stack(True)
                    .unit("UNIT_COUNT"))
    )


def build_buffers():
    input_size = MonitoringExpr(FlowWorker("yt.flow.worker.buffer_state.computations.input.size"))
    input_limit = MonitoringExpr(FlowWorker("yt.flow.worker.buffer_state.computations.input.limit"))
    output_size = MonitoringExpr(FlowWorker("yt.flow.worker.buffer_state.computations.output.size"))
    output_limit = MonitoringExpr(FlowWorker("yt.flow.worker.buffer_state.computations.output.limit"))

    return (Rowset()
        .all("computation_id")
        .aggr("host")
        .row()
            .cell(
                "Input buffers size",
                input_size
                    .all("stream_id")
                    .alias("{{computation_id}} - {{stream_id}}")
                    .stack(True)
                    .unit("UNIT_BYTES_SI"))
            .cell(
                "Input buffers fill ratio",
                (input_size / input_limit)
                    .all("stream_id")
                    .alias("{{computation_id}} - {{stream_id}}")
                    .max(10)
                    .unit("UNIT_PERCENT_UNIT"))
            .cell(
                "Output buffers size",
                output_size
                    .all("stream_id")
                    .alias("{{computation_id}} - {{stream_id}}")
                    .stack(True)
                    .unit("UNIT_BYTES_SI"))
            .cell(
                "Output buffers fill ratio",
                (output_size / output_limit)
                    .all("stream_id")
                    .alias("{{computation_id}} - {{stream_id}}")
                    .max(10)
                    .unit("UNIT_PERCENT_UNIT"))
    )


def build_buffer_demand():
    def pressure(side):
        demand = MonitoringExpr(FlowWorker(f"yt.flow.worker.buffer_state.computations.{side}.demand")).aggr(
            "computation_id", "stream_id"
        )
        capacity = MonitoringExpr(FlowWorker(f"yt.flow.worker.buffer_state.pools.{side}.capacity"))
        return MultiSensor(
            (demand / capacity.drop_below(1)).alias("{{host}}"),
            MonitoringExpr.constant_line(1).alias("Capacity threshold"),
        )

    description = (
        "V2 pre-pool demand divided by effective capacity on the same worker. "
        "Demand excludes explicit stream overrides and speculative output allowance. "
        "Values above 1 mean local pool oversubscription; spare capacity elsewhere cannot cover it. "
        "Workers with zero capacity are not plotted."
    )
    colors = {"Capacity threshold": "#e06666"}
    return (
        Rowset()
        .all("host")
        .stack(False)
        .unit("UNIT_NONE")
        .min(0)
        .row()
        .cell(
            "Input pool pressure",
            pressure("input"),
            colors=colors,
            description=description,
            display_legend=True,
        )
        .cell(
            "Output pool pressure",
            pressure("output"),
            colors=colors,
            description=description,
            display_legend=True,
        )
        .cell("", EmptyCell())
        .cell("", EmptyCell())
    )


def build_ready_lags():
    caveat = (
        "For streams without timers it equals the regular lag. "
        "Timers whose watermark does not advance never become due and are not counted here: "
        "use the regular lags as a backstop."
    )
    return (Rowset()
        .stack(False)
        .all("stream_id")
        .row()
            .cell(
                "Stream Ready Time Lag",
                MonitoringExpr(FlowController("yt.flow.controller.streams.ready_time_lag"))
                    .alias("{{stream_id}}")
                    .unit("UNIT_SECONDS")
                    .precision(1),
                description=(
                    "Time since the earliest moment at which some unprocessed message became ready for processing; "
                    "for timers, counted from the due moment rather than from creation. "
                    "Absent while the due moment of an event-time or system-time timer precedes "
                    "the controller's watermark history, so alert with a no-data = OK policy. " + caveat))
            .cell(
                "Stream ready count lags",
                MonitoringExpr(FlowController("yt.flow.controller.streams.ready_count_lag"))
                    .alias("{{stream_id}}")
                    .unit("UNIT_COUNT"),
                description="Unprocessed messages excluding timers that have not triggered yet. " + caveat)
            .cell(
                "Stream ready size lags",
                MonitoringExpr(FlowController("yt.flow.controller.streams.ready_byte_size_lag"))
                    .alias("{{stream_id}}")
                    .unit("UNIT_BYTES_SI"),
                description="Size of unprocessed messages excluding timers that have not triggered yet. " + caveat)
            .cell(
                "Offered messages per second",
                MonitoringExpr(FlowController("yt.flow.controller.streams.offered_count_per_sec"))
                .alias("{{stream_id}}")
                .unit("UNIT_COUNTS_PER_SECOND"),
                description=(
                    "Estimated rate of messages becoming ready for processing. "
                    "For key visitors this is the estimated number of matching keys divided by the configured period. "
                    "Aggregates sum the available estimates and can be partial during warm-up."
                ),
            )
    )


def build_flow_message_transfering(backend="monitoring"):
    def fill(d):
        d.add(COMPUTATION_CELL_GENERATOR.build_message_rate_rowset())
        d.add(build_ready_lags())
        d.add(build_buffers())
        d.add(build_buffer_demand())
        d.add(build_message_distributor())

    return create_dashboard("message-transfering", fill, backend=backend)
