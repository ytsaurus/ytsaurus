# flake8: noqa
# I'd like to disable only E124 and E128 but flake cannot ignore specific
# warnings for the entire file at the moment.
# [E124] closing bracket does not match visual indentation
# [E128] continuation line under-indented for visual indent
# [E131] continuation line unaligned for hanging indent

from ..common.sensors import FlowController, FlowWorker

from .common import build_event_lag_percentile, create_dashboard

from yt_dashboard_generator.dashboard import Rowset
from yt_dashboard_generator.backends.grafana import GrafanaTextboxDashboardParameter, PrometheusDiscoverValues
from yt_dashboard_generator.backends.monitoring.sensors import MonitoringExpr
from yt_dashboard_generator.backends.monitoring import MonitoringLabelDashboardParameter
from yt_dashboard_generator.sensor import MultiSensor, EmptyCell
from yt_dashboard_generator.specific_tags.tags import TemplateTag

from textwrap import dedent

EPOCH_PART_COLORS = {
    "Unknown": "#999999",

    "Init": "#b70000",

    # Waiting new data.
    "Input.Empty": "#00e500",
    "Input.Fetch": "#00ff00",
    "Input.WaitForBatch": "#66cc00",
    "Input.InjectionDelay": "#b7e500",
    "Input.Throttle": "#4c9900",
    "Input.WatermarkAlignment": "#996633",

    # Backpressure.
    "Distribute.Start": "#b266b2",
    "Distribute.OutputBufferOverflow": "#730073",
    "Distribute.BlockedByController": "#993399",
    "Distribute.DrainingPartitionOutputMessages": "#cc99cc",

    # CPU-bound work + user work.
    "Start": "#e67e22",
    "Accounting": "#e5a000",
    "GenerateGlobalUniqueSeqNo": "#cc8800",
    "Input.ReadWindow": "#e5e500",
    "Input.Timestamp": "#e68a00",
    "Process": "#ffa500",
    "Sync": "#ffb732",
    "Finish": "#ffc966",
    "Cleanup": "#ffdb99",

    # System IO-bound work.
    "Input.Deduplicate": "#1f5f99",
    "StartTransaction": "#d6eaff",
    "PreSyncFlush": "#add6ff",
    "FinalizeTransaction": "#5ca8ef",
    "Commit": "#84c1ff",
    "PostCommit": "#367fc4",
}


class ComputationCellGenerator:
    def __init__(self, has_computation_id_tag=False):
        self._has_computation_id_tag = has_computation_id_tag

    def add_epoch_parts_time_cell(self, row):
        return row.cell(
            "Epoch parts time" + (" (Computation: {{computation_id}})" if self._has_computation_id_tag else ""),
        MonitoringExpr(
                FlowWorker("yt.flow.worker.computation.epoch_parts_time.rate")
                    .value("computation_id", TemplateTag("computation_id") if self._has_computation_id_tag else "-")
                    .value("part", "!-"))
                    .query_transformation("{query} * 0.001")
                .aggr("host")
                .stack(True),
            description=dedent("""\
                It is what jobs do at every moment.

                **Init** - loading timers and output messages after start of job (do you understand why previous jobs were finished?).
                **Input.Empty/Input.Fetch** - just waiting for input messages.
                **Input.InjectionDelay** - has input messages but waits for watermark to be advanced because of injection delay logic.
                **Input.Throttle** - fetched the batch but waiting for distributed throttler quota (rows / bytes) before handing it off to user code.
                **Input.WatermarkAlignment** - reading is stopped due to watermark misalignment (partition's watermark exceeds the group watermark + drift bound).
                **Distribute.Start** - scheduling distributing (little CPU-bound work).
                **Distribute.OutputBufferOverflow** - waiting because of output buffer overflow.
                **Process** - executing user logic (and may be state loading logic if this is a stateful computation).
                **Sync** - writing to opened transaction (CPU-bound work).
                **Finish** - finishing job (little CPU-bound work).
                **Input.Deduplicate** - deduplicating input messages (IO-bound work).
                **StartTransaction** - opening transaction (IO-bound work).
                **Commit** - committing transaction (IO-bound work).
            """),
            colors=EPOCH_PART_COLORS)

    def add_epoch_parts_max_time_cell(self, row):
        return row.cell(
            "Epoch parts max time" + (" (Computation: {{computation_id}})" if self._has_computation_id_tag else ""),
            MonitoringExpr(
                FlowWorker("yt.flow.worker.computation.epoch_parts_time_distribution.max")
                    .value("computation_id", TemplateTag("computation_id") if self._has_computation_id_tag else "-")
                    .value("part", "!-"))
                .aggr("host")
                .unit("UNIT_SECONDS")
                .stack(False),
            description="Longest single occurrence of each epoch part. See 'Epoch parts time' for what every part means.",
            colors=EPOCH_PART_COLORS)

    def add_epoch_duration_max_time_cell(self, row):
        return row.cell(
            "Epoch duration max time",
            MonitoringExpr(FlowWorker("yt.flow.worker.computation.epoch_time.max"))
                .all("host")
                .value("computation_id", TemplateTag("computation_id") if self._has_computation_id_tag else "!-")
                .alias(("{{computation_id}} - " if not self._has_computation_id_tag else "") + "{{host}}")
                .top(50)
                .unit("UNIT_SECONDS")
                .stack(False))

    def add_epoch_duration_difference_cell(self, row, backend):
        difference = (MonitoringExpr(FlowController("yt.flow.controller.computations.partition_epoch_duration.max")) -
            MonitoringExpr(FlowController("yt.flow.controller.computations.batch_duration")))
        if self._has_computation_id_tag:
            difference = difference.value("computation_id", TemplateTag("computation_id"))
            if backend == "monitoring":
                difference = MonitoringExpr.conditional(
                    "\"{{computation_id}}\" == '-'",
                    difference.all("computation_id"),
                    difference)
        else:
            difference = difference.all("computation_id")

        return row.cell(
            "Max per-job mean epoch duration - configured batch duration",
            difference
                .alias("{{computation_id}}")
                .unit("UNIT_SECONDS")
                .stack(False),
            description="Maximum per-job mean nonempty epoch duration minus the configured batch duration, in seconds. "
                "One line per computation; each job's mean covers its lifetime and includes waiting. "
                "If no fresh observations qualify, the maximum resets to zero "
                "and the difference equals the negative configured batch duration. "
                "A negative value alone does not establish that observed epochs "
                "were shorter than the configured batch duration.")

    def add_epoch_count_total_cell(self, row):
        return row.cell(
            "Epoch count total",
            MonitoringExpr(FlowWorker("yt.flow.worker.computation.epoch.rate"))
                .aggr("host")
                .value("computation_id", TemplateTag("computation_id") if self._has_computation_id_tag else "!-")
                .unit("UNIT_COUNT")
                .stack(False))

    def build_resources_rowset(self):
        stream_alias = "{{computation_id}} / {{stream_id}}" if not self._has_computation_id_tag else "{{stream_id}}"
        return (Rowset()
            .stack(True)
            .value("computation_id", TemplateTag("computation_id") if self._has_computation_id_tag else "!-")
            .aggr("host")
            .row()
                .cell(
                    "Computation cpu time (approximate)",
                    MonitoringExpr(FlowWorker("yt.flow.worker.computation.cpu_time.rate"))
                        .alias("{{computation_id}}")
                        .unit("UNIT_NONE"),
                    description="May be overestimated under high CPU load.\nUses RDTSC deltas, which can increase due to context switches")
                .cell(
                    "Computation memory usage (approximate)",
                    MonitoringExpr(FlowWorker("yt.flow.worker.computation.memory_usage"))
                        .alias("{{computation_id}}")
                        .unit("UNIT_BYTES_SI"),
                    description="May be imprecise due to sampling nature of measuring")
                .cell(
                    "Input buffers size",
                    MonitoringExpr(FlowWorker("yt.flow.worker.buffer_state.computations.input.size"))
                        .all("stream_id")
                        .alias(stream_alias)
                        .unit("UNIT_BYTES_SI"))
                .cell(
                    "Output buffers size",
                    MonitoringExpr(FlowWorker("yt.flow.worker.buffer_state.computations.output.size"))
                        .all("stream_id")
                        .alias(stream_alias)
                        .unit("UNIT_BYTES_SI"))
        )

    def build_message_rate_rowset(self):
        stream_alias = "{{computation_id}} - {{stream_id}}" if not self._has_computation_id_tag else "{{stream_id}}"
        return (Rowset()
            .stack(True)
            .aggr("host")
            .value("computation_id", TemplateTag("computation_id") if self._has_computation_id_tag else "!-")
            .all("stream_id")
            .row()
                .cell(
                    "Processed messages rate",
                    MultiSensor(
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.input_streams.persisted_count.rate"))
                            .alias(f"input - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.source_streams.persisted_count.rate"))
                            .alias(f"source - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.source.source_streams.persisted_count.rate"))
                            .query_transformation("{query} / 4")
                            .alias(f"bugfix source - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.timer_streams.unregistered_count.rate"))
                            .alias(f"timer - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.key_visitor_streams.persisted_count.rate"))
                            .alias(f"key_visitor - {stream_alias}")
                    )
                        .unit("UNIT_COUNTS_PER_SECOND"),
                    description="Input/source/timer/key_visitor messages that are processed and can be forgotten")
                .cell(
                    "Generated messages rate",
                    MultiSensor(
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.output_streams.registered_count.rate"))
                            .alias(f"output - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.timer_streams.registered_count.rate"))
                            .alias(f"timer - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.key_visitor_streams.registered_count.rate"))
                            .alias(f"key_visitor - {stream_alias}")
                    )
                        .unit("UNIT_COUNTS_PER_SECOND"),
                    description="Output/timer/key_visitor messages that was generated in pipeline")
                .cell(
                    "Processed messages bytes rate",
                    MultiSensor(
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.input_streams.persisted_bytes.rate"))
                            .alias(f"input - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.source_streams.persisted_bytes.rate"))
                            .alias(f"source - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.source.source_streams.persisted_bytes.rate"))
                            .query_transformation("{query} / 4")
                            .alias(f"bugfix source - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.timer_streams.unregistered_bytes.rate"))
                            .alias(f"timer - {stream_alias}")
                    )
                        .unit("UNIT_BYTES_SI_PER_SECOND"))
                .cell(
                    "Generated messages bytes rate",
                    MultiSensor(
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.output_streams.registered_bytes.rate"))
                            .alias(f"output - {stream_alias}"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.timer_streams.registered_bytes.rate"))
                            .alias(f"timer - {stream_alias}")
                    )
                        .unit("UNIT_BYTES_SI_PER_SECOND"))
        )

    def build_partition_aggregates_rowset(self, backend="monitoring"):
        stream_alias = "{{{{computation_id}}}} - {{{{stream_id}}}}" if not self._has_computation_id_tag else "{{{{stream_id}}}}"

        def transformed(expr, alias):
            # The let/alias wrapper is Solomon-specific; on Grafana show the
            # raw series (legend falls back to the series labels).
            if backend == "monitoring":
                return expr.query_transformation(
                    "let non_empty_computation_id = (\"{{{{computation_id}}}}\" == '-' ? '*' : \"{{{{computation_id}}}}\"); alias({query}" + f", \"{alias}\")")
            else:
                return expr

        def add_cpu_cell(row, title_prefix, metric_suffix):
            description = (
                "Each partition is processed in a single thread mode. "
                "Consumption of ≥ 0.5 of a processor core per partition is a bad indicator. "
                "(Job also does some IO-bound work, so saturation is often reached below 1.0.)"
            )
            return row.cell(
                f"{title_prefix} partition cpu usage",
                MultiSensor(
                    transformed(
                        MonitoringExpr(FlowController(f"yt.flow.controller.computations.partition_cpu_usage.{metric_suffix}")),
                        "{{{{computation_id}}}}"),
                    MonitoringExpr.constant_line(1)
                        .alias("One core - hard limit"),
                    MonitoringExpr.constant_line(0.5)
                        .alias("Warning level"))
                    .min(0),
                colors={
                    "One core - hard limit": "#f4cccc",
                    "Warning level": "#ffedcc",
                },
                description=description)

        def add_messages_per_second_cell(row, title_prefix, metric_suffix):
            description = (
                "Partition messages rate ≤ 1000 messages/s is usually good enough. "
                "Higher values are sometimes acceptable, but exceeding 10000 messages/s "
                "may lead to hard-to-diagnose problems."
            )

            # Threshold lines that disappear when data is comfortably below them, so they
            # don't pull the y-axis up. Pattern borrowed from
            # ads/core/library/python/monitoring/solo/helpers/charts.py: drop_if removes
            # the constant_line whenever ramp(activate_at - max_data) is positive, i.e.
            # whenever max_data is still below the activation point.
            def threshold(activate_at, level, label):
                return (MonitoringExpr(FlowController(f"yt.flow.controller.computations.partition_*messages_per_second.{metric_suffix}"))
                    .all("stream_id")
                    .query_transformation(
                        'let non_empty_computation_id = ("{{{{computation_id}}}}" == \'-\' ? \'*\' : "{{{{computation_id}}}}"); '
                        f'alias(drop_if(constant_line(ramp({activate_at} - max(series_max({{query}})))), constant_line({level})), "{label}")'))

            sensors = [
                transformed(
                    MonitoringExpr(FlowController(f"yt.flow.controller.computations.partition_*messages_per_second.{metric_suffix}"))
                        .all("stream_id"),
                    stream_alias),
            ]
            if backend == "monitoring":
                # Solomon-only reference lines (drop_if/ramp/constant_line);
                # rendered for monitoring only.
                sensors += [
                    threshold(5000, 10000, "Alert level"),
                    threshold(500, 1000, "Warning level"),
                ]

            return row.cell(
                f"{title_prefix} partition messages per second",
                MultiSensor(*sensors)
                    .unit("UNIT_COUNTS_PER_SECOND"),
                colors={
                    "Alert level": "#f4cccc",
                    "Warning level": "#ffedcc",
                },
                description=description)

        def add_bytes_per_second_cell(row, title_prefix, metric_suffix):
            description = (
                "Partition bytes rate ≤ 2 MB/s is usually good enough. "
                "Higher values are sometimes acceptable."
            )
            return row.cell(
                f"{title_prefix} partition bytes per second",
                transformed(
                    MonitoringExpr(FlowController(f"yt.flow.controller.computations.partition_*bytes_per_second.{metric_suffix}"))
                        .all("stream_id"),
                    stream_alias)
                    .unit("UNIT_BYTES_SI_PER_SECOND"),
                description=description)

        def add_watermark_difference_cell(row, kind):
            description = (
                "Watermark is evaluated in all jobs of computation. "
                "This metric is difference between maximum and minimum among them. "
                "For source computation it is a measure of unevenness of reading this source "
                "(one partition is read ahead of another)"
            )
            return row.cell(
                f"Partition {kind} watermark difference (max - min)",
                transformed(
                    MonitoringExpr(FlowController(f"yt.flow.controller.computations.partition_{kind}_watermark_min_max_difference"))
                        .all("stream_id"),
                    stream_alias)
                    .unit("UNIT_SECONDS"),
                description=description)

        if self._has_computation_id_tag:
            # non_empty_computation_id is bound by the Solomon-only let in
            # transformed(); grafana selects the template variable directly.
            computation_id = "{{non_empty_computation_id}}" if backend == "monitoring" else TemplateTag("computation_id")
        else:
            computation_id = "*"

        return (Rowset()
            .stack(False)
            .value("computation_id", computation_id)
            .row()
                .apply_func(lambda row: add_cpu_cell(row, "Max", "max"))
                .apply_func(lambda row: add_cpu_cell(row, "Average", "avg"))
                .apply_func(lambda row: add_watermark_difference_cell(row, "system"))
                .apply_func(lambda row: add_watermark_difference_cell(row, "event"))
            .row()
                .apply_func(lambda row: add_messages_per_second_cell(row, "Max", "max"))
                .apply_func(lambda row: add_messages_per_second_cell(row, "Average", "avg"))
                .apply_func(lambda row: add_bytes_per_second_cell(row, "Max", "max"))
                .apply_func(lambda row: add_bytes_per_second_cell(row, "Average", "avg"))
        )

    def build_partition_store_operations_rowset(self):
        host_alias = "{{computation_id}} - {{host}}" if not self._has_computation_id_tag else "{{host}}"
        table_alias = "{{table}} - {{computation_id}}" if not self._has_computation_id_tag else "{{table}}"
        return (Rowset()
            .stack(False)
            .value("computation_id", TemplateTag("computation_id") if self._has_computation_id_tag else "!-")
            .row()
                .apply_func(self.add_epoch_count_total_cell)
                .cell(
                    "Transaction manager commit rate",
                    MultiSensor(
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.partition_store.commit_total.rate"))
                            .aggr("host"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.transaction_manager.commit_total.rate"))
                            .aggr("host"))
                        .unit("UNIT_REQUESTS_PER_SECOND"))
                .cell(
                    "Transaction manager failed commit rate",
                    MultiSensor(
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.partition_store.commit_failed.rate"))
                            .aggr("host"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.transaction_manager.commit_failed.rate"))
                            .aggr("host"))
                        .unit("UNIT_REQUESTS_PER_SECOND"))
                .cell(
                    "Transaction manager commit time",
                    MultiSensor(
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.partition_store.commit_time.max"))
                            .all("host")
                            .alias(host_alias)
                            .top(50),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.transaction_manager.commit_time.max"))
                            .all("host")
                            .alias(host_alias)
                            .top(50))
                        .unit("UNIT_SECONDS"))
            .row()
                .cell(
                    "Input messages lookup time",
                    MultiSensor(
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.partition_store.input_messages.lookup_time.max"))
                            .all("host")
                            .alias("input_messages - " + host_alias)
                            .top(50),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.tables.lookup_time.max"))
                            .value("table", "input_messages|compact_input_messages")
                            .aggr("tag")
                            .aggr("host")
                            .alias(table_alias)
                            .top(50))
                        .unit("UNIT_SECONDS"))
        )

    def build_table_metrics_rowset(self):
        tag_alias = "{{computation_id}} - {{tag}}" if not self._has_computation_id_tag else "{{tag}}"
        return (Rowset()
            .stack(True)
            .value("computation_id", TemplateTag("computation_id") if self._has_computation_id_tag else "!-")
            .aggr("host")
            .row()
                .cell(
                    "Table lookup rows rate",
                    MonitoringExpr(FlowWorker("yt.flow.worker.computation.tables.lookup_rows.rate"))
                        .all("table")
                        .all("tag")
                        .alias("{{table}} - " + tag_alias)
                        .unit("UNIT_COUNTS_PER_SECOND"))
                .cell(
                    "Table lookup bytes rate",
                    MonitoringExpr(FlowWorker("yt.flow.worker.computation.tables.lookup_bytes.rate"))
                        .all("table")
                        .all("tag")
                        .alias("{{table}} - " + tag_alias)
                        .unit("UNIT_BYTES_SI_PER_SECOND"))
                .cell(
                    "Table write rows rate",
                    MonitoringExpr(FlowWorker("yt.flow.worker.computation.tables.write_rows.rate"))
                        .all("table")
                        .all("tag")
                        .alias("{{table}} - " + tag_alias)
                        .unit("UNIT_COUNTS_PER_SECOND"))
                .cell(
                    "Table write bytes rate",
                    MonitoringExpr(FlowWorker("yt.flow.worker.computation.tables.write_bytes.rate"))
                        .all("table")
                        .all("tag")
                        .alias("{{table}} - " + tag_alias)
                        .unit("UNIT_BYTES_SI_PER_SECOND"))
        )

    def build_event_lag_rowset(self, backend="monitoring"):
        # event_lag = now() - EventTimestamp. See event_time.py for the full
        # multi-stream view; this rowset shows the same metrics scoped to
        # one computation so you can spot bottlenecks during a deep dive.
        stream_alias = "{{computation_id}} / {{stream_id}}" if not self._has_computation_id_tag else "{{stream_id}}"
        sink_alias = (
            "{{computation_id}} / {{stream_id}} → {{sink_id}}"
            if not self._has_computation_id_tag
            else "{{stream_id}} → {{sink_id}}"
        )

        def lag_p90(metric, alias, *extra):
            group_labels = ["stream_id"] + list(extra)
            if not self._has_computation_id_tag:
                group_labels.insert(0, "computation_id")
            computation_id = TemplateTag("computation_id") if self._has_computation_id_tag else "!-"
            return (build_event_lag_percentile(metric, "90", computation_id, group_labels, backend)
                .alias(alias)
                .unit("UNIT_SECONDS")
                .stack(False))

        return (Rowset()
            .row()
                .cell(
                    "Input event lag (p90 per stream)",
                    lag_p90("yt.flow.worker.computation.event_lag.input.lag", stream_alias),
                    description="Lag = now() - EventTimestamp, measured at input (per processed message/timer).")
                .cell(
                    "Output event lag (p90 per stream)",
                    lag_p90("yt.flow.worker.computation.event_lag.output.lag", stream_alias),
                    description="Lag = now() - EventTimestamp, measured at output (per emitted message).")
                .cell(
                    "Sink event lag (p90 per sink)",
                    lag_p90("yt.flow.worker.computation.sink.event_lag.lag", sink_alias, "sink_id"),
                    description="Lag = now() - EventTimestamp, measured at sink (per-destination ack callback). For async sinks (e.g. logbroker) the ack arrives after the epoch commit.")
                .cell("", EmptyCell())
        )

    def build_processed_message_rate_rowset(self):
        return (Rowset()
            .stack(False)
            .value("computation_id", TemplateTag("computation_id") if self._has_computation_id_tag else "!-")
            .row()
                .cell(
                    "Processed messages rate",
                    MultiSensor(
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.partition_store.input_messages.checked.rate|yt.flow.worker.computation.partition_store.input_messages.filtered.rate"))
                            .aggr("host"),
                        MonitoringExpr(FlowWorker("yt.flow.worker.computation.input_store.checked.rate|yt.flow.worker.computation.input_store.filtered.rate"))
                            .aggr("host"))
                        .unit("UNIT_COUNTS_PER_SECOND")
                )
                .cell("", EmptyCell())
                .cell("", EmptyCell())
                .cell("", EmptyCell())
        )

GENERATOR = ComputationCellGenerator(has_computation_id_tag=True)


def build_epoch_timings(backend="monitoring"):
    return (Rowset()
        .row()
            .apply_func(GENERATOR.add_epoch_parts_time_cell)
            .apply_func(GENERATOR.add_epoch_parts_max_time_cell)
            .apply_func(GENERATOR.add_epoch_duration_max_time_cell)
            .apply_func(lambda row: GENERATOR.add_epoch_duration_difference_cell(row, backend))
    )


def build_flow_computation(backend="monitoring"):
    def fill(d):
        d.add_parameter(
            "computation_id",
            "Computation (only for some graphs)",
            MonitoringLabelDashboardParameter("", "computation_id", "-"),
            backends=["monitoring"])
        d.add_parameter(
            "computation_id",
            "Computation (only for some graphs)",
            GrafanaTextboxDashboardParameter(
                ".*",
                discover_values=PrometheusDiscoverValues("computation_id", "{cluster=~\"$cluster\", service=~\"worker\"}")),
            backends=["grafana"])

        d.add(build_epoch_timings(backend))
        d.add(GENERATOR.build_message_rate_rowset())
        d.add(GENERATOR.build_event_lag_rowset(backend))
        d.add(GENERATOR.build_resources_rowset())
        d.add(GENERATOR.build_partition_aggregates_rowset(backend))
        d.add(GENERATOR.build_partition_store_operations_rowset())
        d.add(GENERATOR.build_table_metrics_rowset())
        d.add(GENERATOR.build_processed_message_rate_rowset())

    return create_dashboard("computation", fill, backend=backend)
