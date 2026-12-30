# flake8: noqa
# I'd like to disable only E124 and E128 but flake cannot ignore specific
# warnings for the entire file at the moment.
# [E124] closing bracket does not match visual indentation
# [E128] continuation line under-indented for visual indent
# [E131] continuation line unaligned for hanging indent

from ..common.sensors import FlowWorker

from .common import create_dashboard

from yt_dashboard_generator.dashboard import Rowset
from yt_dashboard_generator.backends.monitoring.sensors import MonitoringExpr
from yt_dashboard_generator.sensor import MultiSensor


def frontier_sensor(name):
    return MonitoringExpr(FlowWorker(f"yt.flow.worker.computation.input_store.frontier_deduplication.{name}"))


def build_frontier_rowset():
    return Rowset().stack(False).aggr("host").value("computation_id", "!-").all("computation_id")


def build_correctness_rowset():
    return (
        build_frontier_rowset()
        .row()
        .cell(
            "Shadow would lose",
            frontier_sensor("shadow_would_lose.rate").alias("{{computation_id}}").unit("UNIT_COUNTS_PER_SECOND"),
            description="Shadow mode: messages the frontier would drop although input_messages processes them."
            " Must be 0; any value blocks switching to the enforcing mode.",
        )
        .cell(
            "Missing source",
            frontier_sensor("missing_source.rate").alias("{{computation_id}}").unit("UNIT_COUNTS_PER_SECOND"),
            description="Messages of frontier streams without a source job; they fall back to input_messages."
            " Must be 0.",
        )
        .cell(
            "Order violations",
            frontier_sensor("order_violations.rate").alias("{{computation_id}}").unit("UNIT_COUNTS_PER_SECOND"),
            description="Unprocessed messages of a source that are not newer than the previous one in the batch."
            " Must be 0.",
        )
        .cell(
            "Shadow would duplicate",
            frontier_sensor("shadow_would_duplicate.rate").alias("{{computation_id}}").unit("UNIT_COUNTS_PER_SECOND"),
            description="Shadow mode: duplicates the frontier would process. Expected only while the window warms up"
            " after a start.",
        )
    )


def build_effect_rowset():
    return (
        build_frontier_rowset()
        .row()
        .cell(
            "Filtered by frontier",
            frontier_sensor("filtered.rate").alias("{{computation_id}}").unit("UNIT_COUNTS_PER_SECOND"),
            description="Duplicates detected by the frontier (in shadow mode, would be filtered).",
        )
        .cell(
            "State rows written",
            frontier_sensor("rows_written.rate").alias("{{computation_id}}").unit("UNIT_COUNTS_PER_SECOND"),
            description="At most one row per epoch per partition.",
        )
        .cell(
            "Retired rows deleted",
            frontier_sensor("rows_deleted.rate").alias("{{computation_id}}").unit("UNIT_COUNTS_PER_SECOND"),
            description="Predecessor rows deleted by their successors after repartitioning.",
        )
        .cell(
            "Init scan rows",
            frontier_sensor("init_scan_rows.rate").alias("{{computation_id}}").unit("UNIT_COUNTS_PER_SECOND"),
            description="Range rows scanned by new partitions to inherit state; spikes on repartitioning.",
        )
    )


def build_state_rowset():
    return (
        build_frontier_rowset()
        .row()
        .cell(
            "Entries",
            frontier_sensor("entries").alias("{{computation_id}}").unit("UNIT_COUNT"),
            description="Live (stream, source) frontiers, own and inherited, summed over partitions.",
        )
        .cell(
            "State size",
            MultiSensor(
                frontier_sensor("state_bytes").alias("own state - {{computation_id}}"),
                frontier_sensor("references_bytes").alias("references - {{computation_id}}"),
            ).unit("UNIT_BYTES_SI"),
            description="Compressed own state and uncompressed references to retired rows, summed over partitions.",
        )
        .cell(
            "Inherited ranges and predecessors",
            MultiSensor(
                frontier_sensor("inherited_ranges").alias("inherited ranges - {{computation_id}}"),
                frontier_sensor("predecessors").alias("predecessors - {{computation_id}}"),
            ).unit("UNIT_COUNT"),
            description="Inherited ranges vanish once the watermark passes them; predecessors wait for"
            " retired_frontier_deduplication_delay before deletion.",
        )
        .cell(
            "Fallback streams",
            frontier_sensor("fallback_streams").alias("{{computation_id}}").unit("UNIT_COUNT"),
            description="Input streams deduplicated by input_messages because a producer is not eligible, summed over"
            " partitions.",
        )
    )


def build_flow_frontier_deduplication(backend="monitoring"):
    def fill(d):
        d.add(build_correctness_rowset())
        d.add(build_effect_rowset())
        d.add(build_state_rowset())

    return create_dashboard("frontier-deduplication", fill, backend=backend)
