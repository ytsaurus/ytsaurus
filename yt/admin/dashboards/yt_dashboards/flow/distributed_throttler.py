# flake8: noqa
# [E124] closing bracket does not match visual indentation
# [E128] continuation line under-indented for visual indent
# [E131] continuation line unaligned for hanging indent

from ..common.sensors import FlowController, FlowWorker

from .common import build_series_sum, create_dashboard

from yt_dashboard_generator.dashboard import Rowset
from yt_dashboard_generator.backends.monitoring.sensors import MonitoringExpr
from yt_dashboard_generator.sensor import EmptyCell, MultiSensor


def build_throttler_overview():
    def worker_total(sensor):
        return MonitoringExpr(FlowWorker("yt.flow.worker.computation.throttlers." + sensor)).aggr("computation_id")

    return (
        Rowset()
        .all("throttler_id")
        .aggr("host")
        .stack(False)
        .row()
        .cell(
            "Global quota allocation and consumption",
            MultiSensor(
                MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.value.rate")).alias(
                    "{{throttler_id}} / Prefetching grants"
                ),
                MonitoringExpr(FlowWorker("yt.flow.worker.distributed_throttler.allocated_rate")).alias(
                    "{{throttler_id}} / Adaptive rate"
                ),
                worker_total("consumed.rate").alias("{{throttler_id}} / consumed"),
            )
            .unit("UNIT_COUNTS_PER_SECOND")
            .precision(1),
            description="Prefetching grants quota in chunks. Adaptive assigns rates to workers. "
            "The sum of active finite rates is zero for an unlimited lease. "
            "Consumption counts quota used by jobs in either mode before refunds.",
        )
        .cell(
            "Configured limit",
            MultiSensor(
                MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.limit")).alias(
                    "{{throttler_id}} / Prefetching"
                ),
                MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.adaptive.limit")).alias(
                    "{{throttler_id}} / Adaptive"
                ),
            )
            .unit("UNIT_COUNTS_PER_SECOND")
            .precision(1),
            description="Effective rate in quota units per second, including limits derived from class weights. "
            "A value of -1 means unlimited. Zero stops quota accrual.",
        )
        .cell(
            "Queued quota",
            MultiSensor(
                MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.queue_size")).alias(
                    "{{throttler_id}} / Prefetching controller"
                ),
                worker_total("queue_size").alias("{{throttler_id}} / Adaptive workers"),
            )
            .unit("UNIT_COUNT")
            .precision(1),
            description="Quota units waiting in the Prefetching controller bucket or in Adaptive worker queues.",
        )
        .cell(
            "Quota wait time, max",
            MultiSensor(
                MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.wait_time.max"))
                .all("host")
                .alias("{{throttler_id}} / Prefetching - {{host}}")
                .top(50),
                worker_total("wait_time.max").alias("{{throttler_id}} / worker"),
            )
            .unit("UNIT_SECONDS")
            .precision(2),
            description="Maximum wait for a Prefetching chunk on the controller and maximum "
            "Throttle() duration across workers in either mode, including failed calls.",
        )
    )


def build_quota_classes():
    return (
        Rowset()
        .all("throttler_id")
        .all("quota_class")
        .aggr("host")
        .row()
        .cell(
            "Quota granted by class",
            MultiSensor(
                MonitoringExpr(
                    FlowController("yt.flow.controller.distributed_throttler.quota_class.granted.rate")
                ).alias("{{throttler_id}} / {{quota_class}} / Prefetching"),
                MonitoringExpr(FlowWorker("yt.flow.worker.distributed_throttler.quota_class.granted.rate")).alias(
                    "{{throttler_id}} / {{quota_class}} / Adaptive"
                ),
            )
            .unit("UNIT_COUNTS_PER_SECOND")
            .stack(False)
            .precision(1),
            description="Quota granted by the Prefetching controller or admitted by Adaptive workers "
            "per class, before refunds.",
        )
        .cell(
            "Queued logical requests by class",
            MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.quota_class.pending_requests"))
            .alias("{{throttler_id}} / {{quota_class}}")
            .unit("UNIT_COUNT")
            .stack(False)
            .precision(0),
            description="Logical requests waiting in each class queue; the currently " "dispatched chunk is excluded.",
        )
        .cell(
            "Queued quota amount by class",
            MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.quota_class.pending_amount"))
            .alias("{{throttler_id}} / {{quota_class}}")
            .unit("UNIT_COUNT")
            .stack(False)
            .precision(1),
            description="Remaining quota units waiting in each class queue.",
        )
        .cell(
            "Class wait time, max",
            MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.quota_class.wait_time.max"))
            .all("host")
            .alias("{{throttler_id}} / {{quota_class}} - {{host}}")
            .top(50)
            .unit("UNIT_SECONDS")
            .stack(False)
            .precision(2),
            description="Longest first-dispatch wait for a logical request in each class.",
        )
        .row()
        .cell(
            "Configured class weight",
            MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.quota_class.weight"))
            .alias("{{throttler_id}} / {{quota_class}}")
            .unit("UNIT_COUNT")
            .stack(False)
            .precision(2),
            description="Current scheduling weight. Weights define long-run bandwidth "
            "shares between backlogged classes.",
        )
        .cell(
            "Unknown class fallbacks",
            MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.unknown_class_requests.rate"))
            .aggr("quota_class")
            .alias("{{throttler_id}}")
            .unit("UNIT_REQUESTS_PER_SECOND")
            .stack(False)
            .precision(1),
            description="Requests carrying an unknown non-empty class id and routed to " "the reserved default class.",
        )
        .cell(
            "Classless requests",
            MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.classless_requests.rate"))
            .aggr("quota_class")
            .alias("{{throttler_id}}")
            .unit("UNIT_REQUESTS_PER_SECOND")
            .stack(False)
            .precision(1),
            description="Requests carrying no class id at all: manually obtained "
            "throttlers and computations that configure no class. On a bucket with "
            "weighted classes these compete in the reserved default class.",
        )
        .cell(
            "Quota refunded by class",
            MonitoringExpr(FlowController("yt.flow.controller.distributed_throttler.quota_class.refunded.rate"))
            .alias("{{throttler_id}} / {{quota_class}}")
            .unit("UNIT_COUNTS_PER_SECOND")
            .stack(False)
            .precision(1),
            description="Quota returned to the bucket after a request died before full "
            "delivery. Granted minus refunded is the quota actually consumed.",
        )
    )


def build_throttler_client(backend="monitoring"):
    def summed_by_throttler(sensor_name):
        return build_series_sum(sensor_name, ["computation_id", "throttler_id"], backend)

    return (
        Rowset()
        .all("computation_id")
        .all("throttler_id")
        .aggr("host")
        .row()
        .cell(
            "Local quota consumed per computation",
            summed_by_throttler("yt.flow.worker.computation.throttlers.consumed.rate")
            .alias("{{computation_id}} / {{throttler_id}}")
            .unit("UNIT_COUNTS_PER_SECOND")
            .stack(False)
            .precision(1),
            description="Rate at which the computation actually draws from the throttler "
            "(Throttle/TryAcquire/Acquire on the client). Compare to the "
            "Prefetching grants or Adaptive rates in the overview.",
        )
        .cell(
            "Local quota released per computation",
            summed_by_throttler("yt.flow.worker.computation.throttlers.released.rate")
            .alias("{{computation_id}} / {{throttler_id}}")
            .unit("UNIT_COUNTS_PER_SECOND")
            .stack(False)
            .precision(1),
            description="Rate at which the computation returns quota via Release().",
        )
        .cell(
            "Local Throttle() wait time, max",
            MonitoringExpr(FlowWorker("yt.flow.worker.computation.throttlers.wait_time.max"))
            .aggr("host")
            .alias("{{computation_id}} / {{throttler_id}}")
            .top(50)
            .unit("UNIT_SECONDS")
            .stack(False)
            .precision(2),
            description="Maximum time across workers that the computation spent blocked in Throttle(). "
            "Includes calls that ended with an error.",
        )
        .cell("", EmptyCell())
    )


# Both service names occur during a rolling update.
def build_throttler_rpc():
    service = "DistributedThrottlerService|FlowDistributedThrottlerService"
    methods = "RequestQuota|AdaptiveHandshake|AdaptiveHeartbeat"

    def metric(sensor_suffix):
        return (
            MonitoringExpr(FlowWorker(f"yt.rpc.client.{sensor_suffix}.rate"))
            .value("yt_service", service)
            .value("method", methods)
            .aggr("host")
            .alias("{{method}}")
            .unit("UNIT_REQUESTS_PER_SECOND")
            .stack(False)
            .precision(1)
        )

    return (
        Rowset()
        .row()
        .cell(
            "Throttler RPCs per second",
            metric("request_count"),
            description="Prefetching workers request quota chunks. Adaptive workers open a session "
            "and report demand in periodic heartbeats.",
        )
        .cell("Failed throttler RPCs", metric("failed_request_count"))
        .cell("Timed-out throttler RPCs", metric("timed_out_request_count"))
        .cell(
            "Throttler RPC time, max",
            MonitoringExpr(FlowWorker("yt.rpc.client.request_time.total.max"))
            .value("yt_service", service)
            .value("method", methods)
            .all("host")
            .alias("{{method}} - {{host}}")
            .top(50)
            .unit("UNIT_SECONDS")
            .stack(False)
            .precision(2),
            description="End-to-end time per method and worker. RequestQuota includes time "
            "waiting for quota on the controller.",
        )
    )


def build_flow_distributed_throttler(backend="monitoring"):
    def fill(d):
        d.add(build_throttler_overview())
        d.add(build_quota_classes())
        d.add(build_throttler_client(backend))
        d.add(build_throttler_rpc())

    return create_dashboard("distributed-throttler", fill, backend=backend)
