# flake8: noqa
# I'd like to disable only E124 and E128 but flake cannot ignore specific
# warnings for the entire file at the moment.
# [E124] closing bracket does not match visual indentation
# [E128] continuation line under-indented for visual indent

from .common.sensors import (
    Master, HttpProxy, CypressProxy, CypressProxyRpc,
    # Scheduler, SchedulerMemory, SchedulerCpu, SchedulerPools, SchedulerInternal, SchedulerRpc,
    # CA, CAMemory, CACpu, CAInternal, CARpc,
    yt_host,
)

from yt_dashboard_generator.dashboard import Dashboard, Rowset
from yt_dashboard_generator.sensor import Sensor, MultiSensor, Text, Title
from yt_dashboard_generator.specific_tags.tags import TemplateTag
from yt_dashboard_generator.backends.monitoring import MonitoringLabelDashboardParameter, MonitoringExpr
from yt_dashboard_generator.taggable import SystemFields, NotEquals

##################################################################


def _build_master_metrics(d):
    def master_rps_sensor(type):
        return MultiSensor(
            Master(f"yt.security.user_{type}_request_count.rate")
                .legend_format("RPS (cell_tag={{cell_tag}})")
                .aggr("container")
                .all("cell_tag"),
            Master(f"yt.security.user_{type}_request_rate_limit")
                .legend_format("RPS limit (cell_tag={{cell_tag}})")
                .all("cell_tag"),
        )

    def master_time_sensor(type):
        return Master(f"yt.security.user_{type}_time.rate")\
            .legend_format("Time rate (cell_tag={{cell_tag}})")\
            .aggr("container")\
            .all("cell_tag")

    d.add(Rowset()
        .row(height=2).cell("", Title("Master metrics", size="TITLE_SIZE_L"))
    )
    d.add(Rowset()
        .value("user", TemplateTag("user"))
        .row()
            .stack(False)
            .min(0)
            .cell("Read RPS", master_rps_sensor("read"))
            .cell("Write RPS", master_rps_sensor("write"))
        .row()
            .stack(False)
            .min(0)
            .cell("Read time", master_time_sensor("read"))
            .cell("Write time", master_time_sensor("write"))
        .row()
            .stack(True)
            .cell(
                "Request queue size",
                MonitoringExpr(Master(f"yt.security.user_request_queue_size.max"))
                    .all("cell_tag")
                    .series_max("cell_tag")
                    .legend_format("Request queue size (cell_tag={{cell_tag}})")
            )
    )


def _build_cypress_proxy_metrics(d):
    def total_usage_sensor(type):
        return MultiSensor(
            CypressProxy("yt.cypress_proxy.distributed_throttler.total_usage.rate")
                .legend_format("Clusterwide RPS")
                .value("throttler_id", f"{{{{user}}}}_{type}_weight_throttler")
                .value("host", "Aggr"),
            CypressProxy("yt.cypress_proxy.distributed_throttler.limit")
                .legend_format("Clusterwide RPS limit")
                .value("throttler_id", f"{{{{user}}}}_{type}_weight_throttler")
                .value("host", "Aggr"),
        )

    def failed_or_timed_out_request_count(type):
        return MultiSensor(
            CypressProxyRpc("yt.rpc.server.failed_request_count.rate")
                .value("queue", f"{{{{user}}}}_{type}")
                .value("method", "{{method}}")
                .value("host", "Aggr")
                .all("yt_service"),
            CypressProxyRpc("yt.rpc.server.timed_out_request_count.rate")
                .value("queue", f"{{{{user}}}}_{type}")
                .value("method", "{{method}}")
                .value("host", "Aggr")
                .all("yt_service")
        )

    def queue_size(type):
        return CypressProxyRpc("yt.rpc.server.request_queue_size")\
                .value("queue", f"{{{{user}}}}_{type}")\
                .value("method", "{{method}}")\
                .value("host", "Aggr")\
                .all("yt_service")

    d.add(Rowset()
        .row(height=2).cell("", Title("Cypress proxies metrics", size="TITLE_SIZE_L"))
    )
    d.add(Rowset()
        .row()
            .stack(False)
            .min(0)
            .cell("Read RPS", total_usage_sensor("read"))
            .cell("Write RPS", total_usage_sensor("write"))
        .row()
            .stack(False)
            .min(0)
            .cell("Failed or timed out read request count", failed_or_timed_out_request_count("read"))
            .cell("Failed or timed out write request count", failed_or_timed_out_request_count("write"))
        .row()
            .stack(False)
            .min(0)
            .cell("Read queue size", queue_size("read"))
            .cell("Write queue size", queue_size("write"))
    )


def _build_http_proxy_metrics(d):
    def api_error_count():
        return HttpProxy("yt.http_proxy.api_error_count.rate")

    def bytes_rate(type):
        return HttpProxy(f"yt.http_proxy.bytes_{type}.rate")

    d.add(Rowset()
        .row(height=2).cell("", Title("HTTP proxy metrics", size="TITLE_SIZE_L"))
    )
    d.add(Rowset()
        .aggr("host")
        .value("user", TemplateTag("user"))
        .row()
            .all("error_code")
            .cell(
                "Failed requests by command and error code",
                api_error_count()
                    .all("command")
                    .aggr("proxy_role")
            )
            .cell(
                "Failed requests by proxy role and error code",
                api_error_count()
                    .aggr("command")
                    .all("proxy_role")
            )
        .row()
            .cell("Control proxy request rate",
                HttpProxy("yt.http_proxy.request_count.rate")
                    .all("command")
                    .value("proxy_role", "control")
            )
            .cell("Non-control proxy request rate",
                HttpProxy("yt.http_proxy.request_count.rate")
                    .all("proxy_role", "command")
                    .value("proxy_role", "!control")
            )
        .row()
            .all("proxy_role")
            .aggr("command", "network")
            .cell("Out bytes", bytes_rate("out"))
            .cell("In bytes", bytes_rate("in"))
    )
    d.add(Rowset()
        .aggr("host")
        .row()
            .value("pool", TemplateTag("user"))
            .value("category", "heavy_request")
            .cell("Memory usage: data proxy",
                HttpProxy("yt.http_proxy.memory_usage.pool_used|yt.http_proxy.memory_usage.pool_limit")
                    .value("proxy_role", "data")
            )
            .cell("Memory usage: ML proxy",
                HttpProxy("yt.http_proxy.memory_usage.pool_used|yt.http_proxy.memory_usage.pool_limit")
                    .value("proxy_role", "ml")
            )
    )


def build_user_load():
    d = Dashboard()
    _build_master_metrics(d)
    _build_cypress_proxy_metrics(d)
    _build_http_proxy_metrics(d)

    d.set_description("User load")

    d.set_monitoring_serializer_options(dict(default_row_height=9))

    d.add_parameter(
        "cluster",
        "YT cluster",
        MonitoringLabelDashboardParameter(
            "yt",
            "cluster",
            "-"))
    d.add_parameter(
        "user",
        "User",
        MonitoringLabelDashboardParameter(
            "yt",
            "user",
            "-"))
    d.add_parameter(
        "method",
        "Method",
        MonitoringLabelDashboardParameter(
            "yt",
            "method",
            "*"))

    return d
