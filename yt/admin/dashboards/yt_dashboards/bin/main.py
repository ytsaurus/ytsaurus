import logging

from yt_dashboards.common.runner import run

from yt_dashboards.master import (
    build_master_global, build_master_local, build_master_node_tracker, build_master_cpu, build_master_merge_jobs,
    build_master_accounts)
from yt_dashboards.cypress_proxies import build_cypress_proxies
from yt_dashboards.sequoia_replicas import build_sequoia_replicas
from yt_dashboards.artemis import (
    build_local_artemis, build_bundle_artemis, build_global_artemis, build_local_artemis_container)
from yt_dashboards.scheduler_internal import build_scheduler_internal
from yt_dashboards.scheduler_gpu import build_scheduler_gpu
from yt_dashboards.scheduler_pool import build_scheduler_pool
from yt_dashboards.scheduler_operation import build_scheduler_operation
from yt_dashboards.jobs_monitor import build_jobs_monitor
from yt_dashboards.cluster_resources import build_cluster_resources
from yt_dashboards.cache import build_cache_with_ghosts
from yt_dashboards.chaos_bundle import build_chaos_bundle_overview, build_chaos_bundle_runtime
from yt_dashboards.chyt import build_chyt_monitoring
from yt_dashboards.key_filter import build_key_filter
from yt_dashboards.exe_nodes import build_exe_nodes
from yt_dashboards.data_nodes import build_data_nodes_common
from yt_dashboards.data_node_local import build_data_node_local
from yt_dashboards.user_load import build_user_load
from yt_dashboards.http_proxies import build_http_proxies
from yt_dashboards.table_replication import build_dynamic_table_replication
import yt_dashboards.table_dispersion as table_dispersion

from yt_dashboards.bundle_ui import (
    build_bundle_ui_user_load, build_bundle_ui_lsm, build_bundle_ui_rpc_resource_overview,
    build_bundle_ui_cpu, build_bundle_ui_downtime, build_bundle_ui_memory, build_bundle_ui_network, build_bundle_rpc_proxy_dashboard,
    build_bundle_ui_disk, build_bundle_ui_resource_overview, build_bundle_ui_efficiency, build_bundle_capacity_planning,
    build_bundle_ui_key_filter, build_bundle_ui_cache_and_filtration)

from yt_dashboards import compaction

from yt_dashboards import flow

from yt_dashboards import queue_agent
from yt_dashboards import queue_and_consumer_metrics
from yt_dashboards.cluster_workloads import build_cluster_reference_workload_performance, build_cluster_workloads


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler()]
)

logger = logging.getLogger(__name__)


dashboards = {
    "chaos-bundle-overview": {
        "func": build_chaos_bundle_overview,
        "monitoring": {},
    },
    "chaos-bundle-runtime": {
        "func": build_chaos_bundle_runtime,
        "monitoring": {},
    },
    "cache": {
        "func": build_cache_with_ghosts,
        "monitoring": {},
    },
    "artemis-local-container": {
        "func": build_local_artemis_container,
        "monitoring": {},
    },
    "artemis": {
        "func": build_global_artemis,
        "monitoring": {},
    },
    "artemis-local": {
        "func": build_local_artemis,
        "monitoring": {},
        "grafana": {},
    },
    "artemis-bundle": {
        "func": build_bundle_artemis,
        "monitoring": {},
    },
    "scheduler-internal": {
        "func": build_scheduler_internal,
        "monitoring": {
            "args": [True, "monitoring"],
        },
        "grafana": {
            "args": [False, "grafana"],
        },
    },
    "scheduler-gpu": {
        "func": build_scheduler_gpu,
        "monitoring": {
            "args": [True, "monitoring"],
        },
        "grafana": {
            "args": [False, "grafana"],
        },
    },
    "scheduler-pool": {
        "func": build_scheduler_pool,
        "monitoring": {},
        "grafana": {},
    },
    "scheduler-operation": {
        "func": build_scheduler_operation,
        "monitoring": {
            "args": [True],
        },
        "grafana": {
            "args": [False],
        },
    },
    "jobs-monitor": {
        "func": lambda: build_jobs_monitor(mode="plain"),
        "monitoring": {},
    },
    "jobs-monitor-top-and-bottom": {
        "func": lambda: build_jobs_monitor(mode="top_and_bottom"),
        "monitoring": {},
    },
    "http-proxies": {
        "func": lambda has_porto=True: build_http_proxies(has_porto),
        "monitoring": {
            "args": [True],
        },
        "grafana": {
            "args": [False]
        }
    },
    "cluster-resources": {
        "func": build_cluster_resources,
        "monitoring": {
            "args": [True],
        },
        "grafana": {
            "args": [False],
        },
    },
    "per-table-compaction": {
        "func": compaction.build_per_table_compaction,
        "monitoring": {},
    },
    "compaction-digest": {
        "func": compaction.build_compaction_digest,
        "monitoring": {},
    },
    "bundle-ui-user-load": {
        "func": build_bundle_ui_user_load,
        "monitoring": {},
        "grafana": {},
    },
    "bundle-ui-lsm": {
        "func": build_bundle_ui_lsm,
        "monitoring": {},
        "grafana": {},
    },
    "bundle-ui-cpu": {
        "func": build_bundle_ui_cpu,
        "monitoring": {
            "args": [True],
        },
        "grafana": {
            "args": [False],
        },
    },
    "bundle-ui-downtime": {
        "func": build_bundle_ui_downtime,
        "monitoring": {},
    },
    "bundle-ui-memory": {
        "func": build_bundle_ui_memory,
        "monitoring": {
            "args": [True]
        },
        "grafana": {
            "args": [False]
        },
    },
    "bundle-ui-network": {
        "func": build_bundle_ui_network,
        "monitoring": {},
        "grafana": {},
    },
    "bundle-ui-disk": {
        "func": build_bundle_ui_disk,
        "monitoring": {},
        "grafana": {},
    },
    "bundle-ui-resource": {
        "func": lambda has_porto=True: build_bundle_ui_resource_overview(has_porto),
        "monitoring": {
            "args": [True],
        },
        "grafana": {
            "args": [False],
        },
    },
    "bundle-ui-efficiency": {
        "func": build_bundle_ui_efficiency,
        "monitoring": {},
        "grafana": {},
    },
    "bundle-capacity-planning": {
        "func": build_bundle_capacity_planning,
        "monitoring": {},
    },
    "bundle-ui-rpc-proxy-overview": {
        "func": build_bundle_ui_rpc_resource_overview,
        "monitoring": {},
        "grafana": {},
    },
    "bundle-ui-rpc-proxy": {
        "func": build_bundle_rpc_proxy_dashboard,
        "monitoring": {
            "args": [True],
        },
        "grafana": {
            "args": [False]
        },
    },
    "bundle-ui-key-filter": {
        "func": build_bundle_ui_key_filter,
        "monitoring": {},
    },
    "key-filter": {
        "func": build_key_filter,
        "monitoring": {},
    },
    "bundle-ui-cache-and-filtration": {
        "func": build_bundle_ui_cache_and_filtration,
        "monitoring": {},
    },
    "master-global": {
        "func": build_master_global,
        "monitoring": {
            "args": [True, True],
        },
        "grafana": {
            "args": [False, False],
        },
    },
    "master-local": {
        "func": build_master_local,
        "monitoring": {},
        "grafana": {},
    },
    "master-node-tracker": {
        "func": build_master_node_tracker,
        "monitoring": {},
    },
    "master-cpu": {
        "func": build_master_cpu,
        "monitoring": {},
    },
    "master-merge-jobs": {
        "func": build_master_merge_jobs,
        "monitoring": {},
        "grafana": {},
    },
    "master-accounts": {
        "func": build_master_accounts,
        "monitoring": {},
        "grafana": {},
    },
    "sequoia-replicas": {
        "func": build_sequoia_replicas,
        "monitoring": {},
        "grafana": {"args": ["grafana"]},
    },
    "cypress-proxy": {
        "func": build_cypress_proxies,
        "monitoring": {},
    },
    "chyt-monitoring-test": {
        "func": build_chyt_monitoring,
        "monitoring": {},
    },
    "chyt-monitoring": {
        "func": build_chyt_monitoring,
        "monitoring": {},
    },
    "exe-nodes": {
        "func": build_exe_nodes,
        "monitoring": {},
        "grafana": {
            "args": ["grafana"],
        },
    },
    "data-nodes-common": {
        "func": build_data_nodes_common,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "data-node-local": {
        "func": build_data_node_local,
        "monitoring": {
            # has_porto = True
            "args": [True],
        },
        "grafana": {
            # has_porto = False
            "args": [False],
        },
    },
    "flow-general": {
        "func": flow.build_flow_general,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-diagnostics": {
        "func": flow.build_flow_diagnostics,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-event-time": {
        "func": flow.build_flow_event_time,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-controller": {
        "func": flow.build_flow_controller,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-worker": {
        "func": flow.build_flow_worker,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-computation": {
        "func": flow.build_flow_computation,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-message-transfering": {
        "func": flow.build_flow_message_transfering,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-one-worker": {
        "func": flow.build_flow_one_worker,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-state-cache": {
        "func": flow.build_flow_state_cache,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-companion-manager": {
        "func": flow.build_flow_companion_manager,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-distributed-throttler": {
        "func": flow.build_flow_distributed_throttler,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-key-visitor": {
        "func": flow.build_flow_key_visitor,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "flow-frontier-deduplication": {
        "func": flow.build_flow_frontier_deduplication,
        "monitoring": {
            "args": ["monitoring"],
        },
        "grafana": {
            "args": ["grafana"],
        },
    },
    "queue-metrics": {
        "func": queue_and_consumer_metrics.build_queue_metrics,
        "monitoring": {
            "args": ["monitoring"]
        },
        "grafana": {
            "args": ["grafana"]
        },
    },
    "queue-pass-metrics": {
        "func": queue_and_consumer_metrics.build_queue_pass_metrics,
        "monitoring": {
            "args": ["monitoring"]
        },
        "grafana": {
            "args": ["grafana"]
        },
    },
    "queue-consumer-metrics": {
        "func": queue_and_consumer_metrics.build_queue_consumer_metrics,
        "monitoring": {
            "args": ["monitoring"]
        },
        "grafana": {
            "args": ["grafana"]
        },
    },
    "queue-multi-consumer-metrics": {
        "func": queue_and_consumer_metrics.build_queue_multi_consumer_metrics,
        "monitoring": {
            "args": ["monitoring"]
        },
        "grafana": {
            "args": ["grafana"]
        },
    },
    "queue-consumer-pass-metrics": {
        "func": queue_and_consumer_metrics.build_queue_consumer_pass_metrics,
        "monitoring": {
            "args": ["monitoring"]
        },
        "grafana": {
            "args": ["grafana"]
        },
    },
    "user-load": {
        "func": build_user_load,
        "monitoring": {},
    },
    "queue-agent": {
        "func": queue_agent.build_dashboard,
        "monitoring": {
            "args": [
                True,  # has_porto
            ],
        },
    },
    "cluster-reference-workload-performance": {
        "func": build_cluster_reference_workload_performance,
        "monitoring": {},
    },
    "cluster-workloads": {
        "func": build_cluster_workloads,
        "monitoring": {},
    },
    "multimetric": {
        "func": table_dispersion.build,
        "monitoring": {},
    },
    "dynamic-table-replication": {
        "func": build_dynamic_table_replication,
        "monitoring": {},
    }
}


def main():
    run(dashboards)


if __name__ == "__main__":
    main()
