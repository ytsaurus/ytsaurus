"""
Per-cluster configuration constants for defragmentation.

Usage:
    from .configs import get_config
    config = get_config('seneca-klg', pods_df, pod_configurations)
"""

from .model.cluster import ClusterConfig

from pandas import DataFrame

from copy import deepcopy
from dataclasses import fields, replace
from typing import Optional
import math

HOST_FILTER = {
    "min_network_bandwidth": 1250000000,
    "require_one_of_neighbor_roles": ["ytexenode"],
    "forbid_neighbor_yt_node_tags": ["disable_hulk_allocations"],
}


# ---------------------------------------------------------------------------
# Per-cluster overrides
# ---------------------------------------------------------------------------

_CLUSTER_CONFIGS = {
    "seneca-bro": dict(
        yt_proxy="seneca-bro",
        antiaffinity={"yttabnode": 8, "ytrpcproxy": 8},
        data_node_network_guarantee=1500,
        min_sink_vcpu=4000,
        min_sink_memory=10240,
        min_sink_network=500 * 1024**2,
        memory_reserve_mib=2048,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "bro", "walle_project": "yp-iss-bro-yt-seneca-bro"}],
    ),
    'seneca-klg': dict(
        yt_proxy='seneca-klg',
        antiaffinity={'yttabnode': 8, 'ytrpcproxy': 8},
        data_node_network_guarantee=600,
        min_sink_vcpu=4000,
        min_sink_memory=10240,
        memory_reserve_mib=2048,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "klg", "walle_project": "yp-iss-klg-yt-seneca-klg"}],
    ),
    "seneca-moz": dict(
        yt_proxy="seneca-moz",
        antiaffinity={"yttabnode": 8, "ytrpcproxy": 10},
        data_node_network_guarantee=900,
        min_sink_vcpu=4000,
        min_sink_memory=10240,
        min_sink_network=50 * 1024**2,
        memory_reserve_mib=2048,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "moz", "walle_project": "yp-iss-moz-yt-seneca-moz"}],
    ),
    "seneca-nrg": dict(
        yt_proxy="seneca-nrg",
        antiaffinity={"yttabnode": 8, "ytrpcproxy": 10},
        data_node_network_guarantee=1500,
        min_sink_vcpu=4000,
        min_sink_memory=10240,
        min_sink_network=500 * 1024**2,
        memory_reserve_mib=2048,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "nrg", "walle_project": "yp-iss-nrg-yt-seneca-nrg"}],
    ),
    'seneca-sas': dict(
        yt_proxy='seneca-sas',
        antiaffinity={'yttabnode': 8, 'ytrpcproxy': 8},
        data_node_network_guarantee=700,
        min_sink_vcpu=1700,
        min_sink_memory=21200,
        memory_reserve_mib=2048,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "sas", "walle_project": "yp-iss-sas-yt-seneca-sas"}],
    ),
    'seneca-vla': dict(
        yt_proxy='seneca-vla',
        antiaffinity={'yttabnode': 8, 'ytrpcproxy': 10},
        data_node_network_guarantee=575,
        min_sink_vcpu=4000,
        min_sink_memory=21200,
        memory_reserve_mib=2048,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[
            {"yp_cluster": "vla", "walle_project": "yp-iss-vla-yt-seneca-vla"},
            {"yp_cluster": "ext", "walle_project": "yp-iss-sam-yt-seneca-vla"},
        ],
    ),
    'markov-klg': dict(
        yt_proxy='markov',
        antiaffinity={'yttabnode': 8, 'ytrpcproxy': 12},
        data_node_network_guarantee=600,
        min_sink_vcpu=3096,
        min_sink_memory=4096,
        memory_reserve_mib=10240,
        use_new_infra_tax=False,
        raise_network_limits=True,
        data_centers=[{"yp_cluster": "klg", "walle_project": "yp-iss-klg-yt-markov"}],
    ),
    'markov-sas': dict(
        yt_proxy='markov',
        antiaffinity={'yttabnode': 8, 'ytrpcproxy': 12},
        data_node_network_guarantee=600,
        min_sink_vcpu=3096,
        min_sink_memory=4096,
        memory_reserve_mib=10240,
        use_new_infra_tax=False,
        raise_network_limits=True,
        data_centers=[{"yp_cluster": "sas", "walle_project": "yp-iss-sas-yt-markov"}],
    ),
    'markov-vla': dict(
        yt_proxy='markov',
        antiaffinity={'yttabnode': 8, 'ytrpcproxy': 12},
        data_node_network_guarantee=600,
        min_sink_vcpu=3096,
        min_sink_memory=4096,
        memory_reserve_mib=10240,
        use_new_infra_tax=False,
        raise_network_limits=True,
        data_centers=[{"yp_cluster": "vla", "walle_project": "yp-iss-vla-yt-markov"}],
    ),
    'markov-ext': dict(
        yt_proxy='markov',
        antiaffinity={'yttabnode': 8, 'ytrpcproxy': 12},
        data_node_network_guarantee=600,
        min_sink_vcpu=3096,
        min_sink_memory=4096,
        memory_reserve_mib=10240,
        use_new_infra_tax=False,
        raise_network_limits=True,
        data_centers=[{"yp_cluster": "ext", "walle_project": "yp-iss-ext-yt-markov"}],
    ),
    'zeno': dict(
        yt_proxy='zeno',
        antiaffinity={'yttabnode': 8, 'ytrpcproxy': 8},
        data_node_network_guarantee=600,
        min_sink_vcpu=4000,
        min_sink_memory=8192,
        memory_reserve_mib=2000,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "vla", "walle_project": "yp-iss-vla-yt-zeno"}],
    ),
    "newton": dict(
        yt_proxy="newton",
        antiaffinity={"yttabnode": 8, "ytrpcproxy": 8},
        data_node_network_guarantee=1500,
        min_sink_vcpu=4000,
        min_sink_memory=8192,
        memory_reserve_mib=10240,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "mow", "walle_project": "yp-iss-mow-yt-newton"}],
    ),
    "freud": dict(
        yt_proxy="freud",
        antiaffinity={"yttabnode": 8, "ytrpcproxy": 8},
        data_node_network_guarantee=0,
        min_sink_vcpu=4000,
        min_sink_memory=5120,
        memory_reserve_mib=20000,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "ext", "walle_project": "yp-iss-vrz-yt-freud"}],
    ),
    "vanga-klg": dict(
        yt_proxy="vanga",
        antiaffinity={"yttabnode": 4, "ytrpcproxy": 1},
        data_node_network_guarantee=600,
        min_sink_vcpu=2000,
        min_sink_memory=10240,
        memory_reserve_mib=2048,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "klg", "walle_project": "yp-iss-klg-yt-vanga"}],
    ),
    "vanga-ext": dict(
        yt_proxy="vanga",
        antiaffinity={"yttabnode": 1, "ytrpcproxy": 1},
        data_node_network_guarantee=600,
        min_sink_vcpu=2000,
        min_sink_memory=10240,
        memory_reserve_mib=2048,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "ext", "walle_project": "yp-iss-ext-yt-vanga"}],
    ),
    "pythia": dict(
        yt_proxy="pythia",
        antiaffinity={"yttabnode": 12, "ytrpcproxy": 40},
        data_node_network_guarantee=600,
        min_sink_vcpu=4000,
        min_sink_memory=5120,
        memory_reserve_mib=2048,
        use_new_infra_tax=False,
        raise_network_limits=False,
        data_centers=[{"yp_cluster": "klg", "walle_project": "yp-iss-klg-yt-pythia"}],
    ),
}


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def get_config_overrides(cluster_name: str, config_overrides: Optional[dict] = None) -> dict:
    """Return named settings with explicit configuration fields replaced, without querying YT."""
    overrides = _CLUSTER_CONFIGS.get(cluster_name)
    if overrides is None:
        known = ', '.join(sorted(_CLUSTER_CONFIGS))
        raise ValueError(f"Unknown cluster {cluster_name!r}. Known clusters: {known}")

    if config_overrides is None:
        config_overrides = {}
    if not isinstance(config_overrides, dict):
        raise ValueError("Config overrides must be a JSON object")
    unknown = config_overrides.keys() - {field.name for field in fields(ClusterConfig)}
    if unknown:
        raise ValueError(f"Unknown config fields: {', '.join(sorted(unknown))}")
    return deepcopy({**overrides, **config_overrides})


def get_config(
    cluster_name: str,
    pods_df: DataFrame,
    pod_configurations: dict,
    *,
    config_overrides: Optional[dict] = None,
) -> ClusterConfig:
    """Return a ClusterConfig from collected pod sizes and per-cluster settings.

    Args:
        cluster_name: a key in _CLUSTER_CONFIGS.
        pods_df: pod resources, including yt_role and disk_capacity_gib.
        pod_configurations: collected tablet_node_sizes and rpc_proxy_sizes catalogs.
        config_overrides: ClusterConfig fields to replace in the named configuration.

    Raises:
        ValueError: if the cluster is not known.
    """
    overrides = get_config_overrides(cluster_name, config_overrides)

    capacities = pods_df.loc[
        pods_df["yt_role"].isin(("yttabnode", "ytrpcproxy")), "disk_capacity_gib"
    ]
    if capacities.empty:
        raise ValueError("Cannot determine disk capacity: no tablet nodes or RPC proxies loaded")
    if not all(math.isfinite(value) and value >= 0 for value in capacities):
        raise ValueError("Invalid pod disk capacity")
    disk_capacity = int(capacities.max() * 1024**3)

    yt_proxy = overrides["yt_proxy"]
    configurations = {}
    for attribute, role in (
        ("tablet_node_sizes", "yttabnode"),
        ("rpc_proxy_sizes", "ytrpcproxy"),
    ):
        sizes = pod_configurations[attribute]
        if not isinstance(sizes, dict):
            raise ValueError(f"{yt_proxy}: {attribute} must be a map")
        for name, size in sizes.items():
            if not isinstance(size, dict):
                raise ValueError(f"{yt_proxy}: {attribute}/{name} must be a map")
            guarantee = size.get("resource_guarantee")
            if not isinstance(guarantee, dict):
                raise ValueError(f"{yt_proxy}: {attribute}/{name} has no resource_guarantee")
            for resource in ("vcpu", "memory", "net_bytes"):
                value = guarantee.get(resource)
                if (not isinstance(value, (int, float)) or isinstance(value, bool)
                        or not math.isfinite(value) or value <= 0):
                    raise ValueError(f"{yt_proxy}: {attribute}/{name} has invalid {resource}")
            config_id = f"{role}_{name}"
            if config_id in configurations:
                raise ValueError(f"{yt_proxy}: duplicate configuration {config_id!r}")
            configurations[config_id] = {
                "config_name": name,
                "vcpu": guarantee["vcpu"],
                "memory": guarantee["memory"],
                "network": guarantee["net_bytes"],
                "disk_capacity": disk_capacity,
                "yt_role": role,
                "priority": len(configurations) + 1,
            }
    if not configurations:
        raise ValueError(f"{yt_proxy}: pod size catalogs are empty")

    config = ClusterConfig(
        data_centers=[dict(data_center) for data_center in overrides["data_centers"]],
        pod_configurations=configurations,
        antiaffinity=overrides['antiaffinity'],
        host_filter=HOST_FILTER,
        yt_proxy=overrides['yt_proxy'],
        remove_spare=True,
        data_node_network_guarantee=overrides['data_node_network_guarantee'],
        min_sink_vcpu=overrides['min_sink_vcpu'],
        min_sink_memory_mib=overrides['min_sink_memory'],
        min_sink_network=overrides.get('min_sink_network', ClusterConfig.min_sink_network),
        memory_reserve_mib=overrides['memory_reserve_mib'],
        use_new_infra_tax=overrides['use_new_infra_tax'],
        raise_network_limits=overrides['raise_network_limits'],
        random_seed=overrides.get('random_seed', ClusterConfig.random_seed),
        reserved_rack_count=overrides.get('reserved_rack_count', ClusterConfig.reserved_rack_count),
    )
    return replace(config, **deepcopy(config_overrides or {}))
