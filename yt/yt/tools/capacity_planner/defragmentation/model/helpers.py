"""Resource conversion and pod classification; stdlib only."""

from __future__ import annotations

from typing import TYPE_CHECKING, Dict, Optional

if TYPE_CHECKING:
    from .host import PodResources


def is_na(value) -> bool:
    """Like pd.isna but without pandas dependency."""
    if value is None:
        return True
    try:
        import math

        return isinstance(value, float) and math.isnan(value)
    except Exception:
        return False


def get_disk_bandwidth_from_storage_class(disk_storage_class: str) -> int:
    if disk_storage_class == 'hdd':
        return 10 * 1024**2
    elif disk_storage_class == 'ssd':
        return 50 * 1024**2
    else:
        raise ValueError(f"Unknown disk storage class: {disk_storage_class!r}")


def classify_pod(pod: PodResources, pod_configurations: Dict[str, dict]) -> Optional[str]:
    if pod.yt_role not in ('yttabnode', 'ytrpcproxy'):
        return None
    for config_id, cfg in pod_configurations.items():
        if (
            abs(pod.vcpu_guarantee - cfg['vcpu']) <= 100
            and abs(pod.memory_guarantee - cfg['memory']) <= 1024**3
            and abs(pod.network_guarantee - cfg['network']) <= 10 * 1024**2
            and pod.yt_role == cfg['yt_role']
        ):
            return config_id
    return None
