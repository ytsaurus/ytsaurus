"""Run ILP placement in system Python with the runtime PuLP and highspy packages."""

from ...lib.subprocess_runner import extract_resources_to_tmpdir, run_solver_subprocess
from ..model.cluster import Cluster

import os

_SCRIPTS_DIR: str | None = None

_RESOURCES = {
    "solver.py": "defrag_solver/placement/ilp_solver.py",
    "placement_helpers.py": "defrag_solver/placement/helpers.py",
    "cluster.py": "defrag_solver/model/cluster.py",
    "bundle_control.py": "defrag_solver/model/bundle_control.py",
    "host.py": "defrag_solver/model/host.py",
    "helpers.py": "defrag_solver/model/helpers.py",
}


def solve_placement_ilp(
    cluster: Cluster,
    pod_counts: dict,
    weights: dict,
    time_limit_sec: int = 3600,
    verbose: bool = True,
    greedy_placement: dict = None,
) -> tuple:
    """Return (success, extra pod counts, placement, gap) for a preprocessed cluster."""
    global _SCRIPTS_DIR
    if _SCRIPTS_DIR is None or not os.path.isfile(os.path.join(_SCRIPTS_DIR, "solver.py")):
        _SCRIPTS_DIR = extract_resources_to_tmpdir("defrag_solver_scripts_", _RESOURCES)
    return run_solver_subprocess(
        solver_path=os.path.join(_SCRIPTS_DIR, "solver.py"),
        payload={
            "cluster_dict": {
                "hosts": {name: host.to_dict() for name, host in cluster.hosts.items()},
            },
            "config_dict": cluster.config.to_dict(),
            "pod_counts": pod_counts,
            "weights": weights,
            "time_limit_sec": time_limit_sec,
            "verbose": verbose,
            "greedy_placement": greedy_placement,
        },
        verbose=verbose,
        failure_return=(False, {}, {}, None),
        log_tag="ilp_solver",
    )
