""" Note: the code if this script was vibe-coded using Claude Sonnet 3.5 """

from yt.wrapper import YtClient, escape_ypath_literal

import yt.yson as yson

import argparse
import sys
from typing import Dict, Set


ROOT_NAME = "<Root>"
SCHEDULER = "//sys/scheduler/orchid/scheduler"
UPDATE_OPTIONS = (
    "main_resource",
    "enable_step_function_for_gang_operations",
    "enable_fifo_children_reordering_for_guarantee_utilization",
    "enable_improved_fair_share_by_fit_factor_computation",
    "enable_improved_fair_share_by_fit_factor_computation_distribution_gap",
    "enable_fast_fifo_fair_share_by_fit_factor_computation",
)


def _get_single_allocation_operations(client: YtClient, operations: Dict) -> Set[str]:
    # The number of remaining slots does not tell us the original number of jobs.
    batch = client.create_batch_client()
    tasks = {
        op: batch.get(f"{SCHEDULER}/operations/{op}/task_names")
        for op, data in operations.items()
        if data["type"] == "vanilla" and not data["is_gang"]
    }
    batch.commit_batch()

    counts = {}
    for op, response in tasks.items():
        if not response.is_ok():
            raise RuntimeError("Cannot read vanilla task names for this snapshot")
        names = response.get_result()
        if len(names) == 1:
            task = escape_ypath_literal(names[0])
            counts[op] = batch.get(f"{SCHEDULER}/operations/{op}/spec/tasks/{task}/job_count")
    batch.commit_batch()
    if any(not count.is_ok() for count in counts.values()):
        raise RuntimeError("Cannot read vanilla job counts for this snapshot")
    return {op for op, count in counts.items() if count.get_result() == 1}


def _prepare_replay(client: YtClient, config: Dict, pools: Dict, operations: Dict) -> Dict:
    if config["main_resource"] != "gpu" or not config["enable_step_function_for_gang_operations"]:
        raise ValueError("Expected a GPU tree with gang step functions enabled")
    if config.get("enable_discrete_fair_share_redistribution", False):
        raise ValueError("Expected a step function baseline")
    if any(p.get("integral_guarantee_type", "none") != "none" for p in pools.values()):
        raise ValueError("Replay does not support integral guarantees")

    single_allocation = set()
    if config["consider_single_allocation_vanilla_operations_as_gang"]:
        single_allocation = _get_single_allocation_operations(client, operations)

    for op, data in operations.items():
        data["is_gang_like"] = data["is_gang"] or op in single_allocation

    options = {key: config[key] for key in UPDATE_OPTIONS}
    key = "compute_promised_guarantee_fair_share_for_leaf_pools"
    options[key] = config.get(key, False)
    return options


class TreeNode:
    def __init__(self, name, data, is_pool=True):
        self.name = name
        self.data = data
        self.is_pool = is_pool
        self.children = []
        self.parent = None


def build_tree(pools, operations):
    """Build tree structure from pools and operations data"""
    # Create nodes dictionary.
    nodes = {}

    # Create pool nodes.
    for pool_name, pool_data in pools.items():
        nodes[pool_name] = TreeNode(pool_name, pool_data, is_pool=True)

    # Set pool parents.
    for pool_name, pool_data in pools.items():
        parent_name = pool_data.get("parent")
        if parent_name and parent_name in nodes:
            nodes[pool_name].parent = nodes[parent_name]
            nodes[parent_name].children.append(nodes[pool_name])

    # Create operation nodes and link to pools
    for op_name, op_data in operations.items():
        pool_name = op_data.get("pool")
        op_node = TreeNode(op_name, op_data, is_pool=False)
        nodes[op_name] = op_node
        if pool_name and pool_name in nodes:
            op_node.parent = nodes[pool_name]
            nodes[pool_name].children.append(op_node)

    return nodes[ROOT_NAME]


def obfuscate_names(root):
    operation_index = 0
    pool_index = 0

    def dfs(node):
        nonlocal pool_index, operation_index
        if node.is_pool:
            if node.name != ROOT_NAME:
                node.name = "pool" + str(pool_index)
                pool_index += 1
        else:
            node.name = "operation" + str(operation_index)
            operation_index += 1

        for child in node.children:
            dfs(child)

    dfs(root)


def format_node(node):
    """Format node data as YSON string"""
    if node.is_pool:
        return {
            "type": "pool",
            "parent": None if node.name == ROOT_NAME else node.parent.name,
            "name": node.name,
            "mode": "fair_share" if node.name == ROOT_NAME else node.data["mode"],
            "strong_guarantee_resources": node.data.get("strong_guarantee_resources"),
            "total_fair_share": node.data["detailed_fair_share"]["total"],
            "weight": node.data["weight"],
            "resource_limits": node.data["resource_limits"] if node.name == ROOT_NAME else None,
        }
    else:
        return {
            "type": "operation",
            "name": node.name,
            "parent": node.parent.name,
            "resource_usage": node.data["resource_usage"],
            "resource_demand": node.data["resource_demand"],
            "total_fair_share": node.data["detailed_fair_share"]["total"],
            "operation_type": node.data["type"],
            "weight": node.data["weight"],
        }


def topological_sort(root):
    """Perform topological sort and return formatted YSON list"""
    result = []
    visited = set()

    def dfs(node):
        visited.add(node)
        for child in node.children:
            if child not in visited:
                dfs(child)
        result.append(node)

    dfs(root)
    return reversed(result)


def _format_replay_node(node: TreeNode) -> Dict:
    result = format_node(node)
    data = node.data
    result["resource_limits"] = data["resource_limits"]
    if node.is_pool:
        result.update(
            fifo_reordering=data.get(
                "fifo_children_reordering_for_guarantee_utilization_enabled", False
            ),
            priority_adjustment=data["priority_strong_guarantee_adjustment_enabled"],
            priority_donorship=data["priority_strong_guarantee_adjustment_donorship_enabled"],
        )
    else:
        result.update(
            is_gang_like=data["is_gang_like"],
            start_time=data["start_time"],
            best_allocation_share=data["best_allocation_share"],
        )
        if "fifo_index" in data:
            result["fifo_index"] = data["fifo_index"]
    return result


def main():
    parser = argparse.ArgumentParser(description="Export an anonymized scheduler pool tree")
    parser.add_argument("-c", "--cluster", type=str, required=True)
    parser.add_argument("-t", "--pool-tree", type=str, required=True)
    parser.add_argument("--benchmark", action="store_true", help="Include fair share replay inputs")
    args = parser.parse_args()

    client = YtClient(args.cluster)
    tree = f"{SCHEDULER}/scheduling_info_per_pool_tree/{escape_ypath_literal(args.pool_tree)}"
    # Both maps belong to the same fair share update. The dynamic operations map is opaque.
    snapshot = client.get(f"{tree}/fair_share_info")
    pools, operations = snapshot["pools"], snapshot["operations"]
    if args.benchmark:
        pools = {k: v for k, v in pools.items() if v["enabled"]}
        operations = {k: v for k, v in operations.items() if v["enabled"]}
        options = _prepare_replay(client, client.get(f"{tree}/config"), pools, operations)

    root = build_tree(pools, operations)
    obfuscate_names(root)
    nodes = topological_sort(root)
    if args.benchmark:
        elements = list(map(_format_replay_node, nodes))
        if len(elements) != len(pools) + len(operations):
            raise ValueError("Some enabled elements are unreachable from the root")
        yson.dump({"options": options, "elements": elements}, sys.stdout.buffer)
    else:
        yson.dump(list(map(format_node, nodes)), sys.stdout.buffer, yson_format="pretty")


if __name__ == "__main__":
    main()
