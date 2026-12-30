from yt_env_setup import (
    YTEnvSetup)
from yt_commands import (
    authors, extract_statistic_v2, extract_deprecated_statistic, get_statistics, print_debug,
    wait, wait_no_assert, with_breakpoint, wait_breakpoint, release_breakpoint,
    create, ls, get, create_pool, read_table, write_table,
    map, run_test_vanilla, run_sleeping_vanilla,
    update_pool_tree_config, update_scheduler_config, update_pool_tree_config_option,
    create_pool_tree, remove_pool_tree, set,
    set_node_banned)

from yt_helpers import read_structured_log, write_log_barrier

from yt.test_helpers import are_almost_equal

from yt.common import YtError

from collections import defaultdict
import time
import builtins
import math
import pytest
import shlex


##################################################################


class TestEventLog(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # Checks structured logs.
    NUM_MASTERS = 1
    NUM_NODES = 5
    NUM_SCHEDULERS = 1
    NUM_CONTROLLER_AGENTS = 1
    USE_PORTO = True

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "event_log": {
                "enable": True,
                "flush_period": 1000,
            },
            "accumulated_usage_log_period": 1000,
            "accumulated_resource_usage_update_period": 100,
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "event_log": {
                "enable": True,
                "flush_period": 1000,
            },
            "safe_online_node_count": 6
        },
    }

    LOG_WRITE_WAIT_TIME = 0.5

    @staticmethod
    def _check_keys(event, included_keys=None, excluded_keys=None):
        if included_keys is not None:
            for key in included_keys:
                assert key in event
        if excluded_keys is not None:
            for key in excluded_keys:
                assert key not in event

    @authors("ignat")
    def test_scheduler_event_log(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": "b"}])
        op = map(
            in_="//tmp/t1",
            out="//tmp/t2",
            command=(
                "cat && python3 -c 'import subprocess, sys; "
                "data = list(range(2 * 10**6)); "
                "subprocess.check_call([\"bash\", \"-c\", sys.argv[1]])' "
                + shlex.quote(with_breakpoint("BREAKPOINT"))
            ),
            track=False,
        )
        wait_breakpoint(op)

        def check_statistics(statistics, statistic_extractor, job_state="completed"):
            for key in (
                "user_job.cpu.user",
                "user_job.max_memory",
                "user_job.cumulative_memory_mb_sec",
                "job_proxy.cpu.user",
            ):
                value = statistic_extractor(statistics, key, job_state=job_state)
                assert value is not None and value > 0, key
            for key in ("user_job.block_io.bytes_read", "user_job.current_memory.rss"):
                assert statistic_extractor(statistics, key, job_state=job_state) is not None, key

        @wait_no_assert
        def check_running_statistics():
            statistics = get(op.get_path() + "/controller_orchid/progress/job_statistics_v2", default={})
            check_statistics(statistics, extract_statistic_v2, job_state="running")

        release_breakpoint()
        op.track()

        wait_no_assert(lambda: check_statistics(op.get_statistics(), extract_statistic_v2))
        wait_no_assert(lambda: check_statistics(get(op.get_path() + "/@progress/job_statistics"), extract_deprecated_statistic))

        @wait_no_assert
        def check():
            res = read_table("//sys/scheduler/event_log")
            event_types = builtins.set()
            for item in res:
                if item.get("operation_id") != op.id:
                    continue
                event_types.add(item["event_type"])
                if item["event_type"] == "job_completed":
                    stats = item["statistics"]
                    user_time = get_statistics(stats, "user_job.cpu.user")
                    # Job should burn enough cpu.
                    assert user_time is not None and user_time["sum"] > 0
                if item["event_type"] == "job_started":
                    limits = item["resource_limits"]
                    assert limits["cpu"] > 0
                    assert limits["user_memory"] > 0
                    assert limits["user_slots"] > 0
            assert {"operation_started", "job_started", "job_completed"} <= event_types

    @authors("ignat")
    def test_scheduler_event_log_buffering(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": "b"}])

        for node in ls("//sys/cluster_nodes"):
            set_node_banned(node, True, wait_for_master=False)

        time.sleep(2)
        op = map(track=False, in_="//tmp/t1", out="//tmp/t2", command="cat")
        time.sleep(2)

        for node in ls("//sys/cluster_nodes"):
            set_node_banned(node, False, wait_for_master=False)

        op.track()

        @wait_no_assert
        def check():
            try:
                res = read_table("//sys/scheduler/event_log")
            except YtError:
                assert False

            event_types = builtins.set([item["event_type"] for item in res])
            for event in [
                "scheduler_started",
                "operation_started",
                "operation_completed",
            ]:
                assert event in event_types

    @authors("ignat")
    def test_structured_event_log(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": "b"}])

        op = map(in_="//tmp/t1", out="//tmp/t2", command="cat")

        # Let's wait until scheduler dumps the information on our map operation
        @wait_no_assert
        def check_event_log():
            event_log = read_table("//sys/scheduler/event_log")
            for event in event_log:
                if event["event_type"] == "operation_completed" and event["operation_id"] == op.id:
                    return
            assert False

        event_log = read_table("//sys/scheduler/event_log")

        scheduler_log_file = self.path_to_run + "/logs/scheduler-0.json.log"
        scheduler_address = ls("//sys/scheduler/instances")[0]
        scheduler_barrier = write_log_barrier(scheduler_address)

        controller_agent_log_file = self.path_to_run + "/logs/controller-agent-0.json.log"
        controller_agent_address = ls("//sys/controller_agents/instances")[0]
        controller_agent_barrier = write_log_barrier(controller_agent_address)

        structured_log = read_structured_log(scheduler_log_file, to_barrier=scheduler_barrier,
                                             row_filter=lambda e: "event_type" in e)
        structured_log += read_structured_log(controller_agent_log_file, to_barrier=controller_agent_barrier,
                                              row_filter=lambda e: "event_type" in e)

        for normal_event in event_log:
            flag = False
            for structured_event in structured_log:

                def key(event):
                    return (
                        event["timestamp"],
                        event["event_type"],
                        event["operation_id"] if "operation_id" in event else "",
                    )

                if key(normal_event) == key(structured_event):
                    flag = True
                    break
            assert flag

    @authors("eshcherbin")
    @pytest.mark.parametrize("event_type", ["fair_share_info", "accumulated_usage_info"])
    def test_split_resource_info_events(self, event_type):
        event_id_key = "tree_snapshot_id" if event_type == "fair_share_info" else "accumulated_usage_info_event_id"
        batch_size_prefix = "max_event_log" if event_type == "fair_share_info" else "max_accumulated_usage_log"
        other_batch_size_prefix = "max_accumulated_usage_log" if event_type == "fair_share_info" else "max_event_log"

        def is_complete_split_event(events):
            if not events:
                return False
            for field in ("pools", "operations"):
                count = events[0][field + "_batch_count"]
                assert all(event[field + "_batch_count"] == count for event in events)
                indices = [event[field + "_batch_index"] for event in events if field in event]
                if sorted(indices) != list(range(count)):
                    return False
            return True

        def read_resource_info_events():
            event_log = read_table("//sys/scheduler/event_log", verbose=False)
            events_by_timestamp = defaultdict(list)
            events_by_id = defaultdict(list)
            for event in event_log:
                if event["event_type"] == event_type and event["tree_id"] == "default":
                    TestEventLog._check_keys(event, included_keys=["tree_id", "tree_snapshot_id", event_id_key])
                    events_by_timestamp[event["timestamp"]].append(event)
                    events_by_id[event[event_id_key]].append(event)

            return events_by_timestamp, events_by_id

        def read_latest_resource_info():
            events_by_timestamp, events_by_id = read_resource_info_events()
            if not events_by_timestamp:
                return None

            for events in events_by_timestamp.values():
                assert len(frozenset(e[event_id_key] for e in events)) == 1
            for events in events_by_id.values():
                assert len(frozenset(e["timestamp"] for e in events)) == 1
                assert len(frozenset(e["tree_snapshot_id"] for e in events)) == 1

            latest_event_id = events_by_timestamp[max(events_by_timestamp)][0][event_id_key]
            return events_by_id[latest_event_id]

        def check_events(expected_pools_batch_sizes, expected_operations_batch_sizes):
            events = read_latest_resource_info()
            if events is None:
                return False

            base_event_keys = ["pool_count", "resource_distribution_info"]
            pools_info_event_keys = ["pools", "pools_batch_index"]
            operations_info_event_keys = ["operations", "operations_batch_index"]

            expect_combined_event = event_type == "accumulated_usage_info" and \
                len(expected_pools_batch_sizes) <= 1 and len(expected_operations_batch_sizes) <= 1
            is_combined_event = len(events) == 1 and "pools" in events[0] and "operations" in events[0]
            if expect_combined_event != is_combined_event:
                return False
            if is_combined_event:
                event = events[0]
                TestEventLog._check_keys(event, excluded_keys=base_event_keys + [
                    "pools_batch_index", "operations_batch_index", "pools_batch_count", "operations_batch_count",
                ])
                return len(event["pools"]) == sum(expected_pools_batch_sizes) and \
                    len(event["operations"]) == sum(expected_operations_batch_sizes)

            if event_type == "accumulated_usage_info":
                for event in events:
                    TestEventLog._check_keys(event, included_keys=["pools_batch_count", "operations_batch_count"])
                if not is_complete_split_event(events):
                    return False
                if events[0]["pools_batch_count"] != len(expected_pools_batch_sizes) or \
                        events[0]["operations_batch_count"] != len(expected_operations_batch_sizes):
                    return False
                # Losing any batch, including the last one, must be detectable.
                for index in range(len(events)):
                    assert not is_complete_split_event(events[:index] + events[index + 1:])
                # An input boundary can split a pass; only the combined input is complete.
                for boundary in range(1, len(events)):
                    assert not is_complete_split_event(events[:boundary])
                    assert not is_complete_split_event(events[boundary:])
                assert is_complete_split_event(list(reversed(events)))

            base_event_count = 0
            actual_pool_batch_sizes = {}
            actual_operation_batch_sizes = {}
            pool_ids = builtins.set()
            operation_ids = builtins.set()
            for event in events:
                if "pools" in event:
                    TestEventLog._check_keys(event, included_keys=pools_info_event_keys, excluded_keys=base_event_keys + operations_info_event_keys)
                    assert event["pools_batch_index"] not in actual_pool_batch_sizes
                    assert pool_ids.isdisjoint(event["pools"])
                    pool_ids.update(event["pools"])
                    actual_pool_batch_sizes[event["pools_batch_index"]] = len(event["pools"])
                elif "operations" in event:
                    TestEventLog._check_keys(event, included_keys=operations_info_event_keys, excluded_keys=base_event_keys + pools_info_event_keys)
                    assert event["operations_batch_index"] not in actual_operation_batch_sizes
                    assert operation_ids.isdisjoint(event["operations"])
                    operation_ids.update(event["operations"])
                    actual_operation_batch_sizes[event["operations_batch_index"]] = len(event["operations"])
                else:
                    TestEventLog._check_keys(event, included_keys=base_event_keys, excluded_keys=pools_info_event_keys + operations_info_event_keys)
                    base_event_count += 1

            assert base_event_count == (1 if event_type == "fair_share_info" else 0)

            assert sorted(actual_pool_batch_sizes) == list(range(len(actual_pool_batch_sizes)))
            actual_pool_batch_sizes = [actual_pool_batch_sizes[batch_index]
                                       for batch_index in range(len(actual_pool_batch_sizes))]

            assert sorted(actual_operation_batch_sizes) == list(range(len(actual_operation_batch_sizes)))
            actual_operation_batch_sizes = [actual_operation_batch_sizes[batch_index]
                                            for batch_index in range(len(actual_operation_batch_sizes))]

            return expected_pools_batch_sizes == actual_pool_batch_sizes and \
                expected_operations_batch_sizes == actual_operation_batch_sizes

        wait(lambda: check_events([1], []))

        # Force pool-only split events to advertise zero operation batches.
        create_pool("empty_pool")
        update_pool_tree_config("default", {f"{batch_size_prefix}_pool_batch_size": 1})
        wait(lambda: check_events([1, 1], []))

        update_pool_tree_config("default", {
            f"{batch_size_prefix}_pool_batch_size": 2,
            f"{batch_size_prefix}_operation_batch_size": 4,
            f"{other_batch_size_prefix}_pool_batch_size": 1,
            f"{other_batch_size_prefix}_operation_batch_size": 1,
        })

        for _ in range(4):
            run_sleeping_vanilla()

        wait(lambda: check_events([2, 1], [4]))

        update_pool_tree_config("default", {f"{batch_size_prefix}_pool_batch_size": 3})
        wait(lambda: check_events([3], [4]))

        update_pool_tree_config("default", {
            f"{batch_size_prefix}_operation_batch_size": 3,
        })

        wait(lambda: check_events([3], [3, 1]))

        update_pool_tree_config("default", {
            f"{batch_size_prefix}_pool_batch_size": 1,
        })

        wait(lambda: check_events([1, 1, 1], [3, 1]))

        update_pool_tree_config("default", {
            f"{batch_size_prefix}_operation_batch_size": 4,
        })

        wait(lambda: check_events([1, 1, 1], [4]))

        update_pool_tree_config("default", {
            f"{batch_size_prefix}_pool_batch_size": 1_000_000,
            f"{batch_size_prefix}_operation_batch_size": 1_000_000,
        })

        wait(lambda: check_events([3], [4]))

    @authors("omgronny")
    def test_nodes_info(self):
        def read_latest_nodes_info_events():
            event_log = read_table("//sys/scheduler/event_log", verbose=False)
            events_by_tree_id = {}
            for event in event_log:
                if event["event_type"] == "nodes_info":
                    TestEventLog._check_keys(event, included_keys=["tree_id", "nodes"])
                    if event["tree_id"] not in events_by_tree_id or \
                            events_by_tree_id[event["tree_id"]]["timestamp"] < event["timestamp"]:
                        events_by_tree_id[event["tree_id"]] = event
            return events_by_tree_id

        all_nodes = ls("//sys/cluster_nodes")
        for i, node in enumerate(all_nodes):
            if i <= len(all_nodes) / 2:
                set("//sys/cluster_nodes/{}/@user_tags".format(node), ["tagA"])
            else:
                set("//sys/cluster_nodes/{}/@user_tags".format(node), ["tagB"])
        update_pool_tree_config_option(tree="default", option="node_tag_filter", value="default")

        create_pool_tree("treeA", config={"node_tag_filter": "tagA"})
        create_pool_tree("treeB", config={"node_tag_filter": "tagB"})

        create_pool("poolA", pool_tree="treeA")
        create_pool("poolB", pool_tree="treeB")

        update_scheduler_config("nodes_info_logging_period", 500)

        for _ in range(4):
            run_sleeping_vanilla(spec={
                "pool": "poolA",
                "pool_trees": ["treeA"],
            })
            run_sleeping_vanilla(spec={
                "pool": "poolB",
                "pool_trees": ["treeB"],
            })

        @wait_no_assert
        def check_nodes_info():
            nodes_info = read_latest_nodes_info_events()
            assert "treeA" in nodes_info
            assert "treeB" in nodes_info

            for node_info in nodes_info["treeA"]["nodes"].values():
                assert "tagA" in node_info["tags"]
                assert node_info["tree"] == "treeA"

            for node_info in nodes_info["treeB"]["nodes"].values():
                assert "tagB" in node_info["tags"]
                assert node_info["tree"] == "treeB"

        remove_pool_tree("treeA")
        remove_pool_tree("treeB")

    @authors("omgronny")
    def test_split_nodes_info_in_tree(self):
        def read_latest_nodes_info_events(tree_id, events_count):
            event_log = read_table("//sys/scheduler/event_log", verbose=False)
            events = []
            for event in event_log:
                if event["event_type"] == "nodes_info":
                    TestEventLog._check_keys(event, included_keys=["tree_id", "nodes"])
                    if event["tree_id"] == tree_id:
                        events.append(event)

            return sorted(events, reverse=True, key=lambda event: event["timestamp"])[:events_count]

        update_scheduler_config("nodes_info_logging_period", 500)

        max_event_log_node_batch_size = 2
        update_scheduler_config("max_event_log_node_batch_size", max_event_log_node_batch_size)

        for _ in range(10):
            run_sleeping_vanilla()

        @wait_no_assert
        def check_nodes_info():
            batch_count = math.ceil(TestEventLog.NUM_NODES / max_event_log_node_batch_size)
            nodes_infos = read_latest_nodes_info_events("default", batch_count)

            assert len(nodes_infos) == batch_count
            assert len(frozenset([event["nodes_info_event_id"] for event in nodes_infos])) == 1

            nodes_batch_indices = []
            total_nodes = 0
            for nodes_info in nodes_infos:
                nodes_batch_indices.append(nodes_info["nodes_batch_index"])
                assert len(nodes_info["nodes"]) <= max_event_log_node_batch_size
                assert nodes_info["tree_id"] == "default"
                for node_info in nodes_info["nodes"].values():
                    assert node_info["tree"] == "default"
                    total_nodes += 1
            assert total_nodes == TestEventLog.NUM_NODES
            assert sorted(nodes_batch_indices) == list(range(len(nodes_infos)))

    @authors("ignat")
    def test_accumulated_usage(self):
        create_pool("parent_pool", pool_tree="default")
        create_pool("test_pool", pool_tree="default", parent_name="parent_pool")

        scheduler_address = ls("//sys/scheduler/instances")[0]
        from_barrier = write_log_barrier(scheduler_address)

        op = run_test_vanilla("sleep 5.2", pool="test_pool", track=True)

        scheduler_log_file = self.path_to_run + "/logs/scheduler-0.json.log"

        time.sleep(self.LOG_WRITE_WAIT_TIME)

        to_barrier = write_log_barrier(scheduler_address)

        structured_log = read_structured_log(scheduler_log_file, from_barrier=from_barrier, to_barrier=to_barrier,
                                             row_filter=lambda e: "event_type" in e)

        found_accumulated_usage_event_with_op = False
        accumulated_fair_resources = 0.0
        accumulated_usage = 0.0
        accumulated_usage_deficit = 0.0
        for event in structured_log:
            if event["event_type"] == "accumulated_usage_info":
                assert event["tree_id"] == "default"
                assert "pools" in event
                assert "test_pool" in event["pools"]
                assert "parent_pool" in event["pools"]
                assert event["pools"]["test_pool"]["parent"] == "parent_pool"
                assert event["pools"]["parent_pool"]["parent"] == "<Root>"

                assert "operations" in event
                if op.id in event["operations"]:
                    found_accumulated_usage_event_with_op = True
                    assert event["operations"][op.id]["pool"] == "test_pool"
                    assert event["operations"][op.id]["user"] == "root"
                    assert event["operations"][op.id]["operation_type"] == "vanilla"
                    accumulated_fair_resources += event["operations"][op.id]["accumulated_resource_distribution"]["fair_resources"]["cpu"]
                    accumulated_usage += event["operations"][op.id]["accumulated_resource_distribution"]["usage"]["cpu"]
                    accumulated_usage_deficit += event["operations"][op.id]["accumulated_resource_distribution"]["usage_deficit"]["cpu"]

            if event["event_type"] == "operation_completed":
                assert event["operation_id"] == op.id
                assert event["scheduling_info_per_tree"]["default"]["pool"] == "test_pool"
                assert event["scheduling_info_per_tree"]["default"]["ancestor_pools"] == ["parent_pool", "test_pool"]
                accumulated_fair_resources += event["accumulated_resource_distribution_per_tree"]["default"]["fair_resources"]["cpu"]
                accumulated_usage += event["accumulated_resource_distribution_per_tree"]["default"]["usage"]["cpu"]
                accumulated_usage_deficit += event["accumulated_resource_distribution_per_tree"]["default"]["usage_deficit"]["cpu"]

        assert found_accumulated_usage_event_with_op

        assert accumulated_fair_resources >= 5.0
        assert accumulated_usage >= 5.0
        assert are_almost_equal(accumulated_usage_deficit, accumulated_fair_resources - accumulated_usage)

    @authors("renadeen")
    def test_accumulated_usage_deficit(self):
        scheduler_address = ls("//sys/scheduler/instances")[0]
        from_barrier = write_log_barrier(scheduler_address)

        nodes = ls("//sys/cluster_nodes")

        print_debug(nodes)
        print_debug(get("//sys/cluster_nodes/{}/orchid/exec_node/job_resource_manager/resource_limits".format(nodes[0])))

        op = run_test_vanilla(":", pool="test_pool", task_patch={"cpu_limit": 2}, track=False)
        op.wait_for_state("running")

        time.sleep(5)

        op.abort()

        scheduler_log_file = self.path_to_run + "/logs/scheduler-0.json.log"

        time.sleep(self.LOG_WRITE_WAIT_TIME)

        to_barrier = write_log_barrier(scheduler_address)

        structured_log = read_structured_log(scheduler_log_file, from_barrier=from_barrier, to_barrier=to_barrier,
                                             row_filter=lambda e: "event_type" in e)

        found_accumulated_usage_event_with_op = False
        found_aborted_event = False
        accumulated_fair_resources = 0.0
        accumulated_usage = 0.0
        accumulated_usage_deficit = 0.0
        for event in structured_log:
            if event["event_type"] == "accumulated_usage_info":
                assert "operations" in event
                if op.id in event["operations"]:
                    found_accumulated_usage_event_with_op = True
                    accumulated_fair_resources += event["operations"][op.id]["accumulated_resource_distribution"]["fair_resources"]["cpu"]
                    accumulated_usage += event["operations"][op.id]["accumulated_resource_distribution"]["usage"]["cpu"]
                    accumulated_usage_deficit += event["operations"][op.id]["accumulated_resource_distribution"]["usage_deficit"]["cpu"]

            if event["event_type"] == "operation_aborted":
                assert event["operation_id"] == op.id
                accumulated_fair_resources += event["accumulated_resource_distribution_per_tree"]["default"]["fair_resources"]["cpu"]
                accumulated_usage += event["accumulated_resource_distribution_per_tree"]["default"]["usage"]["cpu"]
                accumulated_usage_deficit += event["accumulated_resource_distribution_per_tree"]["default"]["usage_deficit"]["cpu"]
                found_aborted_event = True

        assert found_accumulated_usage_event_with_op
        assert found_aborted_event

        assert accumulated_fair_resources >= 5.0
        assert accumulated_usage == 0.0
        assert accumulated_usage_deficit >= 5.0

    @authors("ignat")
    def test_trimmed_annotations(self):
        scheduler_address = ls("//sys/scheduler/instances")[0]
        from_barrier = write_log_barrier(scheduler_address)

        op = run_test_vanilla(
            "sleep 1",
            pool="test_pool",
            spec={
                "annotations": {
                    "tag": "my_value",
                    "long_key": "x" * 200,
                    "nested_tag": {"key": "value"},
                }
            },
            track=True)

        time.sleep(1)

        scheduler_log_file = self.path_to_run + "/logs/scheduler-0.json.log"
        to_barrier = write_log_barrier(scheduler_address)

        structured_log = read_structured_log(scheduler_log_file, from_barrier=from_barrier, to_barrier=to_barrier,
                                             row_filter=lambda e: "event_type" in e)

        for event in structured_log:
            if event["event_type"] == "operation_completed":
                assert event["operation_id"] == op.id
                assert event["trimmed_annotations"]["tag"] == "my_value"
                assert len(event["trimmed_annotations"]["long_key"]) <= 150
                assert "nested_tag" not in event["trimmed_annotations"]
