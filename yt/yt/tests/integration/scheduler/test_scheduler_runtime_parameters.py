from yt_env_setup import (
    YTEnvSetup,
    Restarter,
    SCHEDULERS_SERVICE,
    CONTROLLER_AGENTS_SERVICE,
)

from yt_commands import (
    authors, raises_yt_error, wait, wait_no_assert, ls, get, set, remove,
    exists, create_user, print_debug, update_pool_tree_config_option,
    create_pool, add_member, map, run_test_vanilla, run_sleeping_vanilla,
    update_op_parameters, create_test_tables, execute_command, make_ace,
    abort_job, with_breakpoint, wait_breakpoint, release_breakpoint)

from yt_scheduler_helpers import (
    scheduler_orchid_pool_path, scheduler_orchid_default_pool_tree_path,
    scheduler_orchid_operation_path, scheduler_new_orchid_pool_tree_path)
from yt_helpers import create_custom_pool_tree_with_one_node
import yt_error_codes

from yt.test_helpers import are_almost_equal
from yt.common import YtError, YtResponseError
import yt.yson as yson

import io
import pytest
import gzip
import zstandard as zstd
import time

##################################################################


class TestRuntimeParameters(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "fair_share_update_period": 100,
            "operations_update_period": 10,
            "pool_change_is_allowed": True,
            "watchers_update_period": 100,  # Update pools configuration period
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {"controller_agent": {"snapshot_period": 1000}}

    @authors("renadeen")
    def test_update_runtime_parameters(self):
        create_test_tables()

        op = map(
            command="sleep 100",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={"weight": 5, "annotations": {"foo": "abc"}},
            track=False,
        )
        wait(lambda: op.get_state() == "running", iter=10)

        wait(lambda: op.get_runtime_progress("scheduling_info_per_pool_tree/default/weight", 0.0) == 5.0)

        annotations_path = op.get_path() + "/@runtime_parameters/annotations"
        if self.DELTA_SCHEDULER_CONFIG["scheduler"].get("enable_heavy_runtime_parameters", False):
            annotations_path = op.get_path() + "/@heavy_runtime_parameters/annotations"

        assert get(annotations_path) == {"foo": "abc"}

        update_op_parameters(
            op.id,
            parameters={
                "scheduling_options_per_pool_tree": {"default": {"weight": 3.0, "resource_limits": {"user_slots": 0}}},
                "annotations": {
                    "foo": "bar",
                },
            },
        )

        default_tree_parameters_path = op.get_path() + "/@runtime_parameters/scheduling_options_per_pool_tree/default"

        wait(lambda: are_almost_equal(get(default_tree_parameters_path + "/weight"), 3.0))
        wait(lambda: get(default_tree_parameters_path + "/resource_limits/user_slots") == 0)

        wait(lambda:
             are_almost_equal(op.get_runtime_progress("scheduling_info_per_pool_tree/default/weight", 0.0), 3.0))
        # wait() is essential since resource limits are copied from runtime parameters only during fair-share update.
        wait(lambda:
             op.get_runtime_progress("scheduling_info_per_pool_tree/default/resource_limits/user_slots", 0) == 0,
             iter=5)
        wait(lambda: get(annotations_path) == {"foo": "bar"})

        with Restarter(self.Env, SCHEDULERS_SERVICE):
            pass

        op.ensure_running()

        wait(lambda:
             are_almost_equal(op.get_runtime_progress("scheduling_info_per_pool_tree/default/weight", 0.0), 3.0))
        # wait() is essential since resource limits are copied from runtime parameters only during fair-share update.
        wait(lambda:
             op.get_runtime_progress("scheduling_info_per_pool_tree/default/resource_limits/user_slots", None) == 0,
             iter=5)
        wait(lambda: get(annotations_path) == {"foo": "bar"})

    @authors("yaishenka")
    @pytest.mark.parametrize("resource", ["user_slots", "cpu", "network", "memory", "gpu"])
    def test_invalid_runtime_resource_limits(self, resource):
        initial_limit = {"cpu": 1.0, "memory": 1024 ** 3}.get(resource, 1)
        op = run_sleeping_vanilla(spec={
            "scheduling_options_per_pool_tree": {
                "default": {"resource_limits": {resource: initial_limit}},
            },
        })
        op.ensure_running()

        limits_path = (
            op.get_path() + "/@runtime_parameters/scheduling_options_per_pool_tree/default"
            + "/resource_limits"
        )
        wait(lambda: get(limits_path + "/" + resource) == initial_limit)
        orchid_resource = "user_memory" if resource == "memory" else resource
        orchid_limit_path = (
            scheduler_orchid_operation_path(op.id) + "/resource_limits/" + orchid_resource
        )
        tree_path = scheduler_new_orchid_pool_tree_path("default")
        wait(lambda: get(tree_path + "/node_count") == self.NUM_NODES)
        tree_limit = get(tree_path + "/resource_limits/" + orchid_resource)
        initial_effective_limit = min(initial_limit, tree_limit)
        wait(lambda: get(orchid_limit_path, default=None) == initial_effective_limit)

        overflow = {
            "cpu": 92233720368547760.0,
            "memory": yson.YsonUint64(2 ** 63),
        }.get(resource, 2 ** 31)
        for value in [float("inf"), float("-inf"), float("nan"), -1, 1e100, overflow]:
            with raises_yt_error(resource):
                update_op_parameters(op.id, parameters={
                    "scheduling_options_per_pool_tree": {
                        "default": {"resource_limits": {resource: value}},
                    },
                })
            assert get(limits_path + "/" + resource) == initial_limit
            assert get(orchid_limit_path) == initial_effective_limit

        valid_limit = 0.5 if resource == "cpu" else 0
        update_op_parameters(op.id, parameters={
            "scheduling_options_per_pool_tree": {
                "default": {"resource_limits": {resource: valid_limit}},
            },
        })
        wait(lambda: get(limits_path + "/" + resource) == valid_limit)
        wait(lambda: get(orchid_limit_path) == valid_limit)
        op.ensure_running()

    @authors("yaishenka")
    @pytest.mark.parametrize("per_tree", [False, True])
    def test_invalid_initial_cpu_limits(self, per_tree):
        for cpu in [float("inf"), float("-inf"), float("nan"), -1.0, 1e100, 92233720368547760.0]:
            spec = {"resource_limits": {"cpu": cpu}}
            if per_tree:
                spec = {"scheduling_options_per_pool_tree": {"default": spec}}
            with raises_yt_error("cpu"):
                run_sleeping_vanilla(spec=spec)

    @authors("renadeen")
    def test_change_pool_of_default_pooltree(self):
        create_pool("initial_pool")
        create_pool("changed_pool")

        op = run_sleeping_vanilla(spec={"pool": "initial_pool"})

        wait(lambda: op.get_state() == "running", iter=10)

        update_op_parameters(op.id, parameters={"pool": "changed_pool"})

        wait(lambda: op.get_runtime_progress("scheduling_info_per_pool_tree/default/pool") == "changed_pool")

    @authors("renadeen", "ignat")
    def test_running_operation_counts_on_change_pool(self):
        create_pool("initial_pool")
        create_pool("changed_pool")

        op = run_sleeping_vanilla(spec={"pool": "initial_pool"})
        wait(lambda: op.get_state() == "running", iter=10)

        wait(lambda: get(scheduler_orchid_pool_path("initial_pool") + "/running_operation_count") == 1)
        wait(lambda: get(scheduler_orchid_pool_path("changed_pool") + "/running_operation_count") == 0)

        update_op_parameters(op.id, parameters={"pool": "changed_pool"})

        wait(lambda: get(scheduler_orchid_pool_path("initial_pool") + "/running_operation_count") == 0)
        wait(lambda: get(scheduler_orchid_pool_path("changed_pool") + "/running_operation_count") == 1)

    @authors("renadeen")
    def test_change_pool_of_multitree_operation(self):
        create_custom_pool_tree_with_one_node("custom")
        create_pool("default_pool")
        create_pool("custom_pool1", pool_tree="custom")
        create_pool("custom_pool2", pool_tree="custom")

        op = run_sleeping_vanilla(
            spec={
                "pool_trees": ["default", "custom"],
                "scheduling_options_per_pool_tree": {
                    "default": {"pool": "default_pool"},
                    "custom": {"pool": "custom_pool1"},
                },
            }
        )

        wait(lambda: op.get_state() == "running", iter=10)

        update_op_parameters(
            op.id,
            parameters={"scheduling_options_per_pool_tree": {"custom": {"pool": "custom_pool2"}}},
        )

        wait(lambda: op.get_runtime_progress("scheduling_info_per_pool_tree/custom/pool") == "custom_pool2")

    @authors("renadeen")
    def test_operation_count_validation_on_change_pool(self):
        create_pool("initial_pool")
        create_pool("full_pool", attributes={"max_running_operation_count": 0})

        op = run_sleeping_vanilla(spec={"pool": "initial_pool"})
        wait(lambda: op.get_state() == "running")

        with raises_yt_error("Max running operation count in pool"):
            update_op_parameters(op.id, parameters={"pool": "full_pool"})

        wait(lambda: op.get_runtime_progress("scheduling_info_per_pool_tree/default/pool") == "initial_pool")

    @authors("renadeen")
    def test_pool_name_validation_on_change_pool_to_ephemeral(self):
        op = run_sleeping_vanilla(spec={"pool": "ephemeral"})
        wait(lambda: op.get_state() == "running")

        with raises_yt_error("Pool name .* must match regular expression .*"):
            update_op_parameters(op.id, parameters={"scheduling_options_per_pool_tree": {
                "default": {"pool": "ephemeral$subpool"}}
            })

        wait(lambda: op.get_runtime_progress("scheduling_info_per_pool_tree/default/pool") == "ephemeral")

    @authors("renadeen")
    def test_change_pool_during_prepare_phase_bug(self):
        create_pool("source")
        create_pool("target")
        op = run_test_vanilla(":", spec={"pool": "source", "testing": {"delay_inside_prepare": 3000}})
        wait(lambda: op.get_state() == "preparing", sleep_backoff=0.1)
        update_op_parameters(op.id, parameters={"pool": "target"})
        assert op.get_state() == "preparing"
        # YT-11311: core was in MaterializeOperation.
        op.track()

    @authors("renadeen")
    def test_change_pool_of_pending_operation_crash(self):
        # YT-12147:
        # 1. There are two pools: parent and child.
        # 2. Parent reached running_operation_count limit.
        # 3. Run operation in child pool. It became pending due to the limit at parent.
        # 4. Issue command to move operation to parent pool.
        # 5. Validation was obliged to check that operation can be instantly run at new pool
        # (i.e. there is no operation count violation at new pool).
        # 6. But validation skipped common prefix of pools due to expectation
        #    that operation counts won't change on common prefix.
        # 7. After performing pool change crash is caused by YT_VERIFY
        #    which enforces that operation will immediately become running.

        create_pool("parent", attributes={"max_running_operation_count": 0})
        create_pool("child", parent_name="parent")

        op = run_test_vanilla(":", spec={"pool": "child"})
        op.wait_for_state("pending")

        with raises_yt_error("Max running operation count in pool"):
            # core was in TPoolTree::ChangeOperationPool.
            update_op_parameters(op.id, parameters={"pool": "parent"})

    @authors("renadeen")
    def test_change_pool_of_pending_operation_hang(self):
        # YT-11479:
        # 1. Operation is pending due to running operation count limit in pool.
        # 2. Change operation pool to pool with available running operation count.
        # 3. Operation is removed from violating pool and from queue of waiting operations.
        # 4. Operation attached to new pool but nobody bothers to activate operation (call OnOperationReadyInTree).
        # 5. Operation is hung forever.

        create_pool("free")
        create_pool("busy", attributes={"max_running_operation_count": 0})

        op = run_test_vanilla(":", spec={"pool": "busy"})
        op.wait_for_state("pending")

        update_op_parameters(op.id, parameters={"pool": "free"})
        op.track()

    @authors("eshcherbin")
    def test_change_pool_max_operation_count_exceeded(self):
        # YT-14547:
        # 1. Operation is running in pool.
        # 2. Change operation pool to pool with available running operation count.
        # 3. At the same time change max_running_operation_count in target pool to 0.
        # 4. Due to WaitFor`s after validation we can attach operation to pool with 0 limit.
        # 5. Later in the TPoolTree::ChangeOperationPool we crash as operation is supposed to run after change pool
        # but cannot due to limit violation.

        create_pool("free")
        create_pool("busy", attributes={"max_running_operation_count": 1})

        op = run_sleeping_vanilla(spec={
            "pool": "free",
            "testing": {
                "delay_inside_validate_runtime_parameters": 5000
            }
        })
        op.wait_for_state("running")

        response = execute_command(
            "update_op_parameters",
            {
                "operation_id": op.id,
                "parameters": {"pool": "busy"}
            },
            return_response=True)

        time.sleep(1.5)
        set("//sys/pools/busy/@max_running_operation_count", 0)

        response.wait()
        assert not response.is_ok()
        error = YtResponseError(response.error())
        assert error.contains_text("Max running operation count in pool \"busy\" of tree \"default\" is violated")

    @authors("omgronny")
    @pytest.mark.parametrize("slot_index_source", ["slot_index_per_pool_tree", "scheduling_attributes_per_pool_tree"])
    def test_change_pool_slot_index_in_cypress(self, slot_index_source):
        create_pool("first")
        create_pool("second")

        first_ops = []
        second_ops = []
        for _ in range(2):
            first_ops.append(run_sleeping_vanilla(spec={"pool": "first"}))
        for _ in range(5):
            second_ops.append(run_sleeping_vanilla(spec={"pool": "second"}))
        second_ops[-1].wait_for_state("running")

        def get_slot_index(op):
            if slot_index_source == "slot_index_per_pool_tree":
                return get(op.get_path() + "/@slot_index_per_pool_tree/default")
            else:
                return get(op.get_path() + "/@scheduling_attributes_per_pool_tree/default/slot_index")

        op = run_sleeping_vanilla(spec={"pool": "first"})
        op.wait_for_state("running")
        wait(lambda: get_slot_index(op) == 2)

        update_op_parameters(op.id, parameters={"pool": "second"})
        wait(lambda: get_slot_index(op) == 5)

        update_op_parameters(op.id, parameters={"pool": "first"})
        wait(lambda: get_slot_index(op) == 2)

    @authors("eshcherbin")
    def test_change_pool_slot_index_conflict(self):
        # YT-15199

        create_pool("first")
        create_pool("second")

        first_ops = []
        second_ops = []
        for _ in range(2):
            first_ops.append(run_sleeping_vanilla(spec={"pool": "first"}))
        for _ in range(5):
            second_ops.append(run_sleeping_vanilla(spec={"pool": "second"}))
        second_ops[-1].wait_for_state("running")

        def get_slot_index(op):
            return op.get_runtime_progress("scheduling_info_per_pool_tree/default/slot_index")

        op1 = run_sleeping_vanilla(spec={"pool": "first"})
        op1.wait_for_state("running")
        wait(lambda: get_slot_index(op1) == 2)

        op2 = run_sleeping_vanilla(spec={"pool": "first"})
        op2.wait_for_state("running")
        wait(lambda: get_slot_index(op2) == 3)

        update_op_parameters(op1.id, parameters={"pool": "second"})
        wait(lambda: get_slot_index(op1) == 5)

        update_op_parameters(op2.id, parameters={"pool": "second"})
        wait(lambda: get_slot_index(op2) == 6)

        update_op_parameters(op2.id, parameters={"pool": "first"})
        wait(lambda: get_slot_index(op2) in [2, 3])

        update_op_parameters(op1.id, parameters={"pool": "first"})
        wait(lambda: get_slot_index(op1) in [2, 3] and get_slot_index(op1) != get_slot_index(op2))

    @authors("renadeen")
    def test_no_pool_validation_on_change_weight(self):
        create_pool("test_pool")
        op = run_sleeping_vanilla(spec={"pool": "test_pool"})
        op.wait_for_state("running")

        set("//sys/pools/test_pool/@max_operation_count", 0)
        set("//sys/pools/test_pool/@max_running_operation_count", 0)

        orchid_pools = scheduler_orchid_default_pool_tree_path() + "/pools"
        wait(lambda: get(orchid_pools + "/test_pool/max_running_operation_count") == 0)

        # assert this doesn't fail
        update_op_parameters(op.id, parameters={"weight": 2})

    @authors("eshcherbin")
    def test_schedule_in_single_tree(self):
        create_custom_pool_tree_with_one_node("other")
        create_pool("pool1", pool_tree="other")
        create_pool("pool2", pool_tree="other")
        create_pool("pool1")
        create_pool("pool2")

        op = run_sleeping_vanilla(
            spec={
                "pool_trees": ["default", "other"],
                "scheduling_options_per_pool_tree": {
                    "default": {"pool": "pool1"},
                    "custom": {"pool": "pool1"},
                },
                "schedule_in_single_tree": True,
            }
        )

        op.wait_for_state("running")

        erased_tree = get(op.get_path() + "/@runtime_parameters/erased_trees")[0]
        chosen_tree = "default" if erased_tree == "other" else "other"
        parameters = {"scheduling_options_per_pool_tree": {chosen_tree: {"pool": "pool2"}}}
        update_op_parameters(op.id, parameters=parameters)

        wait(lambda: op.get_runtime_progress("scheduling_info_per_pool_tree/default/pool") == "pool2")

    @authors("eshcherbin")
    def test_forbidden_during_materialization(self):
        create_pool("initial_pool")
        create_pool("changed_pool")

        op = run_sleeping_vanilla(
            spec={
                "pool": "initial_pool",
                "testing": {"delay_inside_materialize": 10000},
            }
        )

        wait(lambda: op.get_state() == "materializing", iter=10)

        with raises_yt_error("Operation runtime parameters update is forbidden"):
            update_op_parameters(op.id, parameters={"pool": "changed_pool"})

        op.abort()

    @authors("eshcherbin")
    def test_forbidden_during_revival(self):
        create_pool("initial_pool")
        create_pool("changed_pool")

        op = run_sleeping_vanilla(
            spec={
                "pool": "initial_pool",
                "testing": {"delay_inside_register_jobs_from_revived_operation": 10000},
            }
        )

        op.wait_for_fresh_snapshot()

        with Restarter(self.Env, CONTROLLER_AGENTS_SERVICE):
            pass

        wait(lambda: op.get_state() in ["reviving_jobs"], iter=10)

        with raises_yt_error("Operation runtime parameters update is forbidden"):
            update_op_parameters(op.id, parameters={"pool": "changed_pool"})

        op.abort()

    @authors("ignat")
    def test_tree_removal(self):
        create_custom_pool_tree_with_one_node("other")
        create_pool("my_pool", pool_tree="other")
        create_pool("my_pool")
        create_pool("other_pool")

        op = run_sleeping_vanilla(
            spec={
                "pool_trees": ["default", "other"],
                "pool": "my_pool",
            }
        )

        op.wait_for_state("running")

        scheduling_options_path = op.get_path() + "/@runtime_parameters/scheduling_options_per_pool_tree"
        wait(lambda: sorted(ls(scheduling_options_path)) == ["default", "other"])

        remove("//sys/pool_trees/other")
        wait(lambda: sorted(ls(scheduling_options_path)) == ["default"])
        wait(lambda: get(op.get_path() + "/@runtime_parameters/erased_trees") == ["other"])

        parameters = {"scheduling_options_per_pool_tree": {"default": {"pool": "other_pool"}}}
        update_op_parameters(op.id, parameters=parameters)

        wait(lambda: op.get_runtime_progress("scheduling_info_per_pool_tree/default/pool") == "other_pool")

    @authors("eshcherbin")
    def test_initial_resource_limits_per_tree(self):
        create_custom_pool_tree_with_one_node("other")
        op = run_sleeping_vanilla(
            job_count=4,
            task_patch={
                "cpu_limit": 0.5,
            },
            spec={
                "pool_trees": ["default", "other"],
                "scheduling_options_per_pool_tree": {
                    "default": {
                        "resource_limits": {
                            "cpu": 1.0,
                        },
                    },
                    "other": {
                        "resource_limits": {
                            "cpu": 0.5,
                        },
                    },
                },
            },
        )

        wait(lambda: exists(scheduler_orchid_operation_path(op.id, tree="default")))
        wait(lambda: exists(scheduler_orchid_operation_path(op.id, tree="other")))
        wait(lambda: get(scheduler_orchid_operation_path(op.id, tree="default") + "/resource_limits/cpu") == 1.0)
        wait(lambda: get(scheduler_orchid_operation_path(op.id, tree="default") + "/resource_usage/cpu") == 1.0)
        wait(lambda: get(scheduler_orchid_operation_path(op.id, tree="other") + "/resource_limits/cpu") == 0.5)
        wait(lambda: get(scheduler_orchid_operation_path(op.id, tree="other") + "/resource_usage/cpu") == 0.5)

    @authors("renadeen")
    def test_scheduling_options_priority(self):
        create_custom_pool_tree_with_one_node("other")
        op = run_sleeping_vanilla(
            spec={
                "pool": "pool1",
                "weight": 2,
                "scheduling_options_per_pool_tree": {
                    "default": {
                        "pool": "pool2",
                        "weight": 3,
                    },
                },
            },
        )

        wait(lambda: exists(scheduler_orchid_operation_path(op.id, tree="default")))
        wait(lambda: get(scheduler_orchid_operation_path(op.id, tree="default") + "/pool") == "pool2")
        wait(lambda: get(scheduler_orchid_operation_path(op.id, tree="default") + "/weight") == 3.0)

    @authors("dakovalkov")
    def test_acl_change(self):
        create_user("u1")
        create_user("u2")

        op = run_sleeping_vanilla()
        op.ensure_running()

        acl_path = op.get_path() + "/@runtime_parameters/acl"
        root_ace = make_ace("allow", "root", ["read", "manage"])
        u1_ace = make_ace("allow", "u1", "read")
        u2_ace = make_ace("allow", "u1", "read")

        assert get(acl_path) == [root_ace]

        update_op_parameters(op.id, parameters={"acl": [u1_ace]})
        assert get(acl_path) == [u1_ace, root_ace]

        with Restarter(self.Env, SCHEDULERS_SERVICE):
            pass
        op.ensure_running()

        assert get(acl_path) == [u1_ace, root_ace]

        update_op_parameters(op.id, parameters={"acl": [u2_ace]})
        assert get(acl_path) == [u2_ace, root_ace]


class TestRuntimeParametersWithHeavyRuntimeParameters(TestRuntimeParameters):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "fair_share_update_period": 100,
            "operations_update_period": 10,
            "pool_change_is_allowed": True,
            "watchers_update_period": 100,  # Update pools configuration period
            "enable_heavy_runtime_parameters": True,
        }
    }


class TestJobsAreScheduledAfterPoolChange(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1
    USER_SLOTS = 10

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "fair_share_update_period": 100,
            "operations_update_period": 10,
            "pool_change_is_allowed": True,
        }
    }

    DELTA_NODE_CONFIG = {
        "job_resource_manager": {
            "resource_limits": {
                "user_slots": USER_SLOTS,
                "cpu": USER_SLOTS,
                "memory": 10 * 1024 ** 3,
            }
        }
    }

    @authors("renadeen", "antonkikh")
    def test_jobs_are_scheduled_after_pool_change(self):
        create_pool("initial_pool")
        create_pool("changed_pool")

        # Keep all slots busy until the pool changes, then require more than one
        # full round of new allocations from the scheduler.
        op = run_test_vanilla(
            with_breakpoint("BREAKPOINT"),
            job_count=2 * self.USER_SLOTS + 1,
            spec={"pool": "initial_pool", "enable_multiple_jobs_in_allocation": False},
        )
        wait_breakpoint(op, job_count=self.USER_SLOTS)

        update_op_parameters(op.id, parameters={"pool": "changed_pool"})
        pool_path = "scheduling_info_per_pool_tree/default/pool"
        wait(lambda: op.get_runtime_progress(pool_path) == "changed_pool")

        release_breakpoint()
        op.track()


class TestOperationDetailedLogs(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # Checks debug logs.
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_NODE_CONFIG = {
        "job_resource_manager": {
            "resource_limits": {
                "user_slots": 2,
                "cpu": 2,
                "memory": 2 * 1024 ** 3,
            }
        }
    }

    def _get_log_timestamp(self, line):
        return line.split("\t")[0]

    def _get_schedule_allocation_attempt_log_entries(self, timestamp_threshold=None):
        writers = self.Env.configs["scheduler"][0]["logging"]["writers"]
        scheduler_debug_logs_filename = None
        for writer_name in writers:
            if "debug" in writer_name:
                scheduler_debug_logs_filename = writers[writer_name]["file_name"]
                break
        assert scheduler_debug_logs_filename is not None

        if scheduler_debug_logs_filename.endswith(".zst"):
            compressed_file = open(scheduler_debug_logs_filename, "rb")
            decompressor = zstd.ZstdDecompressor()
            binary_reader = decompressor.stream_reader(compressed_file, read_size=8192)
            logfile = io.TextIOWrapper(binary_reader, encoding="utf-8", errors="ignore")
        elif scheduler_debug_logs_filename.endswith(".gz"):
            logfile = gzip.open(scheduler_debug_logs_filename, "b")
        else:
            logfile = open(scheduler_debug_logs_filename, "b")

        def _filter(line):
            if "Trying to schedule allocation" not in line:
                return False
            return timestamp_threshold is None or self._get_log_timestamp(line) > timestamp_threshold

        return [line for line in logfile if _filter(line)]

    @authors("antonkikh", "eshcherbin")
    def test_enable_detailed_logs(self):
        log_lines = self._get_schedule_allocation_attempt_log_entries()
        log_timestamp_threshold = self._get_log_timestamp(log_lines[-1]) if log_lines else None

        create_pool("fake_pool")
        set("//sys/pool_trees/default/fake_pool/@resource_limits", {"user_slots": 1})

        op = run_sleeping_vanilla(job_count=6, spec={"pool": "fake_pool"})
        wait(lambda: len(op.get_running_jobs()) == 1)

        # Check that there are no detailed logs by default.

        assert len(self._get_schedule_allocation_attempt_log_entries(log_timestamp_threshold)) == 0

        # Enable detailed logging and check that expected the expected log entries are produced.

        update_op_parameters(
            op.id,
            parameters={
                "scheduling_options_per_pool_tree": {
                    "default": {
                        "enable_detailed_logs": True,
                    }
                }
            },
        )

        set("//sys/pool_trees/default/fake_pool/@resource_limits/user_slots", 3)
        wait(lambda: len(op.get_running_jobs()) == 3)

        wait(lambda: len(self._get_schedule_allocation_attempt_log_entries(log_timestamp_threshold)) >= 2)
        log_entries = self._get_schedule_allocation_attempt_log_entries(log_timestamp_threshold)
        for log_entry in log_entries:
            assert "OperationId: {}".format(op.id) in log_entry
            assert "TreeId: default" in log_entry

        # Disable detailed logging and check that no new log entries are produced.
        update_op_parameters(
            op.id,
            parameters={
                "scheduling_options_per_pool_tree": {
                    "default": {
                        "enable_detailed_logs": False,
                    }
                }
            },
        )

        assert len(op.get_running_jobs()) == 3
        set("//sys/pool_trees/default/fake_pool/@resource_limits/user_slots", 4)
        wait(lambda: len(op.get_running_jobs()) == 4)

        last_log_entry_count = len(log_entries)

        @wait_no_assert
        def check():
            nonlocal last_log_entry_count
            log_entries = self._get_schedule_allocation_attempt_log_entries(log_timestamp_threshold)
            print_debug(len(log_entries))
            if len(log_entries) != last_log_entry_count:
                last_log_entry_count = len(log_entries)
                assert False

    @authors("antonkikh")
    def test_enable_detailed_logs_requires_administer_permission(self):
        create_user("u1")
        op = run_sleeping_vanilla(job_count=5, authenticated_user="u1")
        op.wait_for_state("running")

        def update_enable_detailed_logs():
            update_op_parameters(
                op.id,
                parameters={
                    "scheduling_options_per_pool_tree": {
                        "default": {
                            "enable_detailed_logs": False,
                        }
                    },
                },
                authenticated_user="u1",
            )

        with pytest.raises(YtError) as excinfo:
            update_enable_detailed_logs()
        if not excinfo.value.contains_code(yt_error_codes.AuthorizationErrorCode):
            raise excinfo.value

        add_member("u1", "superusers")
        update_enable_detailed_logs()

    @authors("eshcherbin")
    def test_enable_detailed_logs_for_starving_operations(self):
        log_lines = self._get_schedule_allocation_attempt_log_entries()
        log_timestamp_threshold = self._get_log_timestamp(log_lines[-1]) if log_lines else None

        op = run_sleeping_vanilla(job_count=4, task_patch={"cpu_limit": 1.5})
        wait(lambda: get(scheduler_orchid_operation_path(op.id) + "/resource_usage/user_slots", default=None) == 3)

        time.sleep(1.0)
        assert not self._get_schedule_allocation_attempt_log_entries(log_timestamp_threshold)

        update_pool_tree_config_option("default", "enable_detailed_logs_for_starving_operations", True)

        job_id = list(op.get_running_jobs())[0]
        abort_job(job_id)

        wait(lambda: self._get_schedule_allocation_attempt_log_entries(log_timestamp_threshold))
