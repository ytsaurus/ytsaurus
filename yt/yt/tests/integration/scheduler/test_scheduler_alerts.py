from yt_env_setup import YTEnvSetup, Restarter, SCHEDULERS_SERVICE

from yt_commands import (
    alter_table, authors, print_debug, wait, create, ls, get, set, sync_create_cells,
    remove, create_pool, create_pool_tree, update_scheduler_config,
    read_table, write_table, map, map_reduce, run_test_vanilla, run_sleeping_vanilla,
    abort_job, get_singular_chunk_id, update_controller_agent_config, set_nodes_banned,
    create_test_tables, update_pool_tree_config, create_domestic_medium)

from yt_scheduler_helpers import scheduler_orchid_default_pool_tree_config_path

from yt_type_helpers import make_schema
from yt_scheduler_helpers import scheduler_new_orchid_pool_tree_path

import yt.yson as yson

import pytest
from flaky import flaky

import string
import time

##################################################################


def wait_single_scheduler_alert(alert_type):
    wait(lambda: len(get("//sys/scheduler/@alerts")) == 1)
    alert = get("//sys/scheduler/@alerts")[0]
    assert alert["attributes"]["alert_type"] == alert_type
    return alert


def get_node_resource_limit_violations(alert):
    tree_alert = alert["inner_errors"][0]
    assert tree_alert["attributes"]["tree_id"] == "default"
    violations = {}
    for node_error in tree_alert["inner_errors"]:
        address = node_error["attributes"]["node_address"]
        assert address not in violations
        violations[address] = {
            error["attributes"]["resource"]: error["attributes"]
            for error in node_error["inner_errors"]
        }
    assert sorted(violations) == sorted(tree_alert["attributes"]["violating_nodes"])
    return violations


##################################################################


class TestSchedulerAlertsBase(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "alerts_update_period": 100,
            "watchers_update_period": 100,
            "fair_share_update_period": 100,
            # Unrecognized alert often interferes with the alerts that
            # are tested in this test suite.
            "enable_unrecognized_alert": False,
            "validate_node_tags_period": 100,
        }
    }


class TestSchedulerAlerts(TestSchedulerAlertsBase):
    ENABLE_MULTIDAEMON = True

    @authors("ignat", "eshcherbin")
    def test_pools(self):
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)

        create_pool(
            "good_pool",
            attributes={"strong_guarantee_resources": {"cpu": 1}}
        )
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)

        # Incorrect pool configuration.
        create_pool(
            "bad_pool",
            attributes={"strong_guarantee_resources": {"cpu": 100}},
            wait_for_orchid=False,
        )
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 1)

        set("//sys/pools/bad_pool/@strong_guarantee_resources/cpu", 0)
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)

    @authors("ignat")
    def test_config(self):
        assert get("//sys/scheduler/@alerts") == []

        set("//sys/scheduler/config", {"fair_share_update_period": -100})
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 1)

        set("//sys/scheduler/config", {})
        wait(lambda: get("//sys/scheduler/@alerts") == [])

    @authors("ignat")
    def test_snapshot_loading_alert(self):
        controller_agent = ls("//sys/controller_agents/instances")[0]
        assert len(get("//sys/controller_agents/instances/{0}/@alerts".format(controller_agent))) == 0

        set("//sys/controller_agents/config", {"enable_snapshot_loading": False})

        wait(lambda: len(get("//sys/controller_agents/instances/{0}/@alerts".format(controller_agent))) == 1)

        set("//sys/controller_agents/config/enable_snapshot_loading", True)

        wait(lambda: len(get("//sys/controller_agents/instances/{0}/@alerts".format(controller_agent))) == 0)

    @authors("ignat")
    def test_nodes_without_pool_tree_alert(self):
        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) > 0

        set("//sys/cluster_nodes/{}/@user_tags".format(nodes[0]), ["my_tag"])
        set("//sys/pool_trees/default/@config/node_tag_filter", "my_tag")

        # The scheduler may apply the new tag filter before the tagged node's user tags
        # reach it, so the first alert can transiently list all nodes.
        def alert_converged():
            alerts = get("//sys/scheduler/@alerts")
            if len(alerts) != 1:
                return False
            attributes = alerts[0]["attributes"]
            return attributes.get("alert_type") == "nodes_without_pool_tree" and len(attributes.get("node_addresses", [])) == 2

        wait(alert_converged)

        assert get("//sys/scheduler/@alerts")[0]["attributes"]["node_count"] == 2

        set("//sys/pool_trees/default/@config/node_tag_filter", "")
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)

    @authors("ignat")
    def test_pool_tree_config_unrecognized_alert(self):
        assert get("//sys/scheduler/@alerts") == []

        set("//sys/pool_trees/default/@config/enable_unrecognized_alert", True)

        time.sleep(1)

        assert get("//sys/scheduler/@alerts") == []

        set("//sys/pool_trees/default/@config/unknown_option", "value")

        wait(lambda: len(get("//sys/scheduler/@alerts")) == 1)

        wait_single_scheduler_alert("unrecognized_pool_tree_config_options")


class TestSchedulerStaticPoolTreeConfig(TestSchedulerAlertsBase):
    ENABLE_MULTIDAEMON = False  # This class includes scheduler restarts.

    @authors("renadeen")
    def test_static_pool_tree_config_mismatch(self):
        update_scheduler_config("static_pool_tree_config_mismatch_alert_grace_period", 0)
        assert get("//sys/scheduler/@alerts") == []

        config_path = scheduler_orchid_default_pool_tree_config_path()
        runtime_config = get(config_path)
        config = get("//sys/pool_trees/default/@config")
        config.update({
            "gpu_scheduling_policy": {
                "mode": "allocating",
                "full_host_allocation_gpu_demand": 4,
            },
            "policy_kind": "gpu",
            "fair_share_starvation_timeout": 1234,
        })
        set("//sys/pool_trees/default/@config", config)

        alert = wait_single_scheduler_alert("static_pool_tree_config_mismatch")
        tree_error = alert["inner_errors"][0]
        assert tree_error["attributes"]["tree_id"] == "default"

        option_errors = tree_error["inner_errors"]
        assert {error["attributes"]["option"] for error in option_errors} == {
            "policy_kind",
            "gpu_scheduling_policy/mode",
            "gpu_scheduling_policy/full_host_allocation_gpu_demand",
        }

        wait(lambda: get(config_path + "/fair_share_starvation_timeout") == 1234)
        runtime_config["fair_share_starvation_timeout"] = 1234
        assert get(config_path) == runtime_config
        wait(lambda: get(config_path + "/policy_kind") == "classic")
        assert get(config_path + "/gpu_scheduling_policy/mode") == "noop"
        assert get(config_path + "/gpu_scheduling_policy/full_host_allocation_gpu_demand") == 8

        config.update({
            "policy_kind": "classic",
            "gpu_scheduling_policy": {
                "mode": "noop",
                "full_host_allocation_gpu_demand": 8,
            },
        })
        set("//sys/pool_trees/default/@config", config)
        wait(lambda: get("//sys/scheduler/@alerts") == [])
        wait(lambda: get(config_path + "/fair_share_starvation_timeout") == 1234)

    @authors("renadeen")
    @pytest.mark.parametrize("create_destination_tree", [False, True])
    def test_static_pool_tree_config_mismatch_preserves_node_filter(self, create_destination_tree):
        update_scheduler_config("static_pool_tree_config_mismatch_alert_grace_period", 0)
        node = ls("//sys/cluster_nodes")[0]
        node_orchid_path = "//sys/scheduler/orchid/scheduler/nodes/" + node
        set("//sys/cluster_nodes/{}/@user_tags".format(node), ["migrating"])
        wait(lambda: "migrating" in get(node_orchid_path + "/tags"))

        if not create_destination_tree:
            create_pool_tree("other", config={"node_tag_filter": "unused"})

        set("//sys/pool_trees/default/@config/gpu_scheduling_policy", {
            "full_host_allocation_gpu_demand": 4,
        })
        wait_single_scheduler_alert("static_pool_tree_config_mismatch")

        # Validation reads Cypress filters; runtime filters must follow them even while a
        # static change is pending, or assigning the node to the other tree would crash.
        set("//sys/pool_trees/default/@config/node_tag_filter", "!migrating")
        if create_destination_tree:
            create_pool_tree("other", config={"node_tag_filter": "migrating"})
        else:
            set("//sys/pool_trees/other/@config/node_tag_filter", "migrating")

        wait(lambda: get(node_orchid_path + "/tree") == "other")
        config_path = scheduler_orchid_default_pool_tree_config_path()
        assert get(config_path + "/node_tag_filter") == "!migrating"
        # A scheduler restart would apply 4 and hide the stale-filter crash.
        assert get(config_path + "/gpu_scheduling_policy/full_host_allocation_gpu_demand") == 8
        wait_single_scheduler_alert("static_pool_tree_config_mismatch")

        set(
            "//sys/pool_trees/default/@config/gpu_scheduling_policy/"
            "full_host_allocation_gpu_demand",
            8,
        )
        wait(lambda: get("//sys/scheduler/@alerts") == [])

    def _set_full_host_demand(self, demand, starvation_timeout):
        config_path = scheduler_orchid_default_pool_tree_config_path()
        config = get("//sys/pool_trees/default/@config")
        gpu_config = config.setdefault("gpu_scheduling_policy", {})
        gpu_config["full_host_allocation_gpu_demand"] = demand
        config["fair_share_starvation_timeout"] = starvation_timeout
        set("//sys/pool_trees/default/@config", config)
        # A dynamic option acknowledges processing even though the static demand stays pinned.
        wait(lambda: get(config_path + "/fair_share_starvation_timeout") == starvation_timeout)

    @authors("renadeen")
    @pytest.mark.parametrize("refresh_config", [False, True])
    def test_static_pool_tree_config_mismatch_grace_period(self, refresh_config):
        update_scheduler_config("scheduler_tree_alerts_update_period", 100)
        update_scheduler_config("static_pool_tree_config_mismatch_alert_grace_period", 5000)
        self._set_full_host_demand(4, 1234)

        config_path = scheduler_orchid_default_pool_tree_config_path()
        assert get(config_path + "/gpu_scheduling_policy/full_host_allocation_gpu_demand") == 8
        assert get("//sys/scheduler/@alerts") == []
        time.sleep(1)
        assert get("//sys/scheduler/@alerts") == []

        starvation_timeout = 2000

        def alert_raised():
            nonlocal starvation_timeout
            if refresh_config:
                starvation_timeout += 1
                update_pool_tree_config("default", {
                    "fair_share_starvation_timeout": starvation_timeout,
                })
            return len(get("//sys/scheduler/@alerts")) == 1

        # False checks expiry without another tree update; True keeps updating throughout
        # the wait, so resetting the timer on every update would prevent the alert entirely.
        wait(alert_raised, timeout=15)
        alert = wait_single_scheduler_alert("static_pool_tree_config_mismatch")
        option_error = alert["inner_errors"][0]["inner_errors"][0]
        assert option_error["attributes"]["runtime_value"] == 8
        assert option_error["attributes"]["configured_value"] == 4
        self._set_full_host_demand(8, 3000)
        wait(lambda: get("//sys/scheduler/@alerts") == [])

    @authors("renadeen")
    def test_static_pool_tree_config_mismatch_grace_reset(self):
        update_scheduler_config("scheduler_tree_alerts_update_period", 100)
        update_scheduler_config("static_pool_tree_config_mismatch_alert_grace_period", 5000)
        self._set_full_host_demand(4, 1234)
        assert get("//sys/scheduler/@alerts") == []

        self._set_full_host_demand(8, 1235)
        time.sleep(5.5)
        assert get("//sys/scheduler/@alerts") == []

        # A new mismatch gets a fresh grace period after the old one was reverted.
        self._set_full_host_demand(4, 1236)
        time.sleep(0.5)
        assert get("//sys/scheduler/@alerts") == []

        # Updating the grace itself must take effect without another tree update.
        update_scheduler_config("static_pool_tree_config_mismatch_alert_grace_period", 0)
        wait_single_scheduler_alert("static_pool_tree_config_mismatch")
        self._set_full_host_demand(8, 1237)
        wait(lambda: get("//sys/scheduler/@alerts") == [])

    @authors("renadeen")
    def test_static_pool_tree_config_applies_after_restart(self):
        update_scheduler_config("static_pool_tree_config_mismatch_alert_grace_period", 300000)
        config_path = scheduler_orchid_default_pool_tree_config_path()
        demand_path = config_path + "/gpu_scheduling_policy/full_host_allocation_gpu_demand"
        self._set_full_host_demand(4, 1234)
        try:
            assert get(demand_path) == 8
            assert get("//sys/scheduler/@alerts") == []
            with Restarter(self.Env, SCHEDULERS_SERVICE):
                pass
            wait(lambda: get(demand_path) == 4)
            # Controller agents may still be reconnecting after the scheduler becomes ready.
            wait(lambda: get("//sys/scheduler/@alerts") == [])
        finally:
            # Restore the static runtime value for the other tests using this environment.
            set(
                "//sys/pool_trees/default/@config/gpu_scheduling_policy/"
                "full_host_allocation_gpu_demand",
                8,
            )
            with Restarter(self.Env, SCHEDULERS_SERVICE):
                pass
            wait(lambda: get(demand_path) == 8)
            wait(lambda: get("//sys/scheduler/@alerts") == [])


class TestSchedulerMinNodeResourceLimits(TestSchedulerAlertsBase):
    ENABLE_MULTIDAEMON = True

    @authors("renadeen")
    @pytest.mark.parametrize("resource, limit, reset_limit", [
        ("cpu", 100.0, 0.0),
        ("memory", 1 << 60, 0),
        ("gpu", 100, 0),
        ("disk_space", 1 << 60, 0),
    ])
    def test_min_node_resource_limits(self, resource, limit, reset_limit):
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)
        update_pool_tree_config("default", {
            "min_node_resource_limits": {
                resource: limit,
            },
            "min_node_resource_limits_check_period": 100,
            "min_node_resource_limits_violation_grace_period": 0,
        })

        alert = wait_single_scheduler_alert("nodes_with_insufficient_resource_limits")
        violations = get_node_resource_limit_violations(alert)
        assert sorted(violations) == sorted(ls("//sys/cluster_nodes"))
        for resources in violations.values():
            assert resources.keys() == {resource}
            assert resources[resource]["min_resource_limit"] == limit
            assert 0 <= resources[resource]["resource_limit"] < limit

        update_pool_tree_config("default", {
            "min_node_resource_limits": {
                resource: reset_limit,
            },
        })
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)

    @authors("renadeen")
    @pytest.mark.parametrize("resource, limit, reset_limit", [
        ("cpu", 100.0, 0.0),
        ("disk_space", 1 << 60, 0),
    ])
    def test_min_node_resource_limits_grace_period(self, resource, limit, reset_limit):
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)
        update_pool_tree_config("default", {
            "min_node_resource_limits": {
                resource: limit,
            },
            "min_node_resource_limits_check_period": 100,
            "min_node_resource_limits_violation_grace_period": 5000,
        })

        # Alert must not fire during the grace period.
        time.sleep(2)
        assert len(get("//sys/scheduler/@alerts")) == 0

        # Alert must fire after grace period expires.
        wait_single_scheduler_alert("nodes_with_insufficient_resource_limits")

        update_pool_tree_config("default", {
            "min_node_resource_limits": {
                resource: reset_limit,
            },
        })
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)


class TestSchedulerDiskSpaceAlerts(TestSchedulerAlertsBase):
    ENABLE_MULTIDAEMON = True
    NUM_NODES = 1

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        location = config["exec_node"]["slot_manager"]["locations"][0]
        config["exec_node"]["slot_manager"]["locations"] = [
            dict(location, path=location["path"] + str(index), medium_name=medium,
                 disk_quota=quota, disk_usage_watermark=0)
            for index, (medium, quota) in enumerate([
                ("default", 1 << 30),
                ("ssd", 2 << 30),
                ("default", 1 << 30),
            ])
        ]

    @classmethod
    def on_masters_started(cls):
        create_domestic_medium("ssd")

    @authors("renadeen")
    @pytest.mark.parametrize("limit", [2 << 30, (2 << 30) - 1])
    def test_min_node_resource_limits_max_disk_location(self, limit):
        # Total capacity is 4 GiB, but no individual location can satisfy this limit.
        update_pool_tree_config("default", {
            "min_node_resource_limits": {"disk_space": (2 << 30) + 1},
            "min_node_resource_limits_check_period": 100,
            "min_node_resource_limits_violation_grace_period": 0,
        })
        alert = wait_single_scheduler_alert("nodes_with_insufficient_resource_limits")
        violations = get_node_resource_limit_violations(alert)
        assert len(violations) == 1
        resources = next(iter(violations.values()))
        assert resources.keys() == {"disk_space"}
        assert resources["disk_space"]["resource_limit"] == 2 << 30
        assert resources["disk_space"]["min_resource_limit"] == (2 << 30) + 1

        # The largest location satisfies the limit, even though the others do not.
        update_pool_tree_config("default", {
            "min_node_resource_limits": {"disk_space": limit},
        })
        wait(lambda: get("//sys/scheduler/@alerts") == [])

    @authors("renadeen")
    def test_min_node_resource_limits_multiple_violations(self):
        update_pool_tree_config("default", {
            "min_node_resource_limits": {"cpu": 100.0, "disk_space": (2 << 30) + 1},
            "min_node_resource_limits_check_period": 100,
            "min_node_resource_limits_violation_grace_period": 0,
        })
        alert = wait_single_scheduler_alert("nodes_with_insufficient_resource_limits")
        violations = get_node_resource_limit_violations(alert)
        assert len(violations) == 1
        resources = next(iter(violations.values()))
        assert resources.keys() == {"cpu", "disk_space"}
        assert resources["cpu"]["min_resource_limit"] == 100.0
        assert resources["cpu"]["resource_limit"] < 100.0
        assert resources["disk_space"]["resource_limit"] == 2 << 30
        assert resources["disk_space"]["min_resource_limit"] == (2 << 30) + 1

        # Refresh the details while this node remains in violation.
        update_pool_tree_config("default", {
            "min_node_resource_limits": {"cpu": 0.0, "disk_space": (2 << 30) + 1},
        })

        def only_disk_violates():
            alert = get("//sys/scheduler/@alerts")[0]
            violations = get_node_resource_limit_violations(alert)
            return next(iter(violations.values())).keys() == {"disk_space"}

        wait(only_disk_violates)

        update_pool_tree_config("default", {
            "min_node_resource_limits": {"disk_space": 2 << 30},
        })
        wait(lambda: get("//sys/scheduler/@alerts") == [])


class GpuPolicyResourceLimitsMixin:
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "gpu_manager": {
                "testing": {
                    "test_resource": True,
                    "test_gpu_count": 8,
                },
            },
        },
    }

    @classmethod
    def modify_scheduler_config(cls, config, cluster_index):
        super().modify_scheduler_config(config, cluster_index)
        config["scheduler"]["template_pool_tree_config_map"] = {
            "gpu": {
                "priority": 1,
                "filter": "default",
                "config": {
                    "policy_kind": "gpu",
                    "main_resource": "gpu",
                    "gpu_scheduling_policy": {"mode": "allocating"},
                },
            },
        }

    def setup_method(self, method):
        super().setup_method(method)
        nodes_path = scheduler_new_orchid_pool_tree_path("default") + "/gpu_assignment_plan/nodes"
        wait(lambda: len(get(nodes_path, default={})) == self.NUM_NODES)


@pytest.mark.ignore_in_opensource_ci
class TestSchedulerMinNodeResourceLimitsGpu(GpuPolicyResourceLimitsMixin, TestSchedulerMinNodeResourceLimits):
    pass


@pytest.mark.ignore_in_opensource_ci
class TestSchedulerDiskSpaceAlertsGpu(GpuPolicyResourceLimitsMixin, TestSchedulerDiskSpaceAlerts):
    pass


class TestSchedulerClusterDirectoryAlerts(TestSchedulerAlertsBase):
    ENABLE_MULTIDAEMON = True

    DELTA_LOCAL_YT_CONFIG = {
        "default_abort_on_alert": False,
    }

    @authors("ignat")
    def test_cluster_directory(self):
        assert get("//sys/scheduler/@alerts") == []

        set("//sys/clusters/banach", {})

        wait(lambda: len(get("//sys/scheduler/@alerts")) == 1)

        set("//sys/clusters", {})

        wait(lambda: get("//sys/scheduler/@alerts") == [])


##################################################################


class LowCpuUsageSchedulerAlertBase(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_SCHEDULERS = 1
    NUM_NODES = 1
    USE_PORTO = True

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "scheduler_connector": {
                    "heartbeat_executor": {
                        "period": 200,  # 200 msec
                    },
                },
                "controller_agent_connector": {
                    "heartbeat_executor": {
                        "period": 200,  # 200 msec
                    }
                }
            }
        }
    }

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "operations_update_period": 100,
        }
    }


class TestLowCpuUsageSchedulerAlertPresence(LowCpuUsageSchedulerAlertBase):
    ENABLE_MULTIDAEMON = True
    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operations_update_period": 100,
            "alert_manager": {
                "low_cpu_usage_alert_min_execution_time": 1,
                "low_cpu_usage_alert_min_average_job_time": 1,
                "low_cpu_usage_alert_cpu_usage_threshold": 0.6,
            },
        }
    }

    @authors("renadeen")
    @flaky(max_runs=3)
    def test_low_cpu_alert_presence(self):
        op = run_test_vanilla("sleep 3")
        op.track()

        assert "low_cpu_usage" in op.get_alerts()


class TestLowCpuUsageSchedulerAlertAbsence(LowCpuUsageSchedulerAlertBase):
    ENABLE_MULTIDAEMON = True
    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operations_update_period": 100,
            "alert_manager": {
                "low_cpu_usage_alert_min_execution_time": 1,
                "low_cpu_usage_alert_min_average_job_time": 1,
                "low_cpu_usage_alert_cpu_usage_threshold": 0.35,
            },
        }
    }

    @authors("renadeen")
    @flaky(max_runs=3)
    def test_low_cpu_alert_absence(self):
        op = run_test_vanilla(
            command='pids=""; for i in 1 2; do while : ; do : ; done & pids="$pids $!"; done; sleep 5; for p in $pids; do kill $p; done'
        )
        op.track()

        assert "low_cpu_usage" not in op.get_alerts()


class TestSchedulerOperationAlerts(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # Use porto.
    NUM_MASTERS = 1
    NUM_SCHEDULERS = 1
    NUM_NODES = 3
    USE_DYNAMIC_TABLES = True
    USE_PORTO = True

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "scheduler_connector": {
                    "heartbeat_executor": {
                        "period": 200,  # 200 msec
                    },
                },
                "controller_agent_connector": {
                    "heartbeat_executor": {
                        "period": 200,  # 200 msec
                    },
                    "settle_jobs_timeout": 30000,  # 30 sec
                },
            },
        },
    }

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {"job_environment": {"block_io_watchdog_period": 100}},
        }
    }

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "operations_update_period": 100,
            "schedule_allocation_time_limit": 3000,
            "event_log": {
                "enable": True,
                "flush_period": 1000,
            },
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "iops_threshold": 50,
            "operations_update_period": 100,
            "alert_manager": {
                "period": 200,
                "tmpfs_alert_min_unused_space_threshold": 200,
                "tmpfs_alert_max_unused_space_ratio": 0.3,
                "aborted_jobs_alert_max_aborted_time": 100,
                "aborted_jobs_alert_max_aborted_time_ratio": 0.05,
                "intermediate_data_skew_alert_min_interquartile_range": 50,
                "intermediate_data_skew_alert_min_partition_size": 50,
                "short_jobs_alert_min_job_count": 3,
                "short_jobs_alert_min_job_duration": 5000,
                "short_jobs_alert_min_allowed_operation_duration_to_max_job_duration_ratio": 1.0,
                "operation_too_long_alert_min_wall_time": 0,
                "operation_too_long_alert_estimate_duration_threshold": 5000,
                "queue_average_wait_time_threshold": 1500,
            },
            "map_reduce_operation_options": {"min_uncompressed_block_size": 1},
            "event_log": {
                "enable": True,
                "flush_period": 1000,
            },
        }
    }

    @authors("ignat")
    def test_unused_tmpfs_size_alert(self):
        create_test_tables()

        op = map(
            command="echo abcdef >local_file; cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "mapper": {
                    "tmpfs_size": 5 * 1024 * 1024,
                    "tmpfs_path": ".",
                    "memory_reserve_factor": 0.9,
                },
            },
        )

        wait(lambda: "unused_tmpfs_space" in op.get_alerts())

        op = map(
            command="printf '=%.0s' {1..768} >local_file; sleep 3; cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "mapper": {
                    "tmpfs_size": 1024,
                    "tmpfs_path": ".",
                    "memory_reserve_factor": 0.9,
                },
            },
        )

        assert "unused_tmpfs_space" not in op.get_alerts()

        update_controller_agent_config("alert_manager/tmpfs_alert_memory_usage_mute_ratio", 0.0)

        op = map(
            command="echo abcdef >local_file; sleep 1.5; cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "mapper": {
                    "tmpfs_size": 5 * 1024 * 1024,
                    "tmpfs_path": ".",
                    "memory_reserve_factor": 0.9,
                }
            },
        )

        assert "unused_tmpfs_space" not in op.get_alerts()

    @authors("ignat")
    def test_unused_memory_alert(self):
        update_controller_agent_config("alert_manager/memory_usage_alert_max_unused_size", 1024 * 1024)

        create_test_tables()

        op = map(
            command="sleep 5",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "mapper": {
                    "memory_reserve_factor": 0.9,
                    "memory_limit": 1000 * 1024 * 1024,
                },
            },
        )

        wait(lambda: "unused_memory" in op.get_alerts())

        update_controller_agent_config("alert_manager/memory_usage_alert_max_unused_ratio", 1.0)

        op = map(
            command="echo abcdef >local_file; cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "mapper": {
                    "memory_reserve_factor": 0.9,
                    "memory_limit": 1000 * 1024 * 1024,
                },
            },
        )

        assert "unused_memory" not in op.get_alerts()

    @authors("ignat")
    @pytest.mark.parametrize("dynamic", [False, True])
    def test_missing_input_chunks_alert(self, dynamic):
        sync_create_cells(1)

        create_test_tables(attributes={
            "replication_factor": 1,
            "schema": make_schema([{"name": "x", "type": "string", "sort_order": "ascending"}, {"name": "y", "type": "string"}], unique_keys=True),
        })

        if dynamic:
            alter_table("//tmp/t_in", dynamic=True)

        chunk_id = get_singular_chunk_id("//tmp/t_in")
        replicas = get("#{0}/@stored_replicas".format(chunk_id))
        set_nodes_banned(replicas, True)

        op = map(
            command="sleep 1.5; cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "unavailable_chunk_strategy": "wait",
                "unavailable_chunk_tactics": "wait",
            },
            track=False,
        )

        expected_operation_state = "materializing" if dynamic else "running"
        wait(lambda: op.get_state() == expected_operation_state)
        wait(lambda: "lost_input_chunks" in op.get_alerts())

        set_nodes_banned(replicas, False)

        wait(lambda: op.get_state() == "running")
        wait(lambda: "lost_input_chunks" not in op.get_alerts())

    @authors("ignat")
    @pytest.mark.skipif("True", reason="YT-6717")
    def test_woodpecker_jobs_alert(self):
        create_test_tables(row_count=7)

        cmd = (
            "set -e; echo aaa >local_file; for i in {1..200}; do "
            "dd if=./local_file of=/dev/null iflag=direct bs=1M count=1; done;"
        )

        op = map(
            command=cmd,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={"data_size_per_job": 1, "resource_limits": {"user_slots": 1}},
        )

        assert "excessive_disk_usage" in op.get_alerts()

    @authors("ignat")
    @pytest.mark.parametrize("operation_type", ["map", "vanilla"])
    def test_long_aborted_jobs_alert(self, operation_type):
        if operation_type == "map":
            create_test_tables(row_count=5)

            op = map(
                command="sleep 3; cat",
                in_="//tmp/t_in",
                out="//tmp/t_out",
                spec={"data_size_per_job": 1},
                track=False,
            )
        else:
            op = run_test_vanilla("sleep 3", job_count=5)

        self.wait_for_running_jobs(op)

        # Here we do need time.sleep in order to make aborted jobs long enough
        time.sleep(2)

        for job in op.get_running_jobs():
            abort_job(job)

        op.track()

        # For debug purposes.
        print_debug(
            "Job statistics for",
            op.id,
            ":",
            yson.dumps(get(op.get_path() + "/@progress/job_statistics_v2"), yson_format="text"),
        )

        if operation_type == "map":
            assert "long_aborted_jobs" in op.get_alerts()
        else:
            assert "long_aborted_jobs" not in op.get_alerts()

    @authors("renadeen")
    def test_operation_too_long_alert(self):
        create_test_tables(row_count=100)
        op = map(
            command="sleep 100; cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={"data_size_per_job": 1},
            track=False,
        )

        self.wait_for_running_jobs(op)
        wait(lambda: "operation_too_long" in op.get_alerts())

    @authors("ignat")
    def test_intermediate_data_skew_alert(self):
        create("table", "//tmp/t_in")

        multiplier = 1
        data = []
        for letter in ["a", "b", "c", "d", "e"]:
            data.extend([{"x": letter} for _ in range(multiplier)])
            multiplier *= 10

        write_table("//tmp/t_in", data)

        create("table", "//tmp/t_out")

        op = map_reduce(
            mapper_command="cat",
            reducer_command="cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            sort_by=["x"],
            spec={"partition_count": 5},
        )

        assert "intermediate_data_skew" in op.get_alerts()

    @authors("ignat")
    @flaky(max_runs=3)
    def test_short_jobs_alert(self):
        create_test_tables(row_count=4)

        update_controller_agent_config("alert_manager/short_jobs_alert_min_job_duration", 60000)
        op = map(
            command="cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "data_size_per_job": 1,
            },
        )

        assert "short_jobs_duration" in op.get_alerts()

        update_controller_agent_config("alert_manager/short_jobs_alert_min_job_duration", 5000)
        op = map(
            command="sleep 5; cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "data_size_per_job": 1,
            },
        )

        assert "short_jobs_duration" not in op.get_alerts()

    @authors("ignat")
    def test_schedule_job_timed_out_alert(self):
        create_test_tables()

        testing_options = {"schedule_job_delay": {"duration": 3500, "type": "async"}}

        op = map(
            command="cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "testing": testing_options,
            },
            track=False,
        )

        wait(lambda: "schedule_job_timed_out" in op.get_alerts())

    @authors("ignat")
    def test_event_log(self):
        create_test_tables()

        op = map(
            command="echo abcdef >local_file; cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "mapper": {
                    "tmpfs_size": 5 * 1024 * 1024,
                    "tmpfs_path": ".",
                    "memory_reserve_factor": 0.9,
                },
            },
        )

        wait(lambda: "unused_tmpfs_space" in op.get_alerts())

        def check():
            events = read_table("//sys/scheduler/event_log")
            for event in events:
                if event["event_type"] == "operation_completed" and event["operation_id"] == op.id:
                    assert len(event["alerts"]) >= 1
                    assert "unused_tmpfs_space" in event["alerts"]
                    return True
            return False

        wait(check)

    @authors("eshcherbin")
    def test_high_queue_total_time_estimate(self):
        op = run_test_vanilla(
            command="echo 'pass' >/dev/null",
            spec={
                "testing": {
                    "settle_job_delay": {
                        "duration": 3000,
                        "type": "sync",
                    },
                },
            },
            job_count=30,
        )

        wait(lambda: "high_queue_total_time_estimate" in op.get_alerts())

        op.abort()

    def wait_for_running_jobs(self, operation):
        wait(lambda: operation.get_job_count("running") >= 1)

    @authors("eshcherbin")
    def test_spec_is_too_large(self):
        update_scheduler_config("operation_spec_too_large_alert_threshold", 10000)

        op1 = run_sleeping_vanilla(spec={"annotations": {"title": "a" * 1000}})

        wait(lambda: op1.get_running_jobs())
        wait(lambda: "spec_is_too_large" not in op1.get_alerts())

        op1.abort()

        op2 = run_sleeping_vanilla(spec={"annotations": {"title": "a" * 10000}})

        wait(lambda: "spec_is_too_large" in op2.get_alerts())

##################################################################


class TestSchedulerJobSpecThrottlerOperationAlert(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "operations_update_period": 100,
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operations_update_period": 100,
            "heavy_job_spec_slice_count_threshold": 1,
            "job_spec_slice_throttler": {"limit": 1, "period": 1000},
            "alert_manager": {
                "period": 200,
                "job_spec_throttling_alert_activation_count_threshold": 1,
            },
        }
    }

    @authors("ignat")
    def test_job_spec_throttler_operation_alert(self):
        create("table", "//tmp/t_in")
        for letter in string.ascii_lowercase:
            write_table("<append=%true>//tmp/t_in", [{"x": letter}])

        create("table", "//tmp/t_out")

        op = map(
            command="sleep 100; cat",
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={"job_count": 3},
            track=False,
        )

        wait(lambda: "excessive_job_spec_throttling" in op.get_alerts())


##################################################################


class TestControllerAgentAlerts(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_SCHEDULERS = 1

    @authors("ignat")
    def test_unrecognized_options_alert(self):
        agents = ls("//sys/controller_agents/instances")
        assert len(agents) == 1

        agent_path = "//sys/controller_agents/instances/" + agents[0]
        wait(lambda: get(agent_path + "/@alerts", None) == [])

        set("//sys/controller_agents/config", {"unknown_option": 10})
        wait(lambda: len(get(agent_path + "/@alerts")) == 1)

    @authors("ignat")
    def test_incorrect_config(self):
        agents = ls("//sys/controller_agents/instances")
        assert len(agents) == 1

        agent_path = "//sys/controller_agents/instances/" + agents[0]
        wait(lambda: get(agent_path + "/@alerts", default=None) == [])

        remove("//sys/controller_agents/config")
        set("//sys/controller_agents/config", "hello")
        wait(lambda: len(get(agent_path + "/@alerts")) == 1)
