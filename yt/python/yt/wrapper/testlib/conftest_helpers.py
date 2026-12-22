from .helpers import (get_tests_location, get_tests_sandbox,
                      wait, sync_create_cell, create_job_events, get_job_events_directory, TEST_DIR, CUSTOM_MEDIUM)

import yt.environment.init_operations_archive as init_operations_archive
from yt.test_helpers.authors import pytest_configure, pytest_collection_modifyitems, pytest_itemcollected  # noqa
from yt.testlib import YtTestEnvironment, authors, test_method_teardown, ASAN_USER_JOB_MEMORY_LIMIT  # noqa

from yt.packages import requests

from yt.wrapper.common import GB
from yt.wrapper.constants import UI_ADDRESS_PATTERN

from yt.environment.components.query_tracker import QueryTracker

import yt.wrapper as yt

import pytest

import os
import re
import socket
import sys
import tempfile
import time
import types
from copy import deepcopy

try:
    import pytest_jupyter  # noqa

    pytest_plugins = [
        "pytest_jupyter",
        "pytest_jupyter.jupyter_server",
        "pytest_jupyter.jupyter_client",
    ]
except ImportError:
    @pytest.fixture()
    def jp_start_kernel():
        # Just to prevent error in test_jupyter.py
        pass


def pytest_ignore_collect(path, config):
    path = str(path)
    return path.startswith(get_tests_sandbox()) or \
        path.startswith(os.path.join(get_tests_location(), "__pycache__"))


@pytest.fixture(scope="class", autouse=True)
def active_environment():
    return set()


def init_environment_for_test_session(request, mode, **kwargs):
    active_environment = request.getfixturevalue("active_environment")
    if mode != "multicluster_v4":
        assert not active_environment, "another test environment is already active"
        active_environment.add(request.fixturename)
        request.addfinalizer(lambda: active_environment.remove(request.fixturename))

    config = {"api_version": "v3"}
    if mode in ("native_v3", "native_v4"):
        config["backend"] = "native"
        if mode == "native_v4":
            config["api_version"] = "v4"
    elif mode == "rpc":
        config["backend"] = "rpc"
        config["api_version"] = "v4"
    elif mode == "rpc_v3":
        config["backend"] = "rpc"
        config["api_version"] = "v3"
    elif mode in ("native_multicell", "yamr", "job_archive"):
        config["backend"] = "http"
        config["api_version"] = "v4"
    elif mode == "multicluster_v4":
        config["backend"] = "http"
        config["api_version"] = "v4"
    else:
        config["backend"] = "http"
        config["api_version"] = mode

    if "config" in kwargs:
        config.update(kwargs["config"])
        del kwargs["config"]

    environment = YtTestEnvironment(
        get_tests_sandbox(),
        "TestYtWrapper" + mode.capitalize(),
        config,
        **kwargs)

    if mode.startswith("native"):
        import yt_driver_bindings
        yt_driver_bindings.configure_logging(environment.env.configs["driver_logging"])
    else:
        yt.config.COMMANDS = None

    request.addfinalizer(lambda: environment.cleanup())
    return environment


def test_function_setup():
    yt.mkdir(TEST_DIR, recursive=True)


def setup_secondary_master_cell_roles():
    registered_master_cell_tags = yt.get("//sys/@registered_master_cell_tags")
    registered_master_cell_roles = {str(cell_tag): {"roles": ["chunk_host", "cypress_node_host"]} for cell_tag in registered_master_cell_tags}
    yt.set("//sys/@config/multicell_manager/cell_descriptors", registered_master_cell_roles)


def register_test_function_finalizer(request, remove_operations_archive=True):
    request.addfinalizer(lambda: yt.remove(TEST_DIR, recursive=True, force=True))
    request.addfinalizer(lambda: test_method_teardown(remove_operations_archive=remove_operations_archive))


@pytest.fixture(scope="class", params=["v3", "v4", "native_v4"])
def test_environment(request):
    environment = init_environment_for_test_session(request, request.param)
    return environment


@pytest.fixture(scope="class", params=["v4"])
def test_environment_v4(request):
    environment = init_environment_for_test_session(request, request.param)
    return environment


@pytest.fixture(scope="function")
def yt_env_multicluster_v4(request):
    delta_controller_agent_config = {
        "controller_agent": {
            "snapshot_period": 500,
            "remote_copy_operation_options": {
                "spec_template": {
                    "use_remote_master_caches": True,
                },
            },
        }
    }
    environments = (
        init_environment_for_test_session(
            request,
            mode="multicluster_v4",
            delta_controller_agent_config=delta_controller_agent_config,
            cluster_name="first",
            env_options={"primary_cell_tag": 1},
            # Cf. YT-28168
            default_abort_on_alert=False,
        ),
        init_environment_for_test_session(
            request,
            mode="multicluster_v4",
            delta_controller_agent_config=delta_controller_agent_config,
            cluster_name="second",
            env_options={"primary_cell_tag": 2},
            # Cf. YT-28168
            default_abort_on_alert=False,
        ),
    )
    for env in environments:
        env.check_liveness()
        env.reload_global_configuration()
        test_function_setup()
        register_test_function_finalizer(request)

    client_1, client_2 = map(lambda env: yt.YtClient(proxy=env.config["proxy"]["url"]), environments)
    client_1.set("//sys/clusters/second", client_2.get("//sys/@cluster_connection"))
    client_2.set("//sys/clusters/first", client_1.get("//sys/@cluster_connection"))

    # create fake clusters (cluster_name == proxy_url)
    client_1.set("//sys/controller_agents/config/remote_operations/{}/allowed_for_everyone".format(client_2.config["proxy"]["url"]), True, recursive=True)
    client_2.set("//sys/controller_agents/config/remote_operations/{}/allowed_for_everyone".format(client_1.config["proxy"]["url"]), True, recursive=True)
    client_1.set("//sys/clusters/{}".format(client_2.config["proxy"]["url"]), client_2.get("//sys/@cluster_connection"))
    client_2.set("//sys/clusters/{}".format(client_1.config["proxy"]["url"]), client_1.get("//sys/@cluster_connection"))
    client_1.remove("//sys/clusters/second", recursive=True)
    client_2.remove("//sys/clusters/first", recursive=True)

    time.sleep(2)
    wait(lambda: client_1.exists("//sys/clusters/{}".format(client_2.config["proxy"]["url"])))
    wait(lambda: client_2.exists("//sys/clusters/{}".format(client_1.config["proxy"]["url"])))

    return environments


@pytest.fixture(scope="class", params=["v3", "v4"])
def test_environment_with_framing(request):
    suspending_path = "//tmp/suspending_table"
    delay_before_command = 10 * 1000
    keep_alive_period = 1 * 1000
    delta_proxy_config = {
        "api": {
            "testing": {
                "delay_before_command": {
                    "read_table": {
                        "parameter_path": "/path",
                        "substring": suspending_path,
                        "delay": delay_before_command,
                    },
                    "get_table_columnar_statistics": {
                        "parameter_path": "/paths/0",
                        "substring": suspending_path,
                        "delay": delay_before_command,
                    },
                },
            },
        },
    }
    environment = init_environment_for_test_session(request, request.param, delta_proxy_config=delta_proxy_config)

    # Setup framing keep-alive period through dynamic config.
    yt.set("//sys/http_proxies/@config", {"api": {"framing": {"keep_alive_period": keep_alive_period}}})
    monitoring_port = environment.env.configs["http_proxy"][0]["monitoring_port"]
    config_url = "http://localhost:{}/orchid/dynamic_config_manager/effective_config".format(monitoring_port)
    wait(lambda: requests.get(config_url).json()["api"]["framing"]["keep_alive_period"] == keep_alive_period)

    environment.framing_options = {
        "keep_alive_period": keep_alive_period,
        "delay_before_command": delay_before_command,
        "suspending_path": suspending_path,
    }

    return environment


@pytest.fixture(scope="class", params=["v3", "v4", "native_v4", "rpc_v3"])
def test_environment_with_rpc_v3(request):
    return _test_environment_with_rpc(request)


@pytest.fixture(scope="class", params=["v3", "v4", "native_v4", "rpc"])
def test_environment_with_rpc(request):
    return _test_environment_with_rpc(request)


def _test_environment_with_rpc(request):
    environment = init_environment_for_test_session(
        request,
        request.param,
        delta_proxy_config={
            "signature_components": {
                "validation": {
                    "cypress_key_reader": {},
                },
                "generation": {
                    "cypress_key_writer": {
                        "owner_id": "root",
                    },
                    "generator": {},
                    "key_rotator": {},
                },
            },
        },
    )
    return environment


def _test_environment_with_authentication(request):
    environment = init_environment_for_test_session(
        request,
        request.param,
        delta_proxy_config={"auth": {"enable_authentication": True, "cypress_token_authenticator": {"secure": False}}},
        delta_node_config={
            "exec_node": {
                "job_proxy": {
                    "job_proxy_authentication_manager": {
                        "enable_authentication": True,
                        "cypress_token_authenticator": {
                            "secure": False,
                        },
                    },
                },
            },
        },
        env_options={
            "create_admin_user": True,
            "enable_auth": True,
            "native_client_supported": True,
        },
        config={
            "token": "toor",
            "enable_token": True,
        },
    )
    environment.env.create_client().set("//sys/tokens/toor", "root")  # toor
    return environment


@pytest.fixture(scope="class", params=["v3", "v4"])
def test_environment_with_authentication(request):
    return _test_environment_with_authentication(request)


@pytest.fixture(scope="class", params=["rpc"])
def test_environment_with_authentication_rpc(request):
    return _test_environment_with_authentication(request)


@pytest.fixture(scope="class", params=["v4"])
def test_environment_chaos(request):
    environment = init_environment_for_test_session(
        request,
        request.param,
        env_options={
            "chaos_node_count": 1,
            "master_cache_count": 1,
        }
    )
    return environment


@pytest.fixture(scope="class", params=["native_v4"])
def test_environment_hydra(request):
    def patch_master_config(configs: dict) -> None:
        tag = configs["master"]["primary_cell_tag"]
        for peer_config in configs["master"][tag]:
            peer_config["logging"]["abort_on_alert"] = False

    environment = init_environment_for_test_session(
        request,
        request.param,
        env_options={"master_count": 3},
        modify_configs_func=patch_master_config,
    )
    return environment


@pytest.fixture(scope="class")
def test_environment_custom_medium(request):
    def create_custom_medium(client):
        # The nodes come up with a location on this medium, so create it before they start.
        client.create("domestic_medium", attributes={"name": CUSTOM_MEDIUM})
        client.set(
            f"//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{CUSTOM_MEDIUM}",
            10 * 1024**3)

    environment = init_environment_for_test_session(
        request,
        "v4",
        env_options=dict(store_location_media=["default", CUSTOM_MEDIUM]),
        on_masters_started_func=create_custom_medium,
    )
    return environment


@pytest.fixture(scope="class")
def test_environment_for_yamr(request):
    environment = init_environment_for_test_session(request, "yamr")
    return environment


@pytest.fixture(scope="class")
def test_environment_multicell(request):
    environment = init_environment_for_test_session(
        request,
        "native_multicell",
        env_options={"secondary_cell_count": 2})
    return environment


@pytest.fixture(scope="class")
def test_environment_job_archive(request):
    environment = init_environment_for_test_session(
        request,
        "job_archive",
        delta_dynamic_node_config={
            "%true": {
                "exec_node": {
                    "job_reporter": {
                        "reporting_period": 10,
                        "min_repeat_delay": 10,
                        "max_repeat_delay": 10,
                    }
                },
            }
        },
        delta_scheduler_config={
            "scheduler": {
                "enable_job_reporter": True,
                "enable_job_spec_reporter": True,
            },
        },
    )

    sync_create_cell()
    init_operations_archive.create_tables_latest_version(yt, override_tablet_cell_bundle="default")
    return environment


def _init_porto_environment(request, mode, **kwargs):
    layer_directory = "//layers"
    layer_files = {
        "system_layer_path": "exec.tar.gz",
        "default_layer_path": "rootfs.tar.gz",
    }
    layer_paths = {key: f"{layer_directory}/{filename}" for key, filename in layer_files.items()}

    job_events_directory = get_job_events_directory()
    local_temp_directory = tempfile.mkdtemp(prefix="porto_job_files_", dir=os.path.abspath(get_tests_sandbox()))
    os.chmod(local_temp_directory, 0o755)
    python_executable = os.path.abspath(sys.executable)
    yt_output = os.environ.get("YT_OUTPUT")
    output_path = os.path.realpath(yt_output) if yt_output else None

    def modify_configs(configs):
        for node_config in configs["node"]:
            # Jobs use absolute paths for breakpoints and locally supplied Python job files.
            node_config["exec_node"].setdefault("root_fs_binds", []).extend([
                {
                    "internal_path": job_events_directory,
                    "external_path": job_events_directory,
                    "read_only": False,
                },
                {
                    "internal_path": local_temp_directory,
                    "external_path": local_temp_directory,
                    "read_only": True,
                },
                {
                    "internal_path": python_executable,
                    "external_path": os.path.realpath(python_executable),
                    "read_only": True,
                },
            ])

            if output_path:
                # Charge layer import to the test job when the layer location is in YT_OUTPUT's tmpfs.
                for location in node_config["data_node"]["volume_manager"]["layer_locations"]:
                    if os.path.commonpath((output_path, os.path.realpath(location["path"]))) == output_path:
                        location.setdefault("resides_on_tmpfs", True)

    environment = init_environment_for_test_session(
        request,
        mode,
        env_options={
            "use_porto_for_servers": True,
        },
        delta_controller_agent_config={
            "controller_agent": layer_paths,
        },
        modify_configs_func=modify_configs,
        need_suid=True,
        **kwargs,
    )
    environment.config["local_temp_directory"] = local_temp_directory

    yt.create("map_node", layer_directory)
    for key, filename in layer_files.items():
        cypress_path = layer_paths[key]
        yt.create("file", cypress_path, attributes={
            "replication_factor": 1,
        })
        with open(os.path.join("rootfs", filename), "rb") as layer:
            yt.write_file(cypress_path, layer)

    return environment


@pytest.fixture(scope="class")
def test_environment_job_archive_porto(request):
    environment = _init_porto_environment(
        request,
        "job_archive",
        delta_node_config={
            "exec_node": {
                "slot_manager": {
                    "enforce_job_control": True,
                    "job_environment": {
                        "type": "porto",
                    },
                },
            },
        },
        delta_dynamic_node_config={
            "%true": {
                "exec_node": {
                    "job_reporter": {
                        "reporting_period": 10,
                        "min_repeat_delay": 10,
                        "max_repeat_delay": 10,
                    }
                }
            }
        },
        delta_scheduler_config={
            "scheduler": {
                "enable_job_reporter": True,
                "enable_job_spec_reporter": True,
            },
        },
    )

    sync_create_cell()
    init_operations_archive.create_tables_latest_version(yt, override_tablet_cell_bundle="default")
    return environment


@pytest.fixture(scope="class")
def test_environment_with_porto(request):
    return _init_porto_environment(
        request,
        mode="v4",
        delta_node_config={
            "exec_node": {
                "slot_manager": {
                    "enforce_job_control": True,
                    "job_environment": {
                        "type": "porto",
                        "use_short_container_names": True,
                    },
                },
                "job_proxy": {
                    "test_poll_job_shell": True,
                },
            }
        },
    )


@pytest.fixture(scope="class", params=["v4", "rpc"])
def test_environment_with_increased_memory(request):
    environment = init_environment_for_test_session(
        request,
        request.param,
        env_options=dict(jobs_resource_limits={"memory": 8 * GB}),
    )

    return environment


def _yt_env(request, test_environment):
    """ YT cluster fixture.
        Uses test_environment fixture.
        Starts YT cluster once per session but checks its health before each test function.
    """
    test_environment.check_liveness()
    test_environment.reload_global_configuration()
    test_function_setup()
    register_test_function_finalizer(request)
    return test_environment


@pytest.fixture(scope="function")
def yt_env(request, test_environment):
    return _yt_env(request, test_environment)


@pytest.fixture(scope="function")
def yt_env_v4(request, test_environment_v4):
    return _yt_env(request, test_environment_v4)


@pytest.fixture(scope="function")
def yt_env_with_framing(request, test_environment_with_framing):
    return _yt_env(request, test_environment_with_framing)


@pytest.fixture(scope="function")
def yt_env_with_rpc(request, test_environment_with_rpc):
    return _yt_env(request, test_environment_with_rpc)


@pytest.fixture(scope="function")
def yt_env_with_rpc_v3(request, test_environment_with_rpc_v3):
    return _yt_env(request, test_environment_with_rpc_v3)


@pytest.fixture(scope="function")
def yt_env_with_authentication(request, test_environment_with_authentication):
    return _yt_env(request, test_environment_with_authentication)


@pytest.fixture(scope="function")
def yt_env_with_authentication_rpc(request, test_environment_with_authentication_rpc):
    return _yt_env(request, test_environment_with_authentication_rpc)


@pytest.fixture(scope="function")
def yt_env_chaos(request, test_environment_chaos):
    return _yt_env(request, test_environment_chaos)


@pytest.fixture(scope="function")
def yt_env_hydra(request, test_environment_hydra):
    return _yt_env(request, test_environment_hydra)


@pytest.fixture(scope="function")
def yt_env_custom_medium(request, test_environment_custom_medium):
    return _yt_env(request, test_environment_custom_medium)


@pytest.fixture(scope="function")
def test_dynamic_library(request, yt_env_with_increased_memory):
    libs_dir = os.path.abspath("yt_test_modules")
    dependant_lib_output = os.path.join(libs_dir, "yt_test_dynamic_library.so")

    # Adding this pseudo-module to sys.modules and ensuring it will be collected with
    # its dependency (libgetnumber.so)
    module = types.ModuleType("yt_test_dynamic_library")
    module.__file__ = dependant_lib_output
    sys.modules["yt_test_dynamic_library"] = module

    def finalizer():
        del sys.modules["yt_test_dynamic_library"]

    request.addfinalizer(finalizer)
    return libs_dir, "libgetnumber.so"


@pytest.fixture(scope="function")
def config(yt_env):
    """ Test environment startup config fixture
        Used in tests to restore config after changes.
    """
    return deepcopy(yt_env.config)


@pytest.fixture(scope="function")
def yt_env_for_yamr(request, test_environment_for_yamr):
    """ YT cluster fixture for Yamr mode tests.
        Uses test_environment_for_yamr fixture.
        Starts YT cluster once per session but checks its health
        before each test function.
    """
    test_environment_for_yamr.check_liveness()
    test_environment_for_yamr.reload_global_configuration()

    yt.set_yamr_mode()
    yt.config["yamr_mode"]["treat_unexisting_as_empty"] = False
    if not yt.exists("//sys/empty_yamr_table"):
        yt.create("table", "//sys/empty_yamr_table", recursive=True)
    if not yt.is_sorted("//sys/empty_yamr_table"):
        yt.run_sort("//sys/empty_yamr_table", "//sys/empty_yamr_table", sort_by=["key", "subkey"])
    yt.config["yamr_mode"]["treat_unexisting_as_empty"] = True
    yt.config["default_value_of_raw_option"] = True

    test_function_setup()
    register_test_function_finalizer(request)
    return test_environment_for_yamr


@pytest.fixture(scope="function")
def yt_env_multicell(request, test_environment_multicell):
    """ YT cluster fixture for tests with multiple cells.
    """
    test_environment_multicell.check_liveness()
    test_environment_multicell.reload_global_configuration()
    test_function_setup()
    register_test_function_finalizer(request)
    setup_secondary_master_cell_roles()
    return test_environment_multicell


@pytest.fixture(scope="function")
def yt_env_job_archive(request, test_environment_job_archive):
    """ YT cluster fixture for tests that require job archive
    """
    test_environment_job_archive.check_liveness()
    test_environment_job_archive.reload_global_configuration()
    test_function_setup()
    register_test_function_finalizer(request, remove_operations_archive=False)
    return test_environment_job_archive


@pytest.fixture(scope="function")
def yt_env_job_archive_porto(request, test_environment_job_archive_porto):
    """ YT cluster fixture for tests that require job archive and porto
    """
    test_environment_job_archive_porto.check_liveness()
    test_environment_job_archive_porto.reload_global_configuration()
    test_function_setup()
    register_test_function_finalizer(request, remove_operations_archive=False)
    return test_environment_job_archive_porto


@pytest.fixture(scope="function")
def yt_env_with_porto(request, test_environment_with_porto):
    """ YT cluster fixture for tests that require "porto" instead of "cgroups"
    """
    test_environment_with_porto.check_liveness()
    test_environment_with_porto.reload_global_configuration()
    test_function_setup()
    register_test_function_finalizer(request)
    return test_environment_with_porto


@pytest.fixture(scope="function")
def yt_env_with_increased_memory(request, test_environment_with_increased_memory):
    test_environment_with_increased_memory.check_liveness()
    test_environment_with_increased_memory.reload_global_configuration()
    test_function_setup()
    register_test_function_finalizer(request)
    return test_environment_with_increased_memory


def _yt_query_tracker(test_env):
    """ YT cluster fixture for tests that require query tracker
    """
    env = test_env.env
    cell_id = yt.create("tablet_cell")
    wait(lambda: yt.get("//sys/tablet_cells/{0}/@health".format(cell_id)) == "good")
    query_tracker = QueryTracker()
    config = query_tracker.get_default_config(0)
    config["count"] = 1
    # Simon says "Prepare!", Simon says "Init!", Simon says "Run! Wait!"...
    query_tracker.prepare(env, config)
    query_tracker.init()
    query_tracker.run()
    query_tracker.wait()

    return query_tracker


@pytest.fixture(scope="class")
def yt_query_tracker(test_environment):
    if test_environment.config["api_version"] == "v3":
        pytest.skip("Query tracker is not supported in v3")
    return _yt_query_tracker(test_environment)


@pytest.fixture(scope="class")
def yt_query_tracker_v4(test_environment_v4):
    return _yt_query_tracker(test_environment_v4)


@pytest.fixture(scope="function")
def job_events(request):
    return create_job_events()


@pytest.hookimpl
def pytest_enter_pdb(config, pdb):

    if config and hasattr(config, 'current_test_log_path') and os.path.exists(config.current_test_log_path):
        yt_host, yt_port = None, None
        cur_host = socket.gethostname()

        for line, _ in zip(open(config.current_test_log_path, "r"), range(1000)):
            # http proxy
            res = re.search(r"Perform HTTP get request https?:\/\/(.+?):(\d+)\/api", line)
            if res:
                yt_host, yt_port = res.groups()
                break
            # backup (for rpc)
            res = re.search(r"(localhost):(\d+)", line)
            if res:
                yt_host, yt_port = res.groups()

        if yt_host:
            print("")
            print("Local YT cluster is still available for this test.")
            print("  Use: `yt --proxy \"http://{}:{}\" list /` to connect".format(yt_host, yt_port))
            print("   or: `yt --proxy \"http://{}:{}\" list /`".format(cur_host, yt_port))
            print("   or: \"{}\" (take care about network availability (f.e. port range))".format(UI_ADDRESS_PATTERN.format(cluster_name=cur_host + ":" + yt_port)))
            print("\n" + "-" * 128)
