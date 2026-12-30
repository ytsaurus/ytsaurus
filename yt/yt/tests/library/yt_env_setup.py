import yt_commands
import yt_error_codes
import yt_sequoia_helpers
import yt_scheduler_helpers

try:
    from yt_tests_settings import has_tvm_service_support
except ImportError:
    from yt_tests_opensource_settings import has_tvm_service_support

from yt.common import YtError
from yt.environment import YTInstance, arcadia_interop
from yt.environment.api import LocalYtConfig
from yt.environment.helpers import (
    emergency_exit_within_tests,
    find_cri_endpoint,
)
from yt.environment.porto_helpers import porto_available
from yt.environment.default_config import (
    get_dynamic_cypress_proxy_config,
    get_dynamic_master_config,
)
from yt.environment.helpers import (  # noqa
    Restarter,
    SCHEDULERS_SERVICE,
    CONTROLLER_AGENTS_SERVICE,
    NODES_SERVICE,
    CHAOS_NODES_SERVICE,
    MASTERS_SERVICE,
    MASTER_CACHES_SERVICE,
    CHAOS_CACHES_SERVICE,
    QUEUE_AGENTS_SERVICE,
    CYPRESS_PROXIES_SERVICE,
    RPC_PROXIES_SERVICE,
    HTTP_PROXIES_SERVICE,
    KAFKA_PROXIES_SERVICE,
    OFFSHORE_DATA_GATEWAYS_SERVICE,
    CYPRESS_PROXIES_SERVICE,
)

import yt.sequoia_tools as yt_sequoia

from yt.test_helpers import wait, WaitFailed, get_work_path, get_build_root, get_tests_sandbox, log_level_override
import yt.test_helpers.cleanup as test_cleanup

from yt.common import YtResponseError, format_error, update_inplace as _update_inplace
import yt.logger

from yt_driver_bindings import reopen_logs
from yt_helpers import master_exit_read_only_sync

import yt.yson as yson

import pytest

import copy
import gc
import os
import stat
import sys
import logging
import decorator
import functools
import shutil
import hashlib
import math

from time import sleep, time
from threading import Thread
from concurrent.futures import ThreadPoolExecutor, wait as wait_for_futures

OUTPUT_PATH = None
SANDBOX_ROOTDIR = None
_MR_PORTO_LAYER_DIR = "//layers"
_MR_PORTO_LAYER_FILES = {
    "system_layer_path": "exec.tar.gz",
    "default_layer_path": "rootfs.tar.gz",
}
ROOTFS_LAYER_PATH = _MR_PORTO_LAYER_DIR + "/" + _MR_PORTO_LAYER_FILES["default_layer_path"]

_DEFAULT_MEDIUM_NAME = "default"
_DEFAULT_MEDIUM_CONFIG = {
    _DEFAULT_MEDIUM_NAME: {},
}
# Settings of a MEDIUM_CONFIG entry; "locations_per_node" is either a count for every node or a
# {node index: count} mapping, the nodes it omits holding none of that medium.
_MEDIUM_SETTING_DEFAULTS = {
    "locations_per_node": 1,
    "create_at_master": True,
    "master_attributes": {},
}

##################################################################


# TODO(ignat): make original `update_inplace` safe (YT-24956).
def update_inplace(object, patch):
    return _update_inplace(object, copy.deepcopy(patch))


##################################################################


def with_portals_dir(func):
    """Asks the environment for a //portals map node for the duration of the test."""
    func.requires_portals_dir = True
    return func


def with_cypress_dir(func):
    """Provide //cypress outside Sequoia even when //tmp is a rootstock."""
    func.requires_cypress_dir = True
    return func


def _get_extra_test_dirs(method, cluster_index):
    if cluster_index != 0:
        return
    if getattr(method, "requires_portals_dir", False):
        yield "//portals"
    if getattr(method, "requires_cypress_dir", False):
        yield "//cypress"


def with_additional_threads(func=None, *, max_workers=None):
    if func is None:
        return lambda func: with_additional_threads(func, max_workers=max_workers)

    def wrapper(func, self, *args, **kwargs):
        executor = ThreadPoolExecutor(max_workers=max_workers)
        self._additional_executor = executor
        self._additional_futures = []
        try:
            with executor:
                result = func(self, *args, **kwargs)
                for future in self._additional_futures:
                    future.result()
                return result
        finally:
            del self._additional_executor
            del self._additional_futures

    return decorator.decorate(func, wrapper)


##################################################################


def prepare_yatest_environment(need_suid, artifact_components=None, force_create_environment=False, extra_artifact_components=None):
    yt.logger.LOGGER.setLevel(logging.DEBUG)
    artifact_components = artifact_components or {}

    global OUTPUT_PATH
    global SANDBOX_ROOTDIR

    # This env var is used for determining if we are in Devtools' ytexec environment or not.
    ytrecipe = os.environ.get("YT_OUTPUT") is not None

    bin_paths = []
    for path_suffix, components in (("", artifact_components), ("extra", extra_artifact_components)):
        if components is None:
            bin_paths.append(None)
            continue
        destination = os.path.join(get_work_path(), "build", "suid" if need_suid else "nosuid", path_suffix)

        if "trunk" in artifact_components:
            # Explicitly specifying trunk components is not necessary as we already assume
            # any component to be taken from trunk by default. We still allow doing that for clarity.
            # So just skip such components.
            artifact_components.pop("trunk")

        bin_path = os.path.join(destination, "bin")

        if (force_create_environment or artifact_components) and os.path.exists(destination):
            shutil.rmtree(destination)

        if not os.path.exists(destination):
            os.makedirs(destination)
            path = arcadia_interop.prepare_yt_environment(
                destination,
                binary_root=get_build_root(),
                need_suid=need_suid and not ytrecipe,
                artifact_components=components,
            )
            assert path == bin_path

        bin_paths.append(bin_path)

    SANDBOX_ROOTDIR = get_tests_sandbox(arcadia_suffix=None)
    if arcadia_interop.yatest_common is not None:
        OUTPUT_PATH = arcadia_interop.yatest_common.output_path()
    else:
        OUTPUT_PATH = SANDBOX_ROOTDIR

    return bin_paths


def search_binary_path(binary_name):
    return arcadia_interop.search_binary_path(binary_name, binary_root=get_build_root())


def _configure_cri_socket_group(job_environment):
    # Job proxy needs the runtime socket to start sidecars. CRI only inherits
    # the node's primary GID unless a supplementary group is requested.
    if "container_user_group_name" in job_environment or os.geteuid() == 0:
        return

    endpoint = job_environment.get("cri_executor", {}).get("runtime_endpoint")
    if not endpoint:
        return
    path = endpoint.removeprefix("unix://")
    if not os.path.isabs(path):
        return

    info = os.stat(path)
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid == os.geteuid() or info.st_gid == os.getegid():
        return
    if info.st_mode & stat.S_IWOTH or not (info.st_mode & stat.S_IWGRP):
        return
    if info.st_gid not in os.getgroups():
        return

    import grp

    try:
        job_environment["container_user_group_name"] = grp.getgrgid(info.st_gid).gr_name
    except KeyError:
        logging.warning("Cannot resolve group %s for CRI socket %s", info.st_gid, path)


def _retry_with_gc_collect(func, driver=None):
    while True:
        try:
            func()
            break
        except YtResponseError:
            yt_commands.gc_collect(driver=driver)


def find_ut_file(file_name):
    import library.python.resource as rs

    with open(file_name, "wb") as bc:
        bc_content = rs.find("/llvm_bc/" + file_name.split(".")[0])
        bc.write(bc_content)
    return file_name


def skip_if_porto(func):
    def wrapper(func, self, *args, **kwargs):
        if hasattr(self, "USE_PORTO") and self.USE_PORTO:
            pytest.skip("This test does not support Porto isolation")
        return func(self, *args, **kwargs)

    return decorator.decorate(func, wrapper)


def get_sanitizer_type():
    if arcadia_interop.yatest_common is None:
        return None

    try:
        return arcadia_interop.yatest_common.context.sanitize
    except NotImplementedError:
        # This method is called from is_{asan,msan}_build which may be
        # called outside of testing runtime. For example, when one test
        # imports class from another test, Arcadia binary python building
        # system collects dependencies; during that process class code is
        # interpreted, and if one of the tests imposes pytest.mark.skipif
        # depending on sanitizer type, error is raised.
        #
        # We do not want error to be raised in this case as it breaks
        # Arcadia's import_test.
        return None


def is_asan_build():
    return get_sanitizer_type() == "address"


def is_msan_build():
    return get_sanitizer_type() == "memory"


def is_tsan_build():
    return get_sanitizer_type() == "thread"


def is_sanitizer_build():
    return bool(get_sanitizer_type())


def is_debug_build():
    if arcadia_interop.yatest_common is None:
        return False

    return "debug" in arcadia_interop.yatest_common.context.build_type


def skip_if_rpc_driver_backend(func):
    def wrapper(func, self, *args, **kwargs):
        if self.DRIVER_BACKEND == "rpc":
            pytest.skip("This test is not supported with RPC proxy driver backend")
        return func(self, *args, **kwargs)

    return decorator.decorate(func, wrapper)


def parametrize_external(func):
    spec = decorator.getfullargspec(func)
    index = spec.args.index("external")

    def wrapper(func, self, *args, **kwargs):
        external = args[index - 1]
        if external is True and self.NUM_SECONDARY_MASTER_CELLS == 0:
            pytest.skip("No secondary cells")
        if external is False and self.ENABLE_TMP_ROOTSTOCK:
            pytest.skip("Non-external nodes are not supported in Sequoia")
        return func(self, *args, **kwargs)

    return pytest.mark.parametrize("external", [False, True])(decorator.decorate(func, wrapper))


def _adjust_footprint_memory_for_asan():
    # A gift from Asanta Klaus.
    return {
        "footprint_memory": 1024 ** 3,
        "exec_footprint_memory": 1024 ** 3,
    } if is_asan_build() else {}


class Checker(Thread):
    def __init__(self, check_function):
        super(Checker, self).__init__()
        self._check_function = check_function
        self._active = None

    def start(self):
        self._active = True
        super(Checker, self).start()

    def run(self):
        while self._active:
            now = time()
            self._check_function()
            delta = time() - now
            if delta > 0.1:
                print("Check took %lf seconds" % delta, file=sys.stderr)
            sleep(1.0)

    def stop(self):
        self._active = False
        self.join()


class OverrideConfig:
    """
    Wrapping config in this object prevents inheritance of subclasses configs.

    Usage example:
    ```
    class SomeTest(...):
       DELTA_QUEUE_CONSUMER_REGISTRATION_MANAGER_CONFIG = OverrideConfig({
           ... Actual config here ...
       })
    ```
    """

    def __init__(self, config):
        self.config = config


class YTEnvSetup(object):
    NUM_MASTERS = 3
    NUM_CLOCKS = 0
    NUM_DISCOVERY_SERVERS = 0
    NUM_TIMESTAMP_PROVIDERS = 0
    NUM_NONVOTING_MASTERS = 0
    NUM_SECONDARY_MASTER_CELLS = 0
    DEFER_SECONDARY_CELL_START = False
    ENABLE_SECONDARY_CELLS_CLEANUP = True
    MASTER_CELL_DESCRIPTORS = {}
    CHUNK_HOST_CELL_TAGS = []
    NUM_NODES = 5
    DEFER_NODE_START = False
    NUM_CHAOS_NODES = 0
    DEFER_CHAOS_NODE_START = False
    NUM_MASTER_CACHES = 0
    NUM_CHAOS_CACHES = 0
    NUM_SCHEDULERS = 0
    DEFER_SCHEDULER_START = False
    REMOVE_OPERATIONS_ARCHIVE_ON_TEARDOWN = True
    NUM_CONTROLLER_AGENTS = None
    DEFER_CONTROLLER_AGENT_START = False
    ENABLE_HTTP_PROXY = False
    ENABLE_CHYT_HTTP_PROXIES = False
    ENABLE_CHYT_HTTPS_PROXIES = False
    NUM_HTTP_PROXIES = 1
    ENABLE_RPC_PROXY = None
    NUM_RPC_PROXIES = 2
    DRIVER_BACKEND = "native"
    NODE_PORT_SET_SIZE = None
    # Store location media of the primary cluster, laid out over the locations in declaration order;
    # the settings are optional, see _MEDIUM_SETTING_DEFAULTS. An asymmetric layout spells out the
    # per-node counts of every medium involved, including the default one; each node must end up with
    # the same number of locations. A remote or ground cluster keeps the default medium unless it
    # declares a MEDIUM_CONFIG_REMOTE_<i> / MEDIUM_CONFIG_GROUND of its own.
    MEDIUM_CONFIG = _DEFAULT_MEDIUM_CONFIG
    JOB_PROXY_LOG_LOCATION_COUNT = 1
    ARTIFACT_COMPONENTS = {}
    EXTRA_ARTIFACT_COMPONENTS = None
    FORCE_CREATE_ENVIRONMENT = False
    NUM_CELL_BALANCERS = 0
    ENABLE_BUNDLE_CONTROLLER = False
    NUM_QUEUE_AGENTS = 0
    NUM_KAFKA_PROXIES = 0
    NUM_TABLET_BALANCERS = 0
    NUM_CYPRESS_PROXIES = 1
    NUM_REPLICATED_TABLE_TRACKERS = 0
    NUM_OFFSHORE_DATA_GATEWAYS = 0
    ENABLE_RESOURCE_TRACKING = False
    ENABLE_TVM_ONLY_PROXIES = False
    ENABLE_DYNAMIC_TABLE_COLUMN_RENAMES = True
    ENABLE_STATIC_DROP_COLUMN = True
    ENABLE_DYNAMIC_DROP_COLUMN = True
    ENABLE_STATIC_STRUCT_FIELD_RENAMING = False
    ENABLE_DYNAMIC_STRUCT_FIELD_RENAMING = False
    ENABLE_STATIC_STRUCT_FIELD_REMOVAL = False
    ENABLE_DYNAMIC_STRUCT_FIELD_REMOVAL = False

    ENABLE_TLS = None

    JOB_PROXY_LOGGING = {"mode": "per_job_directory"}

    DELTA_NODE_FLAVORS = []

    DELTA_QUEUE_CONSUMER_REGISTRATION_MANAGER_CONFIG = {}

    DELTA_DRIVER_CONFIG = {}
    DELTA_DRIVER_LOGGING_CONFIG = {}
    DELTA_RPC_DRIVER_CONFIG = {}
    DELTA_MASTER_CONFIG = {}
    DELTA_DYNAMIC_MASTER_CONFIG = {}
    DELTA_NODE_CONFIG = {
        "tablet_node": {
            "changelogs": {
                "writer": {
                    "enable_checksums": True,
                }
            }
        }
    }
    DELTA_DYNAMIC_NODE_CONFIG = {}
    DELTA_CHAOS_NODE_CONFIG = {}
    DELTA_SCHEDULER_CONFIG = {}
    DELTA_CONTROLLER_AGENT_CONFIG = {}
    _DEFAULT_DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            **_adjust_footprint_memory_for_asan(),
            "enable_table_column_renaming": True,
        },
    }
    DELTA_HTTP_PROXY_CONFIG = {}
    DELTA_RPC_PROXY_CONFIG = {
        "api_service": {
            "enable_large_columnar_statistics": True,
        },
    }
    DELTA_DYNAMIC_RPC_PROXY_CONFIG = {}
    DELTA_CELL_BALANCER_CONFIG = {}
    DELTA_TABLET_BALANCER_CONFIG = {}
    DELTA_MASTER_CACHE_CONFIG = {}
    DELTA_CHAOS_CACHE_CONFIG = {}
    DELTA_OFFSHORE_DATA_GATEWAY_CONFIG = {}
    DELTA_QUEUE_AGENT_CONFIG = {}
    DELTA_KAFKA_PROXY_CONFIG = {}
    DELTA_CYPRESS_PROXY_CONFIG = {}
    DELTA_CYPRESS_PROXY_DYNAMIC_CONFIG = {}

    DELTA_LOCAL_YT_CONFIG = {}

    ENABLE_TCMALLOC_PROFILING = False

    USE_PORTO = False  # Enables use_slot_user_id, use_porto_for_servers, jobs_environment_type="porto"
    USE_SLOT_USER_ID = None  # If set explicitly, overrides USE_PORTO.
    JOB_ENVIRONMENT_TYPE = None  # "porto", "cri"
    USE_DYNAMIC_TABLES = False
    USE_MASTER_CACHE = False
    USE_PERMISSION_CACHE = True
    # USE_SEQUOIA overrides this setting.
    USE_PRIMARY_CLOCKS = True

    USE_SEQUOIA = False
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = False
    VALIDATE_SEQUOIA_TREE_CONSISTENCY = False
    ENABLE_GROUND_TABLE_MOUNT_CACHE = True
    ENABLE_SYS_OPERATIONS_ROOTSTOCK = False

    # Ground cluster should be lean by default.
    NUM_MASTERS_GROUND = 1
    NUM_NODES_GROUND = 1
    NUM_HTTP_PROXIES_GROUND = 0
    NUM_RPC_PROXIES_GROUND = 1
    NUM_SCHEDULERS_GROUND = 0
    NUM_NONVOTING_MASTERS_GROUND = 0
    NUM_SECONDARY_MASTER_CELLS_GROUND = 0
    NUM_CHAOS_NODES_GROUND = 0
    NUM_MASTER_CACHES_GROUND = 0
    NUM_CHAOS_CACHES_GROUND = 0
    NUM_CELL_BALANCERS_GROUND = 0
    NUM_CONTROLLER_AGENTS_GROUND = 0
    NUM_QUEUE_AGENTS_GROUND = 0
    NUM_TABLET_BALANCERS_GROUND = 0
    NUM_CYPRESS_PROXIES_GROUND = 0

    ENABLE_TMP_ROOTSTOCK = False
    ENABLE_TMP_PORTAL = False
    ENABLE_TABLET_BALANCER = False
    ENABLE_STANDALONE_TABLET_BALANCER = False
    ENABLE_STANDALONE_REPLICATED_TABLE_TRACKER = False

    NUM_REMOTE_CLUSTERS = 0
    NUM_TEST_PARTITIONS = 1
    CLASS_TEST_LIMIT = 8 * 60  # limits all test cases in class duration inside partition (seconds)
    NODE_IO_ENGINE_TYPE = None  # use "thread_pool" or "uring"
    NODE_USE_DIRECT_IO_FOR_READS = "never"

    # COMPAT(kvk1920)
    TEST_MAINTENANCE_FLAGS = False

    WAIT_FOR_DYNAMIC_CONFIG = True
    FORCE_ABORT_TRANSACTIONS_ON_CLEANUP = False

    ENABLE_MULTIDAEMON = False

    ENABLE_LOG_COMPRESSION = True

    @classmethod
    def is_multicell(cls):
        return cls.NUM_SECONDARY_MASTER_CELLS > 0

    @classmethod
    def get_num_secondary_master_cells(cls):
        return cls.NUM_SECONDARY_MASTER_CELLS

    # To be redefined in successors
    @classmethod
    def modify_master_config(cls, config, multidaemon_config, cell_index, cell_tag, peer_index, cluster_index):
        pass

    @classmethod
    def modify_clock_config(cls, config, cluster_index, master_cell_tag):
        pass

    @classmethod
    def modify_scheduler_config(cls, config, cluster_index):
        pass

    @classmethod
    def modify_queue_agent_config(cls, config):
        pass

    @classmethod
    def modify_kafka_proxy_config(cls, config):
        pass

    @classmethod
    def modify_controller_agent_config(cls, config, cluster_index):
        pass

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        pass

    @classmethod
    def modify_chaos_node_config(cls, config, cluster_index):
        pass

    @classmethod
    def modify_http_proxy_config(cls, config, cluster_index, multidaemon_config, proxy_index):
        pass

    @classmethod
    def modify_rpc_proxy_config(cls, config, cluster_index, multidaemon_config, proxy_index):
        pass

    @classmethod
    def modify_driver_config(cls, config):
        pass

    @classmethod
    def modify_cell_balancer_config(cls, config):
        pass

    @classmethod
    def modify_tablet_balancer_config(cls, config, multidaemon_config):
        pass

    @classmethod
    def modify_cypress_proxy_config(cls, config, cluster_index):
        pass

    @classmethod
    def modify_master_cache_config(cls, config):
        pass

    @classmethod
    def modify_chaos_cache_config(cls, config):
        pass

    @classmethod
    def modify_offshore_data_gateway_config(cls, config, cluster_index):
        pass

    @classmethod
    def modify_timestamp_providers_configs(cls, timestamp_providers_configs, clock_configs, yt_configs):
        return False

    @classmethod
    def modify_cluster_connection_config(cls, config, cluster_index):
        pass

    @classmethod
    def on_masters_started(cls):
        pass

    @classmethod
    def get_ground_index_offset(cls):
        return cls.NUM_REMOTE_CLUSTERS + 1

    @classmethod
    def _is_ground_cluster(cls, cluster_index):
        return cluster_index >= cls.get_ground_index_offset()

    @classmethod
    def _get_param_real_name(cls, name, cluster_index):
        if cluster_index == 0:
            primary_cluster_param_name = f"{name}_PRIMARY"
            if hasattr(cls, primary_cluster_param_name):
                return primary_cluster_param_name
            return name

        if cls._is_ground_cluster(cluster_index):
            non_ground_cluster_index = cluster_index - cls.get_ground_index_offset()
            if non_ground_cluster_index != 0:
                param_name = f"{name}_REMOTE_{non_ground_cluster_index - 1}_GROUND"
                if hasattr(cls, param_name):
                    return param_name
            param_name = f"{name}_GROUND"
            if hasattr(cls, param_name):
                return param_name

        param_name = f"{name}_REMOTE_{cluster_index - 1}"
        if hasattr(cls, param_name):
            return param_name

        return name

    @classmethod
    def find_node_with_flavors(self, required_flavors):
        for node in yt_commands.get("//sys/cluster_nodes"):
            flavors = yt_commands.get("//sys/cluster_nodes/{}/@flavors".format(node))
            found = (sorted(flavors) == sorted(required_flavors))
            if found:
                return node
        return None

    @classmethod
    def get_param(cls, name, cluster_index):
        actual_name = cls._get_param_real_name(name, cluster_index)

        return getattr(cls, actual_name)

    @classmethod
    def get_declared_medium_config(cls, cluster_index):
        param_name = cls._get_param_real_name("MEDIUM_CONFIG", cluster_index)
        # Only the primary cluster inherits the bare MEDIUM_CONFIG: a remote or ground cluster that
        # declares none of its own keeps the default medium, so no media are created there.
        if cluster_index != 0 and param_name == "MEDIUM_CONFIG":
            return _DEFAULT_MEDIUM_CONFIG
        return getattr(cls, param_name)

    @classmethod
    def validate_medium_config(cls, cluster_index):
        medium_config = cls.get_declared_medium_config(cluster_index)
        assert medium_config, "MEDIUM_CONFIG must declare at least one medium"

        for medium_name, settings in medium_config.items():
            assert isinstance(settings, dict), \
                f"Medium {medium_name!r} settings must be a dict"
            unknown_settings = settings.keys() - _MEDIUM_SETTING_DEFAULTS.keys()
            assert not unknown_settings, \
                f"Medium {medium_name!r} carries unknown settings {sorted(unknown_settings)}"

        media_without_locations = sorted(
            medium_name
            for medium_name, settings in medium_config.items()
            if "locations_per_node" not in settings)
        assert not media_without_locations or len(media_without_locations) == len(medium_config), \
            f'Media {media_without_locations} must state "locations_per_node" too, since another medium states its own'

        for medium_name, settings in cls.get_medium_config(cluster_index).items():
            locations_per_node = settings["locations_per_node"]
            if isinstance(locations_per_node, dict):
                node_count = cls.get_param("NUM_NODES", cluster_index)
                assert all(type(node) is int for node in locations_per_node), \
                    f'Medium {medium_name!r} must key "locations_per_node" by integer node indexes'
                assert all(0 <= node < node_count for node in locations_per_node), \
                    f"Medium {medium_name!r} is assigned to nodes outside [0, {node_count})"
                assert locations_per_node, \
                    f"Medium {medium_name!r} is held by no node"
                counts = locations_per_node.values()
            else:
                counts = [locations_per_node]
            # bool is a subclass of int; reject it.
            assert all(type(count) is int for count in counts), \
                f'Medium {medium_name!r} has a non-integer "locations_per_node"'
            assert all(count >= 1 for count in counts), \
                f"Medium {medium_name!r} must take at least one store location where it is held"

            create_at_master = settings["create_at_master"]
            assert isinstance(create_at_master, bool), \
                f'Medium {medium_name!r} has a non-boolean "create_at_master"'
            assert create_at_master or medium_name != _DEFAULT_MEDIUM_NAME, \
                f'Medium {medium_name!r} is builtin, "create_at_master" cannot be false'

            master_attributes = settings["master_attributes"]
            assert isinstance(master_attributes, dict), \
                f'Medium {medium_name!r} has a non-dict "master_attributes"'
            assert "name" not in master_attributes, \
                f"Medium {medium_name!r} cannot override its own name"
            assert create_at_master or not master_attributes, \
                f"Medium {medium_name!r} is not created at master, its creation attributes cannot be applied"
            assert not master_attributes or medium_name != _DEFAULT_MEDIUM_NAME, \
                f"Medium {medium_name!r} is builtin, its creation attributes cannot be applied"

    @classmethod
    def get_medium_config(cls, cluster_index):
        return {
            medium_name: {**_MEDIUM_SETTING_DEFAULTS, **settings}
            for medium_name, settings in cls.get_declared_medium_config(cluster_index).items()
        }

    @classmethod
    def get_store_location_media(cls, cluster_index, node_index):
        media = []
        for medium_name, settings in cls.get_medium_config(cluster_index).items():
            locations_per_node = settings["locations_per_node"]
            count = locations_per_node.get(node_index, 0) \
                if isinstance(locations_per_node, dict) else locations_per_node
            media += [medium_name] * count
        return media

    @classmethod
    def get_store_location_count(cls, cluster_index):
        # One count is generated for every node; a node whose media differ in number trips the
        # assertion in assign_store_location_media.
        return len(cls.get_store_location_media(cluster_index, 0))

    @classmethod
    def assign_store_location_media(cls, config, cluster_index, node_index):
        media = cls.get_store_location_media(cluster_index, node_index)
        store_locations = config["data_node"]["store_locations"]
        assert len(store_locations) == len(media), \
            f"Store location count {len(store_locations)} does not match media {media}"
        for store_location, medium_name in zip(store_locations, media):
            store_location["medium_name"] = medium_name

    @classmethod
    def create_store_location_media(cls, cluster_index):
        medium_config = cls.get_medium_config(cluster_index)
        if medium_config.keys() == {_DEFAULT_MEDIUM_NAME}:
            return

        cluster_name = cls.get_cluster_name(cluster_index)
        driver = yt_commands.get_driver(cluster=cluster_name)
        assert driver is not None, f"No driver for cluster {cluster_name}"
        for medium_name, settings in medium_config.items():
            medium_exists = yt_commands.exists(f"//sys/media/{medium_name}", driver=driver)
            if not settings["create_at_master"]:
                assert not medium_exists, \
                    f"Medium {medium_name!r} must not exist at master"
                continue
            if medium_exists:
                assert not settings["master_attributes"], \
                    f"Medium {medium_name!r} already exists, its creation attributes cannot be applied"
                continue
            yt_commands.create_domestic_medium(
                medium_name,
                # create_domestic_medium inserts "name" into the dict it is given.
                attributes=dict(settings["master_attributes"]),
                driver=driver)

    @classmethod
    def partition_items(cls, items):
        if cls.NUM_TEST_PARTITIONS == 1:
            return [items]

        # Rendezvous hashing with bounded loads: no partition exceeds ceil(n / N) tests,
        # and adding or removing a test moves only a few others unless ceil(n / N) changes.
        # NB: Assignment depends on the whole set of collected items, so it must be the same
        # when listing and when running tests.
        def get_hash(key):
            return hashlib.md5(key.encode("utf-8")).hexdigest()

        capacity = math.ceil(len(items) / cls.NUM_TEST_PARTITIONS)
        partitions = [[] for _ in range(cls.NUM_TEST_PARTITIONS)]
        for item in sorted(items, key=lambda item: get_hash(item.nodeid)):
            index = max(
                (index for index, partition in enumerate(partitions) if len(partition) < capacity),
                key=lambda index: get_hash(f"{item.nodeid}#{index}"))
            partitions[index].append(item)
        return partitions

    @classmethod
    def modify_driver_logging_config(cls, config):
        cls._apply_effective_config_patch(config, "DELTA_DRIVER_LOGGING_CONFIG")

    @classmethod
    def master_cell_tag_from_cell_index(cls, cell_index, cluster_index=0):
        return (cluster_index + 1) * 10 + cell_index

    @classmethod
    def master_cell_index_from_cell_tag(cls, cell_tag, cluster_index=0):
        return cell_tag - (cluster_index + 1) * 10

    @classmethod
    def has_ground(cls, cluster_index=0):
        return cls.get_param("USE_SEQUOIA", cluster_index) and not cls._is_ground_cluster(cluster_index)

    @classmethod
    def clock_cluster_tag(cls, cluster_index=0):
        if cls.has_ground(cluster_index):
            return (cluster_index + cls.get_ground_index_offset() + 1) * 10
        else:
            return cls.master_cell_tag_from_cell_index(0, cluster_index)

    @classmethod
    def create_yt_cluster_instance(cls, index, path):
        cls.validate_medium_config(index)

        modify_configs_func = functools.partial(cls.apply_config_patches, cluster_index=index, cluster_path=path)
        modify_dynamic_configs_func = functools.partial(cls.apply_node_dynamic_config_patches, cluster_index=index)
        modify_rpc_proxy_dynamic_configs_func = functools.partial(cls.apply_rpc_proxy_dynamic_config_patches, cluster_index=index)
        modify_driver_logging_config_func = cls.modify_driver_logging_config

        yt.logger.info("Creating cluster instance")

        if hasattr(cls, "USE_NATIVE_AUTH"):
            use_native_auth = getattr(cls, "USE_NATIVE_AUTH")
        else:
            use_native_auth = has_tvm_service_support

        secondary_cell_count = 0 if cls._is_ground_cluster(index) else cls.get_param("NUM_SECONDARY_MASTER_CELLS", index)
        cypress_proxy_count = 0 if cls._is_ground_cluster(index) else cls.get_param("NUM_CYPRESS_PROXIES", index)
        if not cls.get_param("USE_SEQUOIA", index) and not cls._cypress_proxies_properly_supported():
            cypress_proxy_count = 0

        clock_count = 0
        if cls.get_param("USE_SEQUOIA", index):
            if cls._is_ground_cluster(index):
                clock_count = cls.get_param("NUM_CLOCKS", index - cls.get_ground_index_offset())
        elif index == 0 or not cls.get_param("USE_PRIMARY_CLOCKS", index):
            clock_count = cls.get_param("NUM_CLOCKS", index)

        primary_cell_tag = cls.master_cell_tag_from_cell_index(0, index)
        clock_cluster_tag = cls.clock_cluster_tag(index)

        if cls.USE_SLOT_USER_ID is None:
            use_slot_user_id = cls.USE_PORTO
        else:
            use_slot_user_id = cls.USE_SLOT_USER_ID

        enable_multidaemon = cls.ENABLE_MULTIDAEMON and not cls.USE_PORTO  # TODO(nadya73): Remove porto condition when it will be fixed.
        if os.environ.get("YT_DISABLE_MULTIDAEMON"):
            enable_multidaemon = False

        enable_tls = cls.ENABLE_TLS
        if enable_tls is None and bool(os.environ.get("YT_ENABLE_TLS")):
            enable_tls = True

        job_proxy_logging = cls.get_param("JOB_PROXY_LOGGING", index)
        # COMPAT(pogorelov): drop after migrating compat tests in 25.1
        if "node" in cls.ARTIFACT_COMPONENTS.get("24_2", []):
            if "mode" in job_proxy_logging:
                job_proxy_logging["mode"] = "simple"
            enable_legacy_logging_scheme = True
        else:
            enable_legacy_logging_scheme = False

        delta_global_cluster_connection_config = {
            "object_life_stage_check_period": 100,
        }
        # Exercise two-phase table operation routing for Cypress nodes with trunk Cypress Proxies.
        # Pre-trunk Cypress Proxies do not support two-phase table operation RPCs yet.
        if (
            cypress_proxy_count > 0
            and not cls.get_param("USE_SEQUOIA", index)
            and not any(
                version != "trunk" and "cypress-proxy" in components
                for version, components in cls.ARTIFACT_COMPONENTS.items()
            )
        ):
            delta_global_cluster_connection_config["use_cypress_proxy_for_two_phase_table_operations"] = True

        if cls.get_param("USE_SEQUOIA", index):
            update_inplace(delta_global_cluster_connection_config, {
                "sequoia_retries": {
                    "enable": True,
                },
                "sequoia_transaction_type_to_timeout": {
                    "cypress_modification": 5000,
                    "cypress_transaction_mirroring": 5000,
                    "response_keeper": 5000,
                    "ground_update_queue_flush": 5000,
                },
                # NB: default backoff is 3 seconds. It's too long. Typical
                # Sequoia tx lives no longer than 300ms.
                "transaction_manager": {
                    "enable_exponential_retry_backoffs": True,
                    "retry_backoffs": {
                        "min_backoff": 300,
                        "max_backoff": 1500,
                        "backoff_multiplier": 1.2,
                    },
                },
            })
        if cls._is_ground_cluster(index):
            delta_global_cluster_connection_config["permission_cache"] = {
                "expire_after_successful_update_time": 60000,
                "refresh_time": 60000,
                "expire_after_failed_update_time": 1000,
                "expire_after_access_time": 300000,
            }
            if cls.get_param("ENABLE_GROUND_TABLE_MOUNT_CACHE", index):
                delta_global_cluster_connection_config["table_mount_cache"] = {
                    "expire_after_successful_update_time": 60000,
                    "refresh_time": 60000,
                    "expiration_period": 60000,
                    "expire_after_failed_update_time": 1000,
                    "expire_after_access_time": 300000,
                }

        local_yt_config = {}
        cls._apply_effective_config_patch(local_yt_config, "DELTA_LOCAL_YT_CONFIG", index)

        if not cls.get_param("ENABLE_TCMALLOC_PROFILING", index):
            local_yt_config.setdefault("tcmalloc_profile_sampling_rate", 0)

        yt_config = LocalYtConfig(
            use_porto_for_servers=cls.USE_PORTO,
            jobs_environment_type=cls._get_effective_job_environment_type(),
            use_slot_user_id=use_slot_user_id,
            native_client_supported=True,
            master_count=cls.get_param("NUM_MASTERS", index),
            nonvoting_master_count=cls.get_param("NUM_NONVOTING_MASTERS", index),
            secondary_cell_count=secondary_cell_count,
            defer_secondary_cell_start=cls.get_param("DEFER_SECONDARY_CELL_START", index),
            clock_count=clock_count,
            timestamp_provider_count=cls.get_param("NUM_TIMESTAMP_PROVIDERS", index),
            cell_balancer_count=cls.get_param("NUM_CELL_BALANCERS", index),
            enable_bundle_controller=cls.get_param("ENABLE_BUNDLE_CONTROLLER", index),
            discovery_server_count=cls.get_param("NUM_DISCOVERY_SERVERS", index),
            queue_agent_count=cls.get_param("NUM_QUEUE_AGENTS", index),
            kafka_proxy_count=cls.get_param("NUM_KAFKA_PROXIES", index),
            node_count=cls.get_param("NUM_NODES", index),
            defer_node_start=cls.get_param("DEFER_NODE_START", index),
            chaos_node_count=cls.get_param("NUM_CHAOS_NODES", index),
            defer_chaos_node_start=cls.get_param("DEFER_CHAOS_NODE_START", index),
            master_cache_count=cls.get_param("NUM_MASTER_CACHES", index),
            chaos_cache_count=cls.get_param("NUM_CHAOS_CACHES", index),
            scheduler_count=cls.get_param("NUM_SCHEDULERS", index),
            defer_scheduler_start=cls.get_param("DEFER_SCHEDULER_START", index),
            job_proxy_logging=job_proxy_logging,
            controller_agent_count=(
                cls.get_param("NUM_CONTROLLER_AGENTS", index)
                if cls.get_param("NUM_CONTROLLER_AGENTS", index) is not None
                else cls.get_param("NUM_SCHEDULERS", index)),
            tablet_balancer_count=cls.get_param("NUM_TABLET_BALANCERS", index),
            defer_controller_agent_start=cls.get_param("DEFER_CONTROLLER_AGENT_START", index),
            http_proxy_count=(
                cls.get_param("NUM_HTTP_PROXIES", index) if cls.get_param("ENABLE_HTTP_PROXY", index) else 0),
            rpc_proxy_count=(
                cls.get_param("NUM_RPC_PROXIES", index) if cls.get_param("ENABLE_RPC_PROXY", index) else 0),
            cypress_proxy_count=cypress_proxy_count,
            replicated_table_tracker_count=cls.get_param("NUM_REPLICATED_TABLE_TRACKERS", index),
            offshore_data_gateway_count=cls.get_param("NUM_OFFSHORE_DATA_GATEWAYS", index),
            enable_master_cache=cls.get_param("USE_MASTER_CACHE", index),
            enable_permission_cache=cls.get_param("USE_PERMISSION_CACHE", index),
            primary_cell_tag=primary_cell_tag,
            has_ground=cls.has_ground(index),
            clock_cluster_tag=clock_cluster_tag,
            enable_structured_logging=True,
            enable_log_compression=cls.ENABLE_LOG_COMPRESSION,
            log_compression_method="zstd" if cls.ENABLE_LOG_COMPRESSION else None,
            node_port_set_size=cls.get_param("NODE_PORT_SET_SIZE", index),
            store_location_count=cls.get_store_location_count(index),
            job_proxy_log_location_count=cls.get_param("JOB_PROXY_LOG_LOCATION_COUNT", index),
            node_io_engine_type=cls.get_param("NODE_IO_ENGINE_TYPE", index),
            node_use_direct_io_for_reads=cls.get_param("NODE_USE_DIRECT_IO_FOR_READS", index),
            cluster_name=cls.get_cluster_name(index),
            enable_resource_tracking=cls.get_param("ENABLE_RESOURCE_TRACKING", index),
            enable_tvm_only_proxies=cls.get_param("ENABLE_TVM_ONLY_PROXIES", index),
            mock_tvm_id=(1000 + index if use_native_auth else None),
            enable_tls=enable_tls,
            enable_legacy_logging_scheme=enable_legacy_logging_scheme,
            wait_for_dynamic_config=cls.WAIT_FOR_DYNAMIC_CONFIG,
            enable_chyt_http_proxies=cls.get_param("ENABLE_CHYT_HTTP_PROXIES", index),
            enable_chyt_https_proxies=cls.get_param("ENABLE_CHYT_HTTPS_PROXIES", index),
            delta_global_cluster_connection_config=delta_global_cluster_connection_config,
            enable_multidaemon=enable_multidaemon,
            **local_yt_config,
        )

        if enable_tls:
            if cls._is_ground_cluster(index) or cls.has_ground(index):
                primary_index = index % cls.get_ground_index_offset()
                ground_index = primary_index + cls.get_ground_index_offset()
                yt_config.peer_alternative_host_name = cls.get_cluster_name(primary_index) + "_or_" + cls.get_cluster_name(ground_index)
            if index < cls.get_ground_index_offset() and cls.get_param("USE_SEQUOIA", index):
                for attr in [
                    "internal_ca_cert",
                    "internal_ca_cert_key",
                    "rpc_cert",
                    "rpc_cert_key",
                    "rpc_client_cert",
                    "rpc_client_cert_key",
                ]:
                    setattr(yt_config, attr, getattr(cls.ground_envs[index].yt_config, attr))

        if yt_config.jobs_environment_type == "porto" and not porto_available():
            pytest.skip("Porto is not available")

        if yt_config.jobs_environment_type == "cri" and yt_config.cri_endpoint is None:
            in_sandbox = os.getenv("YT_CRI_MODE") == "sandbox"
            endpoint = os.getenv("CONTAINER_RUNTIME_ENDPOINT")
            if in_sandbox and not endpoint:
                pytest.fail("The Sandbox containerd recipe did not set CONTAINER_RUNTIME_ENDPOINT")
            yt_config.cri_endpoint = find_cri_endpoint()
            if yt_config.cri_endpoint is None:
                if in_sandbox:
                    pytest.fail(f"Cannot connect to Sandbox containerd at {endpoint}")
                pytest.skip("CRI endpoint not found")

        # NB: all Sequoia-related flags should be set before other components
        # start.
        if index < cls.get_ground_index_offset() and cls.get_param("USE_SEQUOIA", index):
            def modify_master_dynamic_configs_func(config, ytserver_version):
                return cls._apply_master_dynamic_config_patches(config, index)
        else:
            modify_master_dynamic_configs_func = None

        instance = YTInstance(
            path,
            yt_config,
            watcher_config={"disable_logrotate": True},
            kill_child_processes=True,
            modify_configs_func=modify_configs_func,
            modify_dynamic_configs_func=modify_dynamic_configs_func,
            stderrs_path=os.path.join(
                OUTPUT_PATH,
                "yt_stderrs",
                cls.run_name,
                str(index)),
            external_bin_path=cls.bin_path,
            modify_driver_logging_config_func=modify_driver_logging_config_func,
            modify_master_dynamic_configs_func=modify_master_dynamic_configs_func,
            modify_rpc_proxy_dynamic_configs_func=modify_rpc_proxy_dynamic_configs_func,
        )

        instance._cluster_name = cls.get_cluster_name(index)
        setattr(instance, "_default_driver_backend", cls.get_param("DRIVER_BACKEND", index))

        return instance

    @classmethod
    def get_cluster_name(cls, cluster_index):
        if cluster_index == 0:
            return "primary"
        if cluster_index <= cls.NUM_REMOTE_CLUSTERS:
            return "remote_" + str(cluster_index - 1)
        if cluster_index == cls.get_ground_index_offset():
            return "primary_ground"
        return "remote_{}_ground".format(cluster_index - cls.get_ground_index_offset() - 1)

    @classmethod
    def get_cluster_path(cls, cluster_index):
        if cluster_index == 0:
            return cls.primary_cluster_path
        return os.path.join(cls.path_to_run, cls.get_cluster_name(cluster_index))

    # NB: Does not return ground clusters.
    @classmethod
    def get_cluster_names(cls):
        return [cls.get_cluster_name(cluster_index) for cluster_index in range(cls.NUM_REMOTE_CLUSTERS + 1)]

    @classmethod
    def is_sequoia_used(cls):
        for cluster_index in range(cls.NUM_REMOTE_CLUSTERS + 1):
            if cls.get_param("USE_SEQUOIA", cluster_index):
                return True
        return False

    @classmethod
    def _get_effective_job_environment_type(cls):
        return "porto" if cls.USE_PORTO else cls.JOB_ENVIRONMENT_TYPE

    @classmethod
    def _should_setup_mr_porto_layers(cls, cluster_index):
        return (
            cls.get_param("NUM_SCHEDULERS", cluster_index) > 0
            and cls._get_effective_job_environment_type() == "porto"
        )

    @classmethod
    def _get_mr_porto_layer_paths(cls):
        return {
            key: _MR_PORTO_LAYER_DIR + "/" + file_name
            for key, file_name in _MR_PORTO_LAYER_FILES.items()
        }

    @classmethod
    def _upload_mr_porto_layers_to_cypress(cls, driver):
        layer_dir = "rootfs"
        for file_name in _MR_PORTO_LAYER_FILES.values():
            layer_path = os.path.join(layer_dir, file_name)
            assert os.path.isfile(layer_path), f"MR Porto layer {layer_path} is missing"

        if not yt_commands.exists(_MR_PORTO_LAYER_DIR, driver=driver):
            yt_commands.create("map_node", _MR_PORTO_LAYER_DIR, driver=driver)

        nodes = yt_commands.get("//sys/cluster_nodes", attributes=["flavors"], driver=driver)
        data_node_count = sum(
            "data" in node.attributes.get("flavors", ["data"])
            for node in nodes.values()
        )
        assert data_node_count > 0, "Cannot upload MR Porto layers without data nodes"
        replication_factor = min(2, data_node_count)

        for file_name in _MR_PORTO_LAYER_FILES.values():
            cypress_path = _MR_PORTO_LAYER_DIR + "/" + file_name
            assert not yt_commands.exists(cypress_path, driver=driver), \
                f"MR Porto layer {cypress_path} already exists"
            yt_commands.create(
                "file",
                cypress_path,
                attributes={"replication_factor": replication_factor},
                driver=driver)
            with open(os.path.join(layer_dir, file_name), "rb") as layer_file:
                yt_commands.write_file(cypress_path, layer_file.read(), driver=driver)

            for chunk_id in yt_commands.get(cypress_path + "/@chunk_ids", driver=driver):
                wait(lambda chunk_id=chunk_id: len({
                    str(replica) for replica in yt_commands.get(
                        "#{}/@stored_replicas".format(chunk_id), driver=driver)
                }) >= replication_factor, timeout=60)

    @classmethod
    def setup_class(cls, test_name=None, run_id=None):
        logging.basicConfig(level=logging.INFO)

        cls.CHUNK_HOST_CELL_TAGS = sorted(
            int(cell_tag)
            for cell_tag, descriptor in cls.MASTER_CELL_DESCRIPTORS.items()
            if "chunk_host" in descriptor["roles"]
        )

        # COMPAT(kvk1920): drop when compat tests version will become >= 25.2.
        cls._maybe_skip_compat_tests_for_sequoia()

        cls._start_time = time()

        need_suid = False
        cls.cleanup_root_files = False
        if cls.USE_PORTO:
            need_suid = True
            cls.cleanup_root_files = True

        # Initialize `cls` fields before actual setup to make teardown correct.

        cls.ground_envs = []
        # TODO(ignat): Rename Env to env
        cls.Env = None
        cls.remote_envs = []
        cls._remote_start_executor = None
        cls._remote_start_futures = []

        if test_name is None:
            # Classes in different modules may share a name; their working directories must not.
            test_name = f"{cls.__module__.rsplit('.', 1)[-1]}.{cls.__name__}"
        cls.test_name = test_name

        cls.liveness_checkers = []

        log_rotator = Checker(reopen_logs)
        log_rotator.daemon = True
        log_rotator.start()
        cls.liveness_checkers.append(log_rotator)

        # The following line initializes SANDBOX_ROOTDIR.
        cls.bin_path, cls.extra_bin_path = prepare_yatest_environment(
            need_suid=need_suid,
            artifact_components=cls.ARTIFACT_COMPONENTS,
            force_create_environment=cls.FORCE_CREATE_ENVIRONMENT,
            extra_artifact_components=cls.EXTRA_ARTIFACT_COMPONENTS,
        )
        cls.path_to_test = os.path.join(SANDBOX_ROOTDIR, test_name)

        cls.run_id = None
        cls.path_to_run = cls.path_to_test

        cls.run_name = os.path.basename(cls.path_to_run)

        if os.environ.get("YT_OUTPUT") is None:
            disk_path = SANDBOX_ROOTDIR
        else:
            disk_path = os.environ.get("HDD_PATH")

        cls.default_disk_path = os.path.join(disk_path, cls.run_name, "disk_default")
        cls.ssd_disk_path = os.path.join(disk_path, cls.run_name, "disk_ssd")

        cls.fake_default_disk_path = os.path.join(
            OUTPUT_PATH,
            cls.run_name,
            "disk_default")
        cls.fake_ssd_disk_path = os.path.join(
            OUTPUT_PATH,
            cls.run_name,
            "disk_ssd")

        cls.primary_cluster_path = cls.path_to_run
        if cls.NUM_REMOTE_CLUSTERS > 0 or cls.is_sequoia_used():
            cls.primary_cluster_path = os.path.join(cls.path_to_run, "primary")

        if cls.is_sequoia_used():
            cls.USE_PRIMARY_CLOCKS = False

        if cls.is_sequoia_used() != cls.VALIDATE_SEQUOIA_TREE_CONSISTENCY:
            cls.VALIDATE_SEQUOIA_TREE_CONSISTENCY = False

        try:
            cls.start_envs()
            for cluster_index, env in enumerate(cls.combined_envs):
                if env is None or not cls._should_setup_mr_porto_layers(cluster_index):
                    continue

                assert not cls.get_param("DEFER_SECONDARY_CELL_START", cluster_index), \
                    "MR Porto layers do not support DEFER_SECONDARY_CELL_START"
                driver = yt_commands.get_driver(cluster=cls.get_cluster_name(cluster_index))
                yt_commands.wait_for_nodes(driver=driver)
                yt_commands.wait_for_chunk_replicator_enabled(driver=driver)
                cls._upload_mr_porto_layers_to_cypress(driver)
        except:  # noqa
            cls.teardown_class()
            raise

        # COMPAT(apachee): Temporary workaround until YT-26157 is present in all yt packages used for tests,
        # yt flow tests in particular (they use ytflow_latest package and rely on YTEnvSetup).
        if cls.get_param("NUM_QUEUE_AGENTS", 0) > 0 and yt_commands.exists("//sys/users/root/@allow_create_secondary_indices"):
            yt_commands.set("//sys/users/root/@allow_create_secondary_indices", True)

    @classmethod
    def _cypress_proxies_properly_supported(cls):
        # COMPAT(kvk1920)
        for version, components in cls.ARTIFACT_COMPONENTS.items():
            if ("master" in components or "cypress_proxy" in components) and version in ("23_2", "24_1", "24_2", "25_1"):
                return False

        return True

    @classmethod
    def _maybe_skip_compat_tests_for_sequoia(cls):
        if not cls.ENABLE_TMP_ROOTSTOCK and not cls.ENABLE_SYS_OPERATIONS_ROOTSTOCK:
            return

        master_version = None
        for version, components in cls.ARTIFACT_COMPONENTS.items():
            if "master" in components:
                try:
                    master_version = tuple(map(int, version.split("_")))
                except ValueError:
                    pass

        if master_version is not None and master_version < (25, 2):
            pytest.skip(reason="Sequoia doesn't work before 25.2")

    @classmethod
    def _setup_cluster_configuration(cls, index, clusters, client):
        cluster_name = cls.get_cluster_name(index)

        batch_client = client.create_batch_client(raise_errors=True)
        batch_client.set("//sys/@cluster_name", cluster_name)
        batch_client.set("//sys/clusters", clusters)
        batch_client.set("//sys/@cluster_connection", clusters[cluster_name])
        batch_client.commit_batch()

    @classmethod
    def start_envs(cls):
        # Ground clusters instantiation.
        if any(cls.get_param("USE_SEQUOIA", index) for index in range(cls.NUM_REMOTE_CLUSTERS + 1)):
            for original_cluster_index in range(cls.NUM_REMOTE_CLUSTERS + 1):
                if cls.get_param("USE_SEQUOIA", original_cluster_index):
                    cluster_index = original_cluster_index + cls.get_ground_index_offset()
                    cluster_path = cls.get_cluster_path(cluster_index)
                    cls.ground_envs.append(cls.create_yt_cluster_instance(cluster_index, cluster_path))
                else:
                    cls.ground_envs.append(None)

        # Primary cluster instantiation.
        cls.Env = cls.create_yt_cluster_instance(0, cls.get_cluster_path(0))

        # Remote clusters instantiation.
        for cluster_index in range(1, cls.NUM_REMOTE_CLUSTERS + 1):
            cluster_path = cls.get_cluster_path(cluster_index)
            cls.remote_envs.append(cls.create_yt_cluster_instance(cluster_index, cluster_path))

        # All at once so one can copy alien entries between them
        cluster_envs = [cls.Env] + cls.remote_envs
        timestamp_provider_configs = [
            cluster_env.get_cluster_configuration()["timestamp_provider"] for cluster_env in cluster_envs
        ]
        clock_configs = [
            cluster_env.get_cluster_configuration()["clock"] for cluster_env in cluster_envs
        ]
        yt_configs = [cluster_env.yt_config for cluster_env in cluster_envs]
        if cls.modify_timestamp_providers_configs(timestamp_provider_configs, clock_configs, yt_configs):
            for cluster_env in cluster_envs:
                cluster_env.rewrite_timestamp_provider_configs()

        latest_run_path = os.path.join(cls.path_to_test, "run_latest")
        if os.path.exists(latest_run_path):
            os.remove(latest_run_path)
        os.symlink(cls.path_to_run, latest_run_path)

        yt_commands.is_multicell = cls.is_multicell()
        yt_commands.path_to_run_tests = cls.path_to_run
        cls.combined_envs = cluster_envs + cls.ground_envs

        if len(cls.Env.configs["master"]) > 0:
            clusters = {
                instance._cluster_name: instance.get_cluster_configuration()["cluster_connection"]
                for instance in cls.combined_envs if instance is not None
            }
        else:
            clusters = None

        def on_masters_started(cluster_index, client):
            if clusters is not None:
                cls._setup_cluster_configuration(cluster_index, clusters, client)
            if cls.has_ground(cluster_index):
                cls._setup_sequoia_tables(cluster_index)
            cls.create_store_location_media(cluster_index)
            if cluster_index == 0:
                cls.on_masters_started()

        # Ground clusters must be initialized before primary cluster's scheduler
        # is started.
        yt_commands.init_drivers(cls.ground_envs)
        for cluster_index in range(cls.NUM_REMOTE_CLUSTERS + 1):
            if not cls.get_param("USE_SEQUOIA", cluster_index):
                continue
            env = cls.ground_envs[cluster_index]
            assert env is not None
            ground_cluster_index = cluster_index + cls.get_ground_index_offset()
            env.start(on_masters_started_func=lambda client: on_masters_started(ground_cluster_index, client))
        yt_commands.wait_drivers()

        yt_commands.init_drivers(cls.combined_envs)

        cls.Env.start(on_masters_started_func=lambda client: on_masters_started(0, client))

        def start_remote_env(cluster_index):
            env = cls.combined_envs[cluster_index]
            env.start(on_masters_started_func=lambda client: on_masters_started(cluster_index, client))

        if cls.remote_envs:
            # Parent-death signals follow the spawning thread, whose lifetime must cover the servers.
            cls._remote_start_executor = ThreadPoolExecutor(max_workers=cls.NUM_REMOTE_CLUSTERS)
            for cluster_index in range(1, cls.NUM_REMOTE_CLUSTERS + 1):
                cls._remote_start_futures.append(cls._remote_start_executor.submit(start_remote_env, cluster_index))
            wait_for_futures(cls._remote_start_futures)
            for future in cls._remote_start_futures:
                future.result()

        yt_commands.wait_drivers()

        # Set proper master dynamic config with master roles before creating any objects at the cluster.
        dynamic_master_config = cls._apply_master_dynamic_config_patches(get_dynamic_master_config(), cluster_index=0)
        yt_commands.set("//sys/@config", dynamic_master_config)

        for env in cls.combined_envs:
            if env is None:
                continue
            liveness_checker = Checker(lambda env=env: env.check_liveness(callback_func=emergency_exit_within_tests))
            liveness_checker.daemon = True
            liveness_checker.start()
            cls.liveness_checkers.append(liveness_checker)

        # TODO(babenko): wait for cluster sync
        if cls.remote_envs:
            sleep(1.0)

        for cluster_index in range(1 + len(cls.remote_envs)):
            if cls.get_param("NUM_SCHEDULERS", cluster_index) == 0:
                continue

            driver = yt_commands.get_driver(cluster=cls.get_cluster_name(cluster_index))
            if yt_commands.is_multicell and not cls.DEFER_SECONDARY_CELL_START:
                if cls.get_param("ENABLE_SYS_OPERATIONS_ROOTSTOCK", cluster_index):
                    cls._wait_for_sequoia_node_host_available(driver, cluster_index)
                    yt_commands.remove("//sys/operations", force=True, driver=driver)
                    yt_commands.create("rootstock", "//sys/operations", force=True, driver=driver)
                elif "11" in cls.get_param("MASTER_CELL_DESCRIPTORS", 0) and \
                        "cypress_node_host" in cls.MASTER_CELL_DESCRIPTORS["11"]["roles"]:
                    yt_commands.remove("//sys/operations", force=True, driver=driver)
                    yt_commands.create(
                        "portal_entrance",
                        "//sys/operations",
                        attributes={"exit_cell_tag": 11},
                        driver=driver)

        if cls.USE_DYNAMIC_TABLES:
            for cluster_index in range(cls.NUM_REMOTE_CLUSTERS + 1):
                driver = yt_commands.get_driver(cluster=cls.get_cluster_name(cluster_index))
                if driver is None:
                    continue
                # Raise dynamic tables limits since they are zero by default.
                yt_commands.set(
                    "//sys/accounts/tmp/@resource_limits/tablet_count",
                    10000,
                    driver=driver,
                )
                yt_commands.set(
                    "//sys/accounts/tmp/@resource_limits/tablet_static_memory",
                    1024 * 1024 * 1024,
                    driver=driver,
                )

                if cls.ENABLE_BUNDLE_CONTROLLER:
                    if not yt_commands.exists("//sys/bundle_controller/config", driver=driver):
                        yt_commands.create(
                            "document",
                            "//sys/bundle_controller/config",
                            attributes={"value": {}},
                            force=True,
                            driver=driver)

                if cls.ENABLE_STANDALONE_TABLET_BALANCER:
                    if not yt_commands.exists("//sys/tablet_balancer/config", driver=driver):
                        yt_commands.create(
                            "document",
                            "//sys/tablet_balancer/config",
                            attributes={"value": {}},
                            force=True,
                            driver=driver)

    @classmethod
    def _setup_sequoia_tables(cls, cluster_index):
        cluster_name = cls.get_cluster_name(cluster_index)
        ground_driver = yt_sequoia_helpers.get_ground_driver(cluster=cluster_name)
        app = yt_sequoia_helpers.create_sequoia_tool(cluster=cluster_name)

        ground_reign = app.try_get_target_reign()
        assert ground_reign is not None

        for bundle in ("sequoia-cypress", "sequoia-chunks"):
            yt_commands.create_tablet_cell_bundle(
                bundle,
                attributes=copy.deepcopy(yt_sequoia_helpers.CELL_BUNDLE_CONFIG),
                driver=ground_driver)
        ground_index = cluster_index + cls.get_ground_index_offset()
        cls._restore_sequoia_bundles_options(ground_index)
        yt_sequoia.initialization.initialize_ground(app, ground_reign)
        for bundle in ("sequoia-cypress", "sequoia-chunks"):
            yt_commands.sync_create_cells(
                1,
                tablet_cell_bundle=bundle,
                driver=ground_driver)
        yt_sequoia.initialization.mount_tables(app, ground_reign)

    @classmethod
    def apply_node_dynamic_config_patches(cls, config, ytserver_version, cluster_index):
        node_version = None
        controller_agent_version = None

        for version, components in cls.ARTIFACT_COMPONENTS.items():
            if "node" in components:
                node_version = version
            if "controller-agent" in components:
                controller_agent_version = version

        resend_full_job_info = False
        if (node_version or "25_2") <= "25_1":
            resend_full_job_info = True

        if (controller_agent_version or "25_2") <= "25_1":
            resend_full_job_info = True

        if resend_full_job_info:
            yt_commands.print_debug("Resend full job info is enabled")
            config["%true"]["exec_node"]["controller_agent_connector"]["resend_full_job_info"] = True

        config["%true"]["exec_node"].setdefault("chunk_cache", {})["disk_space_gap_bytes"] = 0

        cls._apply_effective_config_patch(config, "DELTA_DYNAMIC_NODE_CONFIG", cluster_index)

        if cls._is_ground_cluster(cluster_index):
            config["%true"]["tablet_node"].setdefault("security_manager", {})
            config["%true"]["tablet_node"]["security_manager"].setdefault("resource_limits_cache", {})
            config["%true"]["tablet_node"]["security_manager"]["resource_limits_cache"] = {
                "expire_after_successful_update_time": 45000,
                "refresh_time": 45000,
                "expiration_period": 45000,
                "expire_after_failed_update_time": 1000,
                "expire_after_access_time": 120000,
            }

        return config

    @classmethod
    def apply_rpc_proxy_dynamic_config_patches(cls, config, ytserver_version, cluster_index):
        cls._apply_effective_config_patch(config, "DELTA_DYNAMIC_RPC_PROXY_CONFIG", cluster_index)
        return config

    @classmethod
    def _validate_cell_descriptors(cls, cluster_index, cell_tags):
        if cluster_index >= cls.get_ground_index_offset():
            return

        for cell_tag in cls.get_param("MASTER_CELL_DESCRIPTORS", cluster_index):
            assert cell_tag in cell_tags, (
                f"Unknown master cell tag {cell_tag} in MASTER_CELL_DESCRIPTORS "
                f"(cluster index: {cluster_index}, configured cell tags: {cell_tags})"
            )

    @classmethod
    def apply_config_patches(cls, configs, ytserver_version, cluster_index, cluster_path):
        cell_tags = [configs["master"]["primary_cell_tag"]] + configs["master"]["secondary_cell_tags"]
        cls._validate_cell_descriptors(cluster_index, cell_tags)
        multidaemon_config = configs["multi"]

        for cell_index, cell_tag in enumerate(cell_tags):
            for peer_index, config in enumerate(configs["master"][cell_tag]):
                cls._apply_effective_config_patch(config, "DELTA_MASTER_CONFIG", cluster_index)
                if not cls.get_param("USE_SEQUOIA", cluster_index):
                    config["skip_sequoia_initialization"] = True
                cls.update_timestamp_provider_config(config, cluster_index)
                cls.update_sequoia_connection_config(config["cluster_connection"], cluster_index)
                cls.update_transaction_supervisor_config(config, cluster_index)
                cls.update_master_replication_card_cache_config(
                    config,
                    cluster_index,
                    configs["cluster_connection"]
                )
                cls.modify_master_config(config, multidaemon_config, cell_index, cell_tag, peer_index, cluster_index)
                multidaemon_config["daemons"][f"master_{cell_index}_{peer_index}"]["config"] = config

        for index, config in enumerate(configs["scheduler"]):
            cls._apply_effective_config_patch(config, "DELTA_SCHEDULER_CONFIG", cluster_index)

            if cls.get_param("ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA", cluster_index):
                # TODO(kvk1920): wait_for_ground_sync().
                # NB: default backoff is 15 seconds, but primary cluster's
                # cluster directory syncs in about 1 second.
                update_inplace(config, {
                    "connect_retry_backoff_time": 1000,
                })

            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_scheduler_config(config, cluster_index)
            multidaemon_config["daemons"][f"scheduler_{index}"]["config"] = config

        for index, config in enumerate(configs["clock"][configs["clock"]["cell_tag"]]):
            cls.modify_clock_config(config, cluster_index, configs["master"]["primary_cell_tag"])
            multidaemon_config["daemons"][f"clock_{index}"]["config"] = config

        for index, config in enumerate(configs["queue_agent"]):
            cls._apply_effective_config_patch(config, "DELTA_QUEUE_AGENT_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_queue_agent_config(config)
            multidaemon_config["daemons"][f"queue_agent_{index}"]["config"] = config

        for index, config in enumerate(configs["kafka_proxy"]):
            cls._apply_effective_config_patch(config, "DELTA_KAFKA_PROXY_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_kafka_proxy_config(config)
            multidaemon_config["daemons"][f"kafka_proxy_{index}"]["config"] = config

        for index, config in enumerate(configs["cell_balancer"]):
            cls._apply_effective_config_patch(config, "DELTA_CELL_BALANCER_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_cell_balancer_config(config)
            multidaemon_config["daemons"][f"cell_balancer_{index}"]["config"] = config

        for index, config in enumerate(configs["tablet_balancer"]):
            cls._apply_effective_config_patch(config, "DELTA_TABLET_BALANCER_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_tablet_balancer_config(config, multidaemon_config)
            multidaemon_config["daemons"][f"tablet_balancer_{index}"]["config"] = config

        for index, config in enumerate(configs["master_cache"]):
            cls._apply_effective_config_patch(config, "DELTA_MASTER_CACHE_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_master_cache_config(config)
            multidaemon_config["daemons"][f"master_cache_{index}"]["config"] = config

        for index, config in enumerate(configs["chaos_cache"]):
            cls._apply_effective_config_patch(config, "DELTA_CHAOS_CACHE_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_chaos_cache_config(config)
            multidaemon_config["daemons"][f"chaos_cache_{index}"]["config"] = config

        for index, config in enumerate(configs["offshore_data_gateway"]):
            cls._apply_effective_config_patch(config, "DELTA_OFFSHORE_DATA_GATEWAY_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_offshore_data_gateway_config(config, multidaemon_config)
            multidaemon_config["daemons"][f"offshore_data_gateway_{index}"]["config"] = config

        yt_output = os.environ.get("YT_OUTPUT")
        job_python_dir = os.environ.get("YT_JOB_PYTHON_DIR")
        for index, config in enumerate(configs["controller_agent"]):
            update_inplace(config, YTEnvSetup._DEFAULT_DELTA_CONTROLLER_AGENT_CONFIG)

            if yt_output and job_python_dir and cls._get_effective_job_environment_type() in (None, "simple"):
                # YT recipe stages build dependencies in tmpfs.
                python_dir = os.path.join(get_build_root(), job_python_dir)
                environment = config["controller_agent"]["environment"]
                environment["PATH"] = os.pathsep.join([python_dir, os.defpath])

            master_version = "trunk"
            controller_agent_version = "trunk"
            for version, components in cls.ARTIFACT_COMPONENTS.items():
                if "master" in components:
                    master_version = version
                if "controller_agent" in components:
                    controller_agent_version = version

            if not cls._is_ground_cluster(index) and \
                    (cls.get_param("ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA", index) or
                     cls.get_param("ENABLE_SYS_OPERATIONS_ROOTSTOCK", index)):
                assert cls.get_param("ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA", index)

                # COMPAT(kvk1920)
                if controller_agent_version != "trunk" and controller_agent_version < "25_4":
                    update_inplace(config, {
                        "set_committed_attribute_via_transaction_action": False,
                        "commit_operation_cypress_node_changes_via_system_transaction": True,
                    })

            # COMPAT(kvk1920)
            if (controller_agent_version == "trunk" or controller_agent_version >= "26_1") and \
                    (master_version == "trunk" or master_version >= "26_1"):
                yt_commands.print_debug("Using lazy trasaction externalization in CA")
                update_inplace(config, {"controller_agent": {
                    "use_lazy_transaction_externalization": True,
                }})

            # COMPAT(pogorelov): controller-agent versions before 26.2 default to
            # the legacy sorted pool; force the new one to match trunk behavior.
            controller_agent_version = None
            for version, components in cls.ARTIFACT_COMPONENTS.items():
                if "controller-agent" in components:
                    controller_agent_version = version
            if (controller_agent_version or "26_2") < "26_2":
                ca_config = config.setdefault("controller_agent", {})
                for options_key in (
                    "sorted_merge_operation_options",
                    "reduce_operation_options",
                    "join_reduce_operation_options",
                    "map_reduce_operation_options",
                    "sort_operation_options",
                ):
                    ca_config.setdefault(options_key, {}) \
                        .setdefault("spec_template", {})["use_new_sorted_pool"] = True
            cls._apply_effective_config_patch(config, "DELTA_CONTROLLER_AGENT_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_controller_agent_config(config, cluster_index)
            multidaemon_config["daemons"][f"controller_agent_{index}"]["config"] = config

        node_flavors_length = len(cls.DELTA_NODE_FLAVORS)
        assert node_flavors_length == 0 or cls.NUM_NODES == node_flavors_length

        auto_setup_mr_porto_layers = cls._should_setup_mr_porto_layers(cluster_index)
        job_environment_type = cls._get_effective_job_environment_type()
        for index, config in enumerate(configs["node"]):
            cls._apply_effective_config_patch(config, "DELTA_NODE_CONFIG", cluster_index)

            # TODO(khlebnikov) move "breakpoints" out of "tmp" which shouldn't be shared.
            shared_dir = os.path.join(cluster_path, "tmp")
            if not os.path.exists(shared_dir):
                os.mkdir(shared_dir)
            test_bind = {
                "internal_path": shared_dir,
                "external_path": shared_dir,
                "read_only": False,
            }
            config["exec_node"].setdefault("root_fs_binds", []).append(test_bind)
            if job_environment_type == "porto":
                config["exec_node"]["slot_manager"]["job_environment"].setdefault(
                    "test_sidecar_binds",
                    [],
                ).append(test_bind)
            elif job_environment_type == "cri":
                _configure_cri_socket_group(config["exec_node"]["slot_manager"]["job_environment"])

            if node_flavors_length != 0:
                config["flavors"] = cls.DELTA_NODE_FLAVORS[index]

            cls.update_timestamp_provider_config(config, cluster_index)
            cls.update_sequoia_connection_config(config["cluster_connection"], cluster_index)
            cls.assign_store_location_media(config, cluster_index, index)
            cls.modify_node_config(config, cluster_index)

            if auto_setup_mr_porto_layers and yt_output:
                # Ytrecipe binds YT_OUTPUT from the outer job's tmpfs. Each Porto
                # MR test imports a large rootfs layer there; charging unpacking
                # to Porto's daemon cgroup can starve it and stall the import.
                # This flag charges the import to "self" without moving the files.
                # It also keeps the tmpfs layer location enabled after import failures.
                output_path = os.path.realpath(yt_output)
                for location in config["data_node"]["volume_manager"]["layer_locations"]:
                    if os.path.commonpath((output_path, os.path.realpath(location["path"]))) == output_path:
                        location.setdefault("resides_on_tmpfs", True)

        for index, config in enumerate(configs["chaos_node"]):
            cls._apply_effective_config_patch(config, "DELTA_CHAOS_NODE_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_chaos_node_config(config, cluster_index)
            multidaemon_config["daemons"][f"chaos_node_{index}"]["config"] = config

        for index, config in enumerate(configs["http_proxy"]):
            # COMPAT(pogorelov)
            config["cluster_connection"]["scheduler"]["use_scheduler_job_prober_service"] = False

            cls._apply_effective_config_patch(config, "DELTA_HTTP_PROXY_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_http_proxy_config(config, cluster_index, multidaemon_config, index)
            multidaemon_config["daemons"][f"http_proxy_{index}"]["config"] = config

        for index, config in enumerate(configs["rpc_proxy"]):
            # COMPAT(pogorelov)
            config["cluster_connection"]["scheduler"]["use_scheduler_job_prober_service"] = False

            cls._apply_effective_config_patch(config, "DELTA_RPC_PROXY_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.modify_rpc_proxy_config(config, cluster_index, multidaemon_config, index)
            multidaemon_config["daemons"][f"rpc_proxy_{index}"]["config"] = config

        for index, config in enumerate(configs["cypress_proxy"]):
            if cls.get_param("ENABLE_TMP_ROOTSTOCK", cluster_index) and not cls._is_ground_cluster(cluster_index):
                update_inplace(config, {
                    "testing": {
                        "enable_ground_update_queues_sync": True,
                        "enable_user_directory_per_request_sync": True,
                    },
                })

            cls._apply_effective_config_patch(config, "DELTA_CYPRESS_PROXY_CONFIG", cluster_index)
            if not cls.get_param("USE_SEQUOIA", cluster_index):
                config["skip_sequoia_initialization"] = True
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.update_sequoia_connection_config(config["cluster_connection"], cluster_index)
            cls.modify_cypress_proxy_config(config, cluster_index)
            multidaemon_config["daemons"][f"cypress_proxy_{index}"]["config"] = config

        for key, config in configs["driver"].items():
            cls._apply_effective_config_patch(config, "DELTA_DRIVER_CONFIG", cluster_index)
            cls.update_timestamp_provider_config(config, cluster_index)
            cls.update_sequoia_connection_config(config, cluster_index)
            cls.modify_driver_config(config)

        cls._apply_effective_config_patch(configs["rpc_driver"], "DELTA_RPC_DRIVER_CONFIG", cluster_index)
        cls.modify_cluster_connection_config(configs["cluster_connection"], cluster_index)

    @classmethod
    def update_transaction_supervisor_config(cls, config, cluster_index):
        # COMPAT(h0pless)
        if "master" not in cls.ARTIFACT_COMPONENTS.get("25_4", []):
            return

        if not cls.get_param("USE_SEQUOIA", cluster_index) or cls._is_ground_cluster(cluster_index):
            return
        config.setdefault("transaction_supervisor", {})
        config["transaction_supervisor"]["enable_wait_until_prepared_transactions_finished"] = True

    @classmethod
    def update_master_replication_card_cache_config(cls, config, cluster_index, cluster_connection_config):
        if cls._is_ground_cluster(cluster_index):
            return config
        if not cls.get_param("NUM_CHAOS_NODES", cluster_index) or not (
                cls.get_param("NUM_MASTER_CACHES", cluster_index) or
                cls.get_param("NUM_CHAOS_CACHES", cluster_index)):
            return config

        replication_card_cache_addresses = cluster_connection_config["replication_card_cache"]["addresses"]
        if replication_card_cache_addresses:
            config["cluster_connection"]["replication_card_cache"]["addresses"] = replication_card_cache_addresses

    @classmethod
    def update_sequoia_connection_config(cls, config, cluster_index):
        if not cls.get_param("USE_SEQUOIA", cluster_index) or cls._is_ground_cluster(cluster_index):
            return

        ground_cluster_name = cls.get_cluster_name(cluster_index + cls.get_ground_index_offset())
        update_inplace(config, {
            "sequoia_connection": {
                "ground_cluster_name": ground_cluster_name,
                "ground_cluster_connection_update_period": 500,
                "enable_ground_reign_validation": True,
            },
        })

    @classmethod
    def update_timestamp_provider_config(cls, config, cluster_index):
        if cls.get_param("USE_SEQUOIA", cluster_index):
            if cls._is_ground_cluster(cluster_index):
                return

            ground_timestamp_provider = cls.ground_envs[cluster_index].configs["master"][0]["cluster_connection"]["timestamp_provider"]
            if "timestamp_provider" in config:
                config["timestamp_provider"] = ground_timestamp_provider
            if "cluster_connection" in config:
                config["cluster_connection"]["timestamp_provider"] = ground_timestamp_provider
            return

        if cls.get_param("NUM_CLOCKS", cluster_index) == 0 or cluster_index == 0 or not cls.get_param("USE_PRIMARY_CLOCKS", cluster_index):
            return

        primary_timestamp_provider = cls.Env.configs["chaos_node"][0]["cluster_connection"]["timestamp_provider"]
        if "timestamp_provider" in config:
            config["timestamp_provider"] = primary_timestamp_provider
        if "cluster_connection" in config:
            config["cluster_connection"]["timestamp_provider"] = primary_timestamp_provider

    @classmethod
    def _apply_effective_config_patch(cls, base_config, param_name, cluster_index=None):
        if cluster_index is not None and cls._is_ground_cluster(cluster_index):
            # DELTA_*_CONFIG for ground cluster is not supported.
            return

        param_name = param_name if cluster_index is None else cls._get_param_real_name(param_name, cluster_index)
        for base in cls.__mro__[::-1]:
            patch = base.__dict__.get(param_name, {})

            if isinstance(patch, OverrideConfig):
                assert isinstance(base_config, (list, dict))
                base_config.clear()

                patch = patch.config

            update_inplace(base_config, patch)

    @classmethod
    def teardown_class(cls):
        if cls.liveness_checkers:
            for checker in cls.liveness_checkers:
                checker.stop()

        wait_for_futures(cls._remote_start_futures)
        try:
            for env in cls.ground_envs + [cls.Env] + cls.remote_envs:
                if env is None:
                    continue
                env.stop()
                env.remove_runtime_data()

        finally:
            if cls._remote_start_executor is not None:
                cls._remote_start_executor.shutdown()
                cls._remote_start_executor = None

        yt_commands.terminate_drivers()
        gc.collect()

        class_duration = time() - cls._start_time
        class_limit = (2 if is_sanitizer_build() else 1) * cls.CLASS_TEST_LIMIT

        if class_duration > class_limit:
            pytest.fail(
                "Execution of class {} took more than {} seconds ({} seconds).\n"
                "Check test stdout for detailed duration report.\n"
                "You can split class into smaller partitions, using NUM_TEST_PARTITIONS option (current value is {})."
                .format(cls.__name__, class_limit, class_duration, cls.NUM_TEST_PARTITIONS)
            )

    def _has_bundle_controller_transaction(self):
        for tx in yt_commands.ls("//sys/transactions", attributes=["title"]):
            title = tx.attributes.get("title", "")
            if "Bundle controller bundles scan" in title:
                return True
        return False

    def setup_method(self, method):
        for cluster_index in range(self.NUM_REMOTE_CLUSTERS + 1):
            self.setup_cluster(method, cluster_index)

            if self.get_param("USE_SEQUOIA", cluster_index):
                self.setup_cluster(method, cluster_index + self.get_ground_index_offset())

        for env in self.combined_envs:
            if env is None:
                continue

            env.restore_default_node_dynamic_config()
            env.restore_default_bundle_dynamic_config()
            env.restore_default_rpc_proxy_dynamic_config()

    @classmethod
    def _wait_for_sequoia_node_host_available(cls, driver, cluster_index):
        yt_commands.print_debug("Waiting for cell with \"sequoia_node_host\" role")
        expected_cell_tags = {
            int(cell_tag)
            for cell_tag, descriptor in cls.get_param("MASTER_CELL_DESCRIPTORS", cluster_index).items()
            if "sequoia_node_host" in descriptor["roles"]
        }
        assert expected_cell_tags

        def check_cell_role():
            yt_commands.remove("//check_cell_role", force=True, driver=driver)
            return yt_commands.create("rootstock", "//check_cell_role", force=True, driver=driver)

        def proxies_have_sequoia_node_hosts():
            proxies = yt_commands.ls("//sys/cypress_proxies", driver=driver)
            if len(proxies) != cls.get_param("NUM_CYPRESS_PROXIES", cluster_index):
                return False

            paths = [
                f"//sys/cypress_proxies/{proxy}/orchid/master_cell_directory/role_to_cell_tags/sequoia_node_host"
                for proxy in proxies
            ]
            # COMPAT(babenko): Older Cypress proxies do not expose cached master cell roles.
            if any(not yt_commands.exists(path, driver=driver) for path in paths):
                wait(check_cell_role, ignore_exceptions=True)
                yt_commands.remove("//check_cell_role", force=True, driver=driver)
                return True

            return all(set(yt_commands.get(path, driver=driver)) == expected_cell_tags for path in paths)

        wait(proxies_have_sequoia_node_hosts)

    def setup_cluster(self, method, cluster_index):
        driver = yt_commands.get_driver(cluster=self.get_cluster_name(cluster_index))
        if driver is None:
            return

        node_count = self.get_param("NUM_NODES", cluster_index) + self.get_param("NUM_CHAOS_NODES", cluster_index)
        if node_count > 0:
            wait(lambda: yt_commands.get("//sys/cluster_nodes/@count", driver=driver) == node_count)

        scheduler_count = self.get_param("NUM_SCHEDULERS", cluster_index)
        if scheduler_count > 0:
            scheduler_pool_trees_root = (
                self.combined_envs[cluster_index].configs["scheduler"][0]["scheduler"]
                .get("pool_trees_root", "//sys/pool_trees"))
        else:
            scheduler_pool_trees_root = "//sys/pool_trees"

        # COMPAT(kvk1920): CypressProxyTracker.
        if self._get_master_reign() < 2902:
            yt_commands.create(
                "map_node",
                "//sys/cypress_proxies",
                ignore_existing=True,
                driver=driver)

        self._restore_globals(
            cluster_index=cluster_index,
            scheduler_pool_trees_root=scheduler_pool_trees_root,
            driver=driver,
        )

        yt_commands.gc_collect(driver=driver)

        yt_commands.clear_metadata_caches(driver=driver)

        if self.USE_DYNAMIC_TABLES:
            self._setup_tablet_manager(driver=driver)
            self._clear_ql_pools(driver=driver)
            self._restore_default_bundle_options(cluster_index)
            self._setup_bundle_controller_dynamic_config(driver=driver)
            self._setup_tablet_balancer_dynamic_config(driver=driver)
            self._setup_standalone_replicated_table_tracker_dynamic_config(driver=driver)

        if self._is_ground_cluster(cluster_index):
            yt_commands.ls("//sys/cluster_nodes", attributes=["user_tags"], driver=driver)
            yt_commands.set(
                "//sys/cluster_nodes/@config/%true/tablet_node",
                {
                    "security_manager": {
                        "resource_limits_cache": {
                            "expire_after_successful_update_time": 120000,
                            "refresh_time": 120000,
                            "expiration_period": 120000,
                            "expire_after_failed_update_time": 2000,
                            "expire_after_access_time": 180000,
                        },
                    },
                },
                driver=driver)

        if not self.get_param("DEFER_SECONDARY_CELL_START", cluster_index):
            yt_commands.wait_for_nodes(driver=driver)
            yt_commands.wait_for_chunk_replicator_enabled(driver=driver)

        controller_agent_config = {}
        if self._should_setup_mr_porto_layers(cluster_index):
            update_inplace(controller_agent_config, self._get_mr_porto_layer_paths())

        if self.get_param("NUM_SCHEDULERS", cluster_index) > 0:
            for response in yt_commands.execute_batch(
                [
                    yt_commands.make_batch_request(
                        "create",
                        path="//sys/controller_agents/config",
                        type="document",
                        attributes={"value": controller_agent_config},
                        force=True,
                    ),
                    yt_commands.make_batch_request(
                        "create",
                        path="//sys/scheduler/config",
                        type="document",
                        attributes={"value": {}},
                        force=True,
                    ),
                ],
                driver=driver,
            ):
                assert not yt_commands.get_batch_error(response)

            def _get_config_versions(orchids):
                requests = [
                    yt_commands.make_batch_request(
                        "get",
                        path=orchid + "/config_revision",
                        return_only_value=True,
                    )
                    for orchid in orchids
                ]
                responses = yt_commands.execute_batch(requests, driver=driver)
                return list(map(lambda r: yt_commands.get_batch_output(r), responses))

            def _wait_for_configs(orchids):
                old_versions = _get_config_versions(orchids)

                def _wait_func():
                    new_versions = _get_config_versions(orchids)
                    return all(new >= old + 2 for old, new in zip(old_versions, new_versions))

                wait(_wait_func)

            orchids = []
            for instance in yt_commands.ls("//sys/controller_agents/instances", driver=driver):
                orchids.append("//sys/controller_agents/instances/{}/orchid/controller_agent".format(instance))
            orchids.append("//sys/scheduler/orchid/scheduler")
            _wait_for_configs(orchids)
            self._wait_for_scheduler_state_restored(driver=driver)

        if not self.get_param("ENABLE_SYS_OPERATIONS_ROOTSTOCK", cluster_index) and \
                self.get_param("USE_SEQUOIA", cluster_index) and \
                not self._is_ground_cluster(cluster_index) and \
                any("sequoia_node_host" in cell_descriptor["roles"]
                    for cell_descriptor in self.get_param(
                        "MASTER_CELL_DESCRIPTORS",
                        cluster_index
                    ).values()):
            self._wait_for_sequoia_node_host_available(driver, cluster_index)

        if self.get_param("ENABLE_TMP_ROOTSTOCK", cluster_index) and not self._is_ground_cluster(cluster_index):
            assert self.get_param("USE_SEQUOIA", cluster_index)

            yt_commands.remove("//tmp", force=True, driver=driver)
            yt_commands.create(
                "rootstock",
                "//tmp",
                attributes={
                    "account": "tmp",
                    "acl": [
                        {
                            "action": "allow",
                            "permissions": ["read", "write", "remove"],
                            "subjects": ["users"],
                        },
                    ],
                },
                force=True,
                driver=driver)
        elif self.ENABLE_TMP_PORTAL and cluster_index == 0:
            yt_commands.remove("//tmp", force=True, driver=driver)
            yt_commands.create(
                "portal_entrance",
                "//tmp",
                attributes={
                    "account": "tmp",
                    "exit_cell_tag": 11,
                    "acl": [
                        {
                            "action": "allow",
                            "permissions": ["read", "write", "remove"],
                            "subjects": ["users"],
                        },
                        {
                            "action": "allow",
                            "permissions": ["read"],
                            "subjects": ["everyone"],
                        },
                    ],
                },
                force=True,
                driver=driver,
            )
        else:
            yt_commands.create(
                "map_node",
                "//tmp",
                attributes={
                    "account": "tmp",
                    "acl": [
                        {
                            "action": "allow",
                            "permissions": ["read", "write", "remove"],
                            "subjects": ["users"],
                        }
                    ],
                    "opaque": True,
                },
                force=True,
                driver=driver,
            )

        for path in _get_extra_test_dirs(method, cluster_index):
            yt_commands.create(
                "map_node",
                path,
                attributes={
                    "account": "tmp",
                    "acl": [
                        {
                            "action": "allow",
                            "permissions": ["read", "write", "remove"],
                            "subjects": ["users"],
                        }
                    ],
                    "opaque": True,
                },
                force=True,
                driver=driver,
            )

        if self.ENABLE_BUNDLE_CONTROLLER:
            yt_commands.create_account(
                "bundle_system_quotas",
                attributes={
                    "resource_limits": {
                    },
                },
            )
            yt_commands.create("map_node", "//sys/bundle_controller/coordinator", recursive=True, force=True)
            yt_commands.create("map_node", "//sys/bundle_controller/controller", recursive=True, force=True)
            yt_commands.create("map_node", "//sys/bundle_controller/controller/zones", recursive=True, force=True)
            yt_commands.create("map_node", "//sys/bundle_controller/controller/bundles_state", recursive=True, force=True)

            wait(self._has_bundle_controller_transaction)

    def teardown_method(self, method, wait_for_nodes=True):
        yt_commands._zombie_responses[:] = []
        # A failed cluster teardown must not leave the next test using this test's event directory.
        yt_commands.reset_events_on_fs()

        envs = [self.Env] + self.remote_envs + self.ground_envs
        try:
            for cluster_index, env in enumerate(envs):
                if env is None:
                    continue

                env.check_liveness(callback_func=emergency_exit_within_tests)

                driver = yt_commands.get_driver(cluster=self.get_cluster_name(cluster_index))
                self._master_exit_read_only_sync(env, driver=driver)

                # Node registration can precede RPC readiness needed by cleanup.
                if wait_for_nodes:
                    env.synchronize(component="node")
        finally:
            for env in envs:
                if env is not None:
                    env.discard_pending_waits()

        for cluster_index, env in enumerate([self.Env] + self.remote_envs):
            self.teardown_cluster(method, cluster_index, wait_for_nodes)

            if self.get_param("USE_SEQUOIA", cluster_index):
                self.teardown_cluster(method, cluster_index + self.get_ground_index_offset())

    def _get_master_reign(self):
        master = yt_commands.ls("//sys/primary_masters")[0]
        return yt_commands.get(f"//sys/primary_masters/{master}/orchid/reign")

    def teardown_cluster(self, method, cluster_index, wait_for_nodes=True):
        cluster_name = self.get_cluster_name(cluster_index)
        driver = yt_commands.get_driver(cluster=cluster_name)
        if driver is None:
            return

        if self.VALIDATE_SEQUOIA_TREE_CONSISTENCY and not self._is_ground_cluster(cluster_index):
            yt_sequoia_helpers.validate_sequoia_tree_consistency(cluster_name)

        self._reset_nodes(wait_for_nodes, driver=driver)

        if self.get_param("NUM_SCHEDULERS", cluster_index) > 0:
            self._remove_operations(driver=driver)
            self._wait_for_jobs_to_vanish(driver=driver)

        self._abort_transactions(driver=driver)

        # The upcoming gc_collect() calls wait for the zombie queue to drain.
        yt_commands.set("//sys/@config/object_manager/gc_sweep_period", 10, driver=driver)

        if self.get_param("USE_SEQUOIA", cluster_index):
            scions = yt_commands.ls("//sys/scions", driver=driver)
            for scion in scions:
                if yt_commands.get(f"#{scion}/@path", driver=driver) == "//sys/operations":
                    continue
                while True:
                    try:
                        yt_commands.remove(f"#{scion}", driver=driver)
                        break
                    except YtError as error:
                        if not error.contains_code(yt_error_codes.Unavailable):
                            raise
            yt_commands.gc_collect(driver=driver)

            if self._is_ground_cluster(cluster_index):
                for table in yt_sequoia.DESCRIPTORS.get_group("transactions"):
                    wait(lambda: yt_commands.select_rows(f"* from [{table.get_default_path()}]", driver=driver) == [], ignore_exceptions=True)

                wait(lambda: yt_commands.select_rows(f"* from [{yt_sequoia.DESCRIPTORS.doomed_transactions.get_default_path()}]", driver=driver) == [], ignore_exceptions=True)

                # NB: //sys/schemas links for object types added by a master update
                # are mirrored to ground and are never removed.
                paths_to_ignore = [
                    "//sys/operations", "//sys/pools", "//sys/strawberry", "//sys/schemas",
                    "//sys/account_tree", "//sys/cluster_masters",
                ]

                non_empty_tables = list(yt_sequoia.DESCRIPTORS.get_group("resolve_tables"))

                def sequoia_tables_empty():
                    nodes_to_ignore = {
                        record["node_id"] for record in yt_commands.select_rows(
                            f"node_id from [{yt_sequoia.DESCRIPTORS.node_id_to_path.get_default_path()}] where " + " or ".join(f"is_prefix('{p}', path)" for p in paths_to_ignore),
                            driver=driver)}

                    def condition(descriptor):
                        if descriptor is yt_sequoia.DESCRIPTORS.node_id_to_path:
                            return (
                                " where " +
                                " and ".join([f"not is_prefix('{p}', path)" for p in paths_to_ignore]))
                        if descriptor is yt_sequoia.DESCRIPTORS.path_to_node_id:
                            return (
                                " where " +
                                " and ".join([
                                    f"not is_prefix('{yt_sequoia_helpers.mangle_sequoia_path(p)}', path)"
                                    for p in paths_to_ignore
                                ]))
                        if descriptor is yt_sequoia.DESCRIPTORS.acls:
                            return (
                                " where node_id not in (" + ", ".join([f"'{n}'" for n in nodes_to_ignore]) + ")"
                            )
                        return ""

                    nonlocal non_empty_tables
                    table_contents = [
                        yt_commands.select_rows(
                            f"* from [{descriptor.get_default_path()}]" + condition(descriptor), driver=driver)
                        for descriptor in non_empty_tables
                    ]

                    new_non_empty_tables = []
                    for descriptor, rows in zip(non_empty_tables, table_contents):
                        for record in rows:
                            if (descriptor is yt_sequoia.DESCRIPTORS.node_id_to_path and
                                    record["path"] in (None, yson.YsonEntity) and
                                    record["target_path"] in (None, yson.YsonEntity) and
                                    record["fork_kind"] in (None, yson.YsonEntity)):
                                # Workaround until YT-23209 is done.
                                # If unexisting row is locked it can be observed
                                # as if it was written with null at all non-key
                                # columns.
                                continue
                            new_non_empty_tables.append(descriptor)
                            break

                    if new_non_empty_tables:
                        non_empty_tables = new_non_empty_tables
                        return False

                    return True

                wait(sequoia_tables_empty, ignore_exceptions=True)

        # Ground cluster can't have rootstocks or portals.
        # Do not remove tmp if ENABLE_TMP_ROOTSTOCK, since it will be removed with scions.
        if not self.get_param("ENABLE_TMP_ROOTSTOCK", cluster_index) and not self._is_ground_cluster(cluster_index):
            yt_commands.remove("//tmp", driver=driver)
            if self.ENABLE_TMP_PORTAL and cluster_index == 0:
                # XXX(babenko): portals
                wait(lambda: not yt_commands.exists("//tmp&", driver=driver))

        for path in _get_extra_test_dirs(method, cluster_index):
            yt_commands.remove(path, recursive=True, force=True, driver=driver)

        self._remove_objects(
            enable_secondary_cells_cleanup=self.get_param("ENABLE_SECONDARY_CELLS_CLEANUP", cluster_index),
            driver=driver,
        )

        if self.ENABLE_BUNDLE_CONTROLLER:
            wait(lambda: not self._has_bundle_controller_transaction())

        yt_commands.gc_collect(driver=driver)
        yt_commands.clear_metadata_caches(driver=driver)

    def _master_exit_read_only_sync(self, yt_instance, driver=None):
        with log_level_override(yt.logger.LOGGER, logging.ERROR):
            master_exit_read_only_sync(driver=driver)

    def _abort_transactions(self, driver=None):
        abort_command = "abort_transaction" if driver.get_config()["api_version"] == 4 else "abort_tx"
        requests = []

        test_cleanup.abort_transactions(
            list_action=lambda *args, **kwargs: yt_commands.ls(*args, driver=driver, **kwargs),
            abort_action=lambda transaction_id: requests.append(
                yt_commands.make_batch_request(
                    abort_command,
                    transaction_id=transaction_id,
                    force=self.FORCE_ABORT_TRANSACTIONS_ON_CLEANUP)),
            exists_action=lambda *args, **kwargs: yt_commands.exists(*args, driver=driver, **kwargs),
            get_action=lambda *args, **kwargs: yt_commands.get(*args, driver=driver, **kwargs))

        yt_commands.execute_batch(requests, driver=driver)

    def _reset_nodes(self, wait_for_nodes=True, driver=None):
        use_maintenance_requests = yt_commands.get(
            "//sys/@config/node_tracker/forbid_maintenance_attribute_writes",
            default=False,
            driver=driver)
        if use_maintenance_requests:
            maintenance_attributes = ["maintenance_requests"]
        else:
            maintenance_attributes = ["banned", "decommissioned", "disable_write_sessions", "disable_scheduler_jobs", "disable_tablet_cells"]

        attributes = maintenance_attributes + [
            "maintenance_requests",
            "resource_limits_overrides",
            "user_tags",
        ]
        nodes = yt_commands.ls("//sys/cluster_nodes", attributes=attributes, driver=driver)

        requests = []
        for node in nodes:
            node_name = str(node)
            if node.attributes["resource_limits_overrides"] != {}:
                requests.append(
                    yt_commands.make_batch_request(
                        "set",
                        path="//sys/cluster_nodes/{0}/@resource_limits_overrides".format(node_name),
                        input={},
                    )
                )
            if node.attributes["user_tags"] != []:
                requests.append(
                    yt_commands.make_batch_request(
                        "set",
                        path="//sys/cluster_nodes/{0}/@user_tags".format(node_name),
                        input=[],
                    )
                )
            if use_maintenance_requests:
                if node.attributes["maintenance_requests"]:
                    requests.append(
                        yt_commands.make_batch_request(
                            "remove_maintenance",
                            component="cluster_node",
                            address=node_name,
                            all=True
                        )
                    )
            else:
                for maintenance_flag in maintenance_attributes:
                    if node.attributes[maintenance_flag]:
                        requests.append(
                            yt_commands.make_batch_request(
                                "set",
                                path=f"//sys/cluster_nodes/{node}/@{maintenance_flag}",
                                input="false"
                            ))

        for response in yt_commands.execute_batch(requests, driver=driver):
            assert not yt_commands.get_batch_error(response)

        location_key_lists = [
            ["data_node", "cache_locations"],
            ["data_node", "volume_manager", "layer_locations"],
            ["data_node", "store_locations"],
            ["exec_agent", "slot_manager", "locations"],
            ["exec_node", "slot_manager", "locations"],
        ]

        disabled_paths = []
        for node_config in self.Env.configs["node"]:
            for location_key_list in location_key_lists:
                locations = self._walk_dictionary(node_config, location_key_list)
                if locations:
                    for location in locations:
                        path = location["path"]
                        for root, dirs, files in os.walk(path):
                            if "disabled" in files:
                                yt.logger.error(f"Location {path} is disabled after test execution")
                                disabled_paths.append(path)
        assert not disabled_paths, 'Found disabled locations after test execution:\n' + "\n".join(disabled_paths)

        def nodes_online():
            nodes = yt_commands.ls("//sys/cluster_nodes", attributes=["state"], driver=driver)

            return all(node.attributes["state"] == "online" for node in nodes)

        if wait_for_nodes:
            wait(
                nodes_online,
                ignore_exceptions=True,
                error_message="Nodes weren't online after the test teardown for 60 seconds",
                timeout=60)

    def _walk_dictionary(self, dictionary, key_list):
        node = dictionary
        try:
            for key in key_list:
                node = node[key]
            return node
        except KeyError:
            return None

    @classmethod
    def add_cleanup_ignore_object_ids(cls, *object_ids):
        """Preserve objects across per-method cleanup without modifying parent classes."""
        cls._cleanup_ignore_object_ids = [
            *getattr(cls, "_cleanup_ignore_object_ids", []),
            *object_ids,
        ]

    def _remove_objects(self, enable_secondary_cells_cleanup, driver=None):
        def list_multiple_action(list_kwargs):
            responses = yt_commands.execute_batch(
                [
                    yt_commands.make_batch_request("list", return_only_value=True, **kwargs)
                    for kwargs in list_kwargs
                ],
                driver=driver)
            # COMPAT(gritukan)
            object_lists = []
            for response in responses:
                objects = []
                try:
                    objects = yt_commands.get_batch_output(response)
                except YtResponseError:
                    pass
                object_lists.append(objects)
            return object_lists

        def remove_multiple_action(remove_kwargs):
            yt_commands.gc_collect(driver=driver)
            yt_commands.execute_batch(
                [
                    yt_commands.make_batch_request("remove", **kwargs)
                    for kwargs in remove_kwargs
                ],
                driver=driver)

        def exists_multiple_action(object_ids):
            responses = yt_commands.execute_batch(
                [
                    yt_commands.make_batch_request("exists", path=object_id, return_only_value=True)
                    for object_id in object_ids
                ],
                driver=driver)
            return [yt_commands.get_batch_output(response)["value"] for response in responses]

        def get_object_ids_to_ignore():
            ids = []

            for bundle in ("sequoia-cypress", "sequoia-chunks"):
                if yt_commands.exists(f"//sys/tablet_cell_bundles/{bundle}", driver=driver):
                    attrs = yt_commands.get(
                        f"//sys/tablet_cell_bundles/{bundle}/@",
                        attributes=["id", "tablet_cell_ids", "areas"],
                        driver=driver)

                    ids += [attrs["id"], *attrs["tablet_cell_ids"]]
                    ids += [area["id"] for area in attrs["areas"].values()]

            # Registered by class-scoped fixtures to survive per-method cleanup.
            ids += getattr(self, "_cleanup_ignore_object_ids", [])

            return ids

        test_cleanup.cleanup_objects(
            list_multiple_action=list_multiple_action,
            remove_multiple_action=remove_multiple_action,
            exists_multiple_action=exists_multiple_action,
            enable_secondary_cells_cleanup=enable_secondary_cells_cleanup,
            object_ids_to_ignore=get_object_ids_to_ignore(),
        )

    def _wait_for_scheduler_state_restored(self, driver=None):
        exec_node_count = len(yt_commands.get_exec_nodes(driver=driver))

        def check():
            responses = yt_commands.execute_batch(
                [
                    yt_commands.make_batch_request(
                        "list",
                        path=yt_scheduler_helpers.scheduler_orchid_path() + "/scheduler/scheduling_info_per_pool_tree",
                        return_only_value=True,
                    ),
                    yt_commands.make_batch_request(
                        "get",
                        path=yt_scheduler_helpers.scheduler_orchid_path() + "/scheduler/default_pool_tree",
                        return_only_value=True,
                    ),
                    yt_commands.make_batch_request(
                        "list",
                        path=yt_scheduler_helpers.scheduler_orchid_default_pool_tree_path() + "/pools",
                        return_only_value=True,
                    ),
                    yt_commands.make_batch_request(
                        "get",
                        path=yt_scheduler_helpers.scheduler_orchid_path()
                        + "/scheduler/scheduling_info_per_pool_tree/default/node_count",
                        return_only_value=True,
                    ),
                ],
                driver=driver,
            )
            return (
                all(yt_commands.get_batch_error(r) is None for r in responses)
                and yt_commands.get_batch_output(responses[0]) == ["default"]
                and yt_commands.get_batch_output(responses[1]) == "default"
                and yt_commands.get_batch_output(responses[2]) == ["<Root>"]
                and yt_commands.get_batch_output(responses[3]) == exec_node_count
            )

        wait(check)

    def _restore_globals(self,
                         cluster_index,
                         scheduler_pool_trees_root,
                         driver=None):
        dynamic_master_config = self._apply_master_dynamic_config_patches(get_dynamic_master_config(), cluster_index)
        cypress_proxy_dynamic_config = self._apply_cypress_proxy_dynamic_config_patches(get_dynamic_cypress_proxy_config(), cluster_index)

        default_pool_tree_config = {
            "node_tag_filter": "",
            "main_resource": "cpu",
            "min_child_heap_size": 3,
            "batch_operation_scheduling": {
                "batch_size": 3,
                "fallback_min_spare_allocation_resources": {
                    "cpu": 1.5,
                    "user_slots": 1,
                    "memory": 512 * 1024 * 1024,
                },
            },
            # Make default settings suitable for starvation and preemption.
            "preemptive_scheduling_backoff": 500,
            "non_preemptible_resource_usage_threshold": {"user_slots": 0},
            "fair_share_starvation_timeout": 1000,
            "enable_conditional_preemption": True,
            "check_operation_for_liveness_in_preschedule": False,
        }

        media = yt_commands.ls("//sys/media", driver=driver)

        for response in yt_commands.execute_batch(
            [yt_commands.make_batch_request("set", path=f"//sys/media/{medium}/@config", input={}) for medium in media] +
            [
                yt_commands.make_batch_request(
                    "set",
                    path="//sys/tablet_cell_bundles/default/@dynamic_options",
                    input={},
                ),
                yt_commands.make_batch_request(
                    "set",
                    path="//sys/tablet_cell_bundles/default/@tablet_balancer_config",
                    input={},
                ),
                yt_commands.make_batch_request("set", path="//sys/@config", input=dynamic_master_config),
                yt_commands.make_batch_request("set", path="//sys/cypress_proxies/@config", input=cypress_proxy_dynamic_config),
            ],
            driver=driver,
        ):
            assert not yt_commands.get_batch_error(response)

        restore_pool_trees_requests = []
        should_set_default_config = False
        if yt_commands.exists(scheduler_pool_trees_root + "/default", driver=driver):
            restore_pool_trees_requests.append(
                yt_commands.make_batch_request("remove", path=scheduler_pool_trees_root + "/default/*"))
            should_set_default_config = True
        else:
            restore_pool_trees_requests.append(
                yt_commands.make_batch_request(
                    "create",
                    type="scheduler_pool_tree",
                    attributes={
                        "name": "default",
                        "config": default_pool_tree_config,
                    },
                )
            )
        for pool_tree in yt_commands.ls(scheduler_pool_trees_root, driver=driver):
            if pool_tree != "default":
                restore_pool_trees_requests.append(
                    yt_commands.make_batch_request("remove", path=scheduler_pool_trees_root + "/" + pool_tree)
                )
        for response in yt_commands.execute_batch(restore_pool_trees_requests, driver=driver):
            yt_commands.raise_batch_error(response)

        # Could not add this to the batch request because of possible races at scheduler.
        yt_commands.set(scheduler_pool_trees_root + "/@default_tree", "default", driver=driver)

        if not yt_commands.exists("//sys/scheduler/user_to_default_pool", driver=driver):
            yt_commands.create(
                "document",
                "//sys/scheduler/user_to_default_pool",
                attributes={"value": {}},
                force=True,
                driver=driver)

        if should_set_default_config:
            yt_commands.set(scheduler_pool_trees_root + "/default/@config", default_pool_tree_config, driver=driver)

    @classmethod
    def _apply_cypress_proxy_dynamic_config_patches(cls, config, cluster_index):
        if cls.get_param("ENABLE_TMP_ROOTSTOCK", cluster_index):
            update_inplace(config, {
                "response_keeper": {
                    "enable": True,
                },
            })
        cls._apply_effective_config_patch(config, "DELTA_CYPRESS_PROXY_DYNAMIC_CONFIG", cluster_index)
        return config

    @classmethod
    def _apply_master_dynamic_config_patches(cls, config, cluster_index):
        master_cell_descriptors = cls.get_param("MASTER_CELL_DESCRIPTORS", cluster_index)

        cls._apply_effective_config_patch(config, "DELTA_DYNAMIC_MASTER_CONFIG", cluster_index)
        config["multicell_manager"]["cell_descriptors"] = master_cell_descriptors
        config["enable_descending_sort_order"] = True
        config["enable_descending_sort_order_dynamic"] = True

        config["enable_aggregate_state_type"] = True

        # Table column renaming and removal.
        config["enable_table_column_renaming"] = True
        config["enable_dynamic_table_column_renaming"] = cls.ENABLE_DYNAMIC_TABLE_COLUMN_RENAMES
        config["enable_static_table_drop_column"] = cls.ENABLE_STATIC_DROP_COLUMN
        config["enable_dynamic_table_drop_column"] = cls.ENABLE_DYNAMIC_DROP_COLUMN

        # Struct fields renaming and removal.
        config["enable_struct_field_renaming"] = True
        config["enable_struct_field_removal"] = True
        config["enable_static_table_struct_field_renaming"] = cls.ENABLE_STATIC_STRUCT_FIELD_RENAMING
        config["enable_static_table_struct_field_removal"] = cls.ENABLE_STATIC_STRUCT_FIELD_REMOVAL
        config["enable_dynamic_table_struct_field_renaming"] = cls.ENABLE_DYNAMIC_STRUCT_FIELD_RENAMING
        config["enable_dynamic_table_struct_field_removal"] = cls.ENABLE_DYNAMIC_STRUCT_FIELD_REMOVAL

        # COMPAT(kvk1920)
        if cls.Env.get_component_version("ytserver-master").abi < (24, 2):
            config["node_tracker"]["full_node_states_gossip_period"] = 6 * 60 * 60 * 1000

        # COMPAT(kvk1920): async sequoia tx start lead to too long transient
        # locks in tablet cells due to not accurate enough handling of entering
        # in read-only mode.
        if cls.Env.get_component_version("ytserver-master").abi < (26, 2):
            config["sequoia_manager"]["enable_async_sequoia_transaction_start"] = False

        if not cls._is_ground_cluster(cluster_index) and cls.get_param("USE_SEQUOIA", cluster_index):
            config["sequoia_manager"]["enable"] = True
            update_inplace(config["transaction_manager"], {
                "enable_wait_until_prepared_transactions_finished": True,
            })

            if cls.get_param("ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA", cluster_index):
                config["sequoia_manager"]["enable_cypress_transactions_in_sequoia"] = True
                update_inplace(config["transaction_manager"], {
                    "enable_cypress_mirrorred_to_sequoia_prerequisite_transaction_validation_via_leases": True,
                    "forbid_transaction_actions_for_cypress_transactions": True,
                })
                # COMPAT(kvk1920)
                if cls.Env.get_component_version("ytserver-master").abi >= (25, 3):
                    update_inplace(config["transaction_manager"], {
                        "transaction_finisher": {
                            "retries": {
                                "invocation_count": 60,
                            }
                        }
                    })
            if cls.get_param("ENABLE_TMP_ROOTSTOCK", cluster_index):
                config["sequoia_manager"]["enable_ground_update_queues"] = True

        # COMPAT(kvk1920)
        if cls.Env.get_component_version("ytserver-master").abi >= (24, 2):
            config["transaction_manager"]["alert_transaction_is_not_compatible_with_method"] = True

        if not cls.TEST_MAINTENANCE_FLAGS and cls.Env.get_component_version("ytserver-master").abi >= (23, 1):
            config["node_tracker"]["forbid_maintenance_attribute_writes"] = True

        # COMPAT(kvk1920)
        master_version = "trunk"
        for version, components in cls.ARTIFACT_COMPONENTS.items():
            if "master" in components:
                master_version = version
                break
        if master_version == "trunk" or master_version >= "26_1":
            config.setdefault("transaction_manager", {})["enable_lazy_transaction_externalization"] = True
            config.setdefault("chunk_service", {})["use_lazy_transaction_externalization"] = True

        # COMPAT(cherepashka): YT-27231, drop after enable_location_indexes_in_data_node_heartbeats will be enabled by default.
        if cls.combined_envs[cluster_index].yt_config.enable_multidaemon:
            config["chunk_manager"]["data_node_tracker"]["use_location_indexes_in_sequoia_chunk_confirmation"] = False
            config["chunk_manager"]["data_node_tracker"]["use_location_indexes_to_search_location_on_confirmation"] = False
            config["chunk_manager"]["data_node_tracker"]["check_location_convergence_by_index_and_uuid_on_confirmation"] = False
        return config

    def _wait_for_dynamic_config(self, root_path, config, instances, driver=None):
        if not self.WAIT_FOR_DYNAMIC_CONFIG:
            return

        def check():
            responses = yt_commands.execute_batch(
                [
                    yt_commands.make_batch_request(
                        "get",
                        path=f"{root_path}/{instance}/orchid/dynamic_config_manager",
                        return_only_value=True,
                    )
                    for instance in instances
                ],
                driver=driver,
                verbose=False,
            )
            for response in responses:
                output = yt_commands.get_batch_output(response)
                if config != output.get("applied_config"):
                    return False
            return True

        wait(check)

    def _setup_tablet_manager(self, driver=None):
        for response in yt_commands.execute_batch(
            [
                yt_commands.make_batch_request(
                    "set",
                    path="//sys/@config/tablet_manager/tablet_balancer/tablet_balancer_schedule",
                    input="1",
                ),
                yt_commands.make_batch_request(
                    "set",
                    path="//sys/@config/tablet_manager/tablet_cell_balancer/enable_verbose_logging",
                    input=True,
                ),
                yt_commands.make_batch_request(
                    "set",
                    path="//sys/@config/tablet_manager/tablet_balancer/enable_tablet_balancer",
                    input=self.ENABLE_TABLET_BALANCER,
                ),
                yt_commands.make_batch_request(
                    "set",
                    path="//sys/@config/tablet_manager/use_avenues",
                    input=True,
                ),
                yt_commands.make_batch_request(
                    "set",
                    path="//sys/@config/tablet_manager/enable_smooth_tablet_movement",
                    input=True,
                ),
                yt_commands.make_batch_request(
                    "set",
                    path="//sys/@config/tablet_manager/replicated_table_tracker/use_new_replicated_table_tracker",
                    input=self.ENABLE_STANDALONE_REPLICATED_TABLE_TRACKER,
                ),
            ],
            driver=driver,
        ):
            assert not yt_commands.get_batch_error(response)

    def _setup_bundle_controller_dynamic_config(self, driver=None):
        if self.ENABLE_BUNDLE_CONTROLLER:
            config = {}

            yt_commands.set(
                "//sys/bundle_controller/config",
                config,
                driver=driver)

            instances = yt_commands.ls("//sys/cell_balancers/instances", driver=driver)

            self._wait_for_dynamic_config("//sys/cell_balancers/instances", config, instances, driver=driver)

    def _setup_tablet_balancer_dynamic_config(self, driver=None):
        if self.ENABLE_STANDALONE_TABLET_BALANCER:
            config = {
                "enable": self.ENABLE_STANDALONE_TABLET_BALANCER,
                "enable_everywhere": self.ENABLE_STANDALONE_TABLET_BALANCER,
                "schedule": "1",
                "min_desired_tablet_size": 0,
                "action_manager": {
                    "tablet_action_polling_period": 100,
                },
                "cluster_state_provider": {
                    "bundles_freshness_time": 1000,
                    "nodes_freshness_time": 1000,
                    # This is intended to check the case where freshness time is less than period.
                    "unhealthy_bundles_freshness_time": 100,
                    "banned_replicas_freshness_time": 400,
                    "bundles_fetch_period": 400,
                    "nodes_fetch_period": 10000,
                    "unhealthy_bundles_fetch_period": 300,
                    "banned_replicas_fetch_period": 300,
                    "fetch_planner_period": 100,
                },
                "bundle_state_provider": {
                    "state_freshness_time": 5000,
                    "statistics_freshness_time": 2000,
                    "performance_counters_freshness_time": 0,
                    "statistics_fetch_period": 800,
                    "performance_counters_fetch_period": 300,
                    "fetch_planner_period": 100,
                    "config_freshness_time": 200,
                }
            }

            yt_commands.set(
                "//sys/tablet_balancer/config",
                config,
                driver=driver)

            instances = yt_commands.ls("//sys/tablet_balancer/instances", driver=driver)

            self._wait_for_dynamic_config("//sys/tablet_balancer/instances", config, instances, driver=driver)

    def _setup_standalone_replicated_table_tracker_dynamic_config(self, driver=None):
        if self.ENABLE_STANDALONE_REPLICATED_TABLE_TRACKER:
            config = yt_commands.get("//sys/@config/tablet_manager/replicated_table_tracker", driver=driver)
            config["use_new_replicated_table_tracker"] = True

            yt_commands.set(
                "//sys/@config/tablet_manager/replicated_table_tracker",
                config,
                driver=driver)

            instances_path = "//sys/replicated_table_tracker/instances"
            instances = yt_commands.ls(instances_path, driver=driver)
            self._wait_for_dynamic_config(instances_path, config, instances, driver=driver)

    def _clear_ql_pools(self, driver=None):
        yt_commands.remove("//sys/ql_pools/*", driver=driver)

    @classmethod
    def _restore_bundle_options(cls, bundle, account, cluster_index):
        driver = yt_commands.get_driver(cluster=cls.get_cluster_name(cluster_index))
        num_nodes = cls.get_param("NUM_NODES", cluster_index)

        def do():
            for response in yt_commands.execute_batch(
                [
                    yt_commands.make_batch_request(
                        "set",
                        path=f"//sys/tablet_cell_bundles/{bundle}/@dynamic_options",
                        input={},
                    ),
                    yt_commands.make_batch_request(
                        "set",
                        path=f"//sys/tablet_cell_bundles/{bundle}/@tablet_balancer_config",
                        input={},
                    ),
                    yt_commands.make_batch_request(
                        "set",
                        path=f"//sys/tablet_cell_bundles/{bundle}/@options",
                        input={
                            "changelog_replication_factor": 1 if num_nodes < 3 else 3,
                            "changelog_read_quorum": 1 if num_nodes < 3 else 2,
                            "changelog_write_quorum": 1 if num_nodes < 3 else 2,
                            "changelog_account": account,
                            "snapshot_replication_factor": 1 if num_nodes < 3 else 3,
                            "snapshot_account": account,
                        },
                    ),
                ],
                driver=driver,
            ):
                assert not yt_commands.get_batch_error(response)

        _retry_with_gc_collect(do, driver=driver)

    @classmethod
    def _restore_default_bundle_options(cls, cluster_index):
        cls._restore_bundle_options("default", "sys", cluster_index)

    @classmethod
    def _restore_sequoia_bundles_options(cls, cluster_index):
        assert cls._is_ground_cluster(cluster_index)
        cls._restore_bundle_options("sequoia-cypress", "sequoia", cluster_index)
        cls._restore_bundle_options("sequoia-chunks", "sequoia", cluster_index)

    def _remove_operations(self, driver=None):
        abort_command = "abort_operation" if driver.get_config()["api_version"] == 4 else "abort_op"

        if yt_commands.get("//sys/scheduler/instances/@count", driver=driver) == 0:
            return

        abort_requests = []
        remove_requests = []

        test_cleanup.cleanup_operations(
            list_action=lambda *args, **kwargs: yt_commands.ls(*args, driver=driver, **kwargs),
            abort_action=lambda operation_id: abort_requests.append(
                yt_commands.make_batch_request(abort_command, operation_id=operation_id)),
            remove_action=lambda *args, **kwargs: remove_requests.append(
                yt_commands.make_batch_request("remove", *args, **kwargs)),
            remove_operations_archive=self.REMOVE_OPERATIONS_ARCHIVE_ON_TEARDOWN,
        )

        for response in yt_commands.execute_batch(abort_requests, driver=driver):
            err = yt_commands.get_batch_error(response)
            if err is not None:
                print(format_error(err), file=sys.stderr)

        # TODO(ignat): is it actually need to be called here?
        # NB(kvk1920): yes. Even more, there could be race between transactions
        # abort and operations revival in CA which leads to start of new
        # transactions and acquiring more snapshot locks.
        self._abort_transactions(driver=driver)

        for response in yt_commands.execute_batch(remove_requests, driver=driver):
            assert not yt_commands.get_batch_error(response)

        def ensure_operation_transactions_aborted():
            instances = yt_commands.ls("//sys/controller_agents/instances", driver=driver)
            operations = []
            for instance, response in zip(instances, yt_commands.execute_batch([
                yt_commands.make_batch_request(
                    "list",
                    path=f"//sys/controller_agents/instances/{instance}/orchid/controller_agent/operations")
                for instance in instances
            ], driver=driver)):
                if not yt_commands.get_batch_error(response):
                    operations += [(instance, operation_id) for operation_id in yt_commands.get_batch_output(response)]

            if not operations:
                return True

            for response in yt_commands.execute_batch([
                yt_commands.make_batch_request(
                    "get",
                    path=f"//sys/controller_agents/instances/{instance}/orchid/controller_agent/operations/{operation_id}/state")
                for instance, operation_id in operations
            ], driver=driver):
                if not yt_commands.get_batch_error(response) and yt_commands.get_batch_output(response) not in ("committed", "aborted"):
                    # Some alive operations found. Abort all transactions and retry.
                    self._abort_transactions(driver=driver)
                    return False

            return True

        wait(ensure_operation_transactions_aborted)

    def _wait_for_jobs_to_vanish(self, driver=None):
        nodes_with_flavors = yt_commands.get("//sys/cluster_nodes", driver=driver, attributes=["flavors"])

        exec_nodes = [
            node
            for node, attr in nodes_with_flavors.items() if "exec" in attr.attributes.get("flavors", ["exec"])
        ]

        def check_no_exec_node_jobs():
            requests = [
                yt_commands.make_batch_request(
                    "get",
                    path="//sys/cluster_nodes/{0}/orchid/exec_node/job_controller/active_job_count".format(node),
                    return_only_value=True,
                )
                for node in exec_nodes
            ]

            responses = yt_commands.execute_batch(requests, driver=driver)

            return all([yt_commands.get_batch_output(response) == 0 for response in responses])

        try:
            wait(check_no_exec_node_jobs, iter=300)
        except WaitFailed:
            requests = [
                yt_commands.make_batch_request(
                    "get",
                    path="//sys/cluster_nodes/{0}/orchid/exec_node/job_controller/active_jobs".format(node),
                    return_only_value=True,
                )
                for node in exec_nodes
            ]

            responses = yt_commands.execute_batch(requests, driver=driver)
            print("There are remaining scheduler jobs:", file=sys.stderr)

            for node, response in zip(exec_nodes, responses):
                print("Node {}: {}".format(node, response), file=sys.stderr)

        def get_nonzero_resources(resource_types):
            requests = [
                yt_commands.make_batch_request(
                    "get",
                    path="//sys/cluster_nodes/{0}/orchid/exec_node/job_resource_manager".format(node),
                    return_only_value=True,
                )
                for node in exec_nodes
            ]

            responses = yt_commands.execute_batch(requests, driver=driver, verbose=False)
            nonzero = []
            for node, response in zip(exec_nodes, responses):
                response = yt_commands.get_batch_output(response)
                for type in resource_types:
                    if not yt_commands.are_job_resources_are_zero(response[type]):
                        nonzero.append((node, type, response[type]))
            return nonzero

        # Resource holders are released asynchronously after a job vanishes, so the
        # resource manager may still report acquired resources right after the active
        # job count drops to zero. Poll instead of checking once.
        resource_types = ["pending_resources", "acquired_resources", "releasing_resources"]
        cleanup_delays_released = False

        def resources_released():
            nonlocal cleanup_delays_released
            nonzero = get_nonzero_resources(resource_types)
            if (not cleanup_delays_released and
                    any(type == "releasing_resources" for _, type, _ in nonzero) and
                    not any("node" in components for components in self.ARTIFACT_COMPONENTS.values())):
                config = yt_commands.get("//sys/cluster_nodes/@config", driver=driver)
                if not config:
                    config["%true"] = {}
                for patch in config.values():
                    update_inplace(patch, {
                        "exec_node": {"job_controller": {"testing": {"release_job_cleanup_delays": True}}},
                    })
                yt_commands.set("//sys/cluster_nodes/@config", config, driver=driver)
                cleanup_delays_released = True
            return not nonzero

        try:
            wait(resources_released)
        except WaitFailed:
            nonzero = get_nonzero_resources(resource_types)
            assert not nonzero, "\n".join(
                f"Node {node} has non-zero {type}: {value}" for node, type, value in nonzero)

    def submit_additional_task(self, target):
        assert hasattr(self, "_additional_executor"), \
            "@with_additional_threads is required to submit additional tasks"
        future = self._additional_executor.submit(target)
        self._additional_futures.append(future)
        return future

    def _update_specific_nodes_dynamic_config(self, nodes, config):
        new_config = yt_commands.get("//sys/cluster_nodes/@config")
        common_node_config = None
        for key, value in new_config.items():
            if "%true" in key:
                assert common_node_config is None
                common_node_config = copy.deepcopy(value)
        assert common_node_config is not None

        if any(node not in new_config for node in nodes):
            new_config = {}
            for node in nodes:
                new_config[node] = copy.deepcopy(common_node_config)
            other_nodes = "%true & " + " & ".join(["!{}".format(node) for node in nodes])
            new_config[other_nodes] = copy.deepcopy(common_node_config)

        for node in nodes:
            new_config[node].update(config)
        yt_commands.set("//sys/cluster_nodes/@config", new_config)
        for node in nodes:
            wait(lambda: yt_commands.get_applied_node_dynamic_config(node) == new_config[node])


def get_service_component_name(service):
    return {
        SCHEDULERS_SERVICE: "scheduler",
        CONTROLLER_AGENTS_SERVICE: "controller-agent",
        NODES_SERVICE: "node",
        CHAOS_NODES_SERVICE: "node",
        MASTERS_SERVICE: "master",
        MASTER_CACHES_SERVICE: "master-cache",
        CHAOS_CACHES_SERVICE: "chaos-cache",
        QUEUE_AGENTS_SERVICE: "queue-agent",
        RPC_PROXIES_SERVICE: "proxy",
        HTTP_PROXIES_SERVICE: "http-proxy",
        KAFKA_PROXIES_SERVICE: "kafka-proxy",
        CYPRESS_PROXIES_SERVICE: "cypress-proxy",
        OFFSHORE_DATA_GATEWAYS_SERVICE: "offshore-data-gateway",
    }[service]
