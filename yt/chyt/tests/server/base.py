from yt_commands import (create, create_access_control_object, create_access_control_object_namespace,
                         write_file, ls, start_op, get, exists, create_user, sync_create_cells, print_debug,
                         get_driver, remove, make_ace, set as yt_set, select_rows, patch_op_spec)

from helpers import get_disabled_cache_config

from yt.clickhouse import get_clique_spec_builder
from yt.clickhouse.test_helpers import get_host_paths, get_clickhouse_server_config

from yt.environment import arcadia_interop

from yt_env_setup import YTEnvSetup, is_asan_build, is_tsan_build

from yt.wrapper import YtClient
from yt.wrapper.common import simplify_structure, GB

from yt.common import update, update_inplace, YtError, wait, parts_to_uuid, YtResponseError

from yt.test_helpers.profiler import Profiler

import yt.packages.requests as requests

import yt.yson as yson

import pytest

if is_tsan_build():
    import yatest.common

from gdb_helpers import attach_gdb

from collections import defaultdict
from contextlib import contextmanager
from threading import Thread
from uuid import uuid4
import os
import errno
import time
import json
import random
import copy
import re
import string
import pathlib
from typing import List

HOST_PATHS = get_host_paths(arcadia_interop, ["ytserver-clickhouse", "clickhouse-trampoline", "ytserver-log-tailer"])

DEFAULT_ORCHID_ROOT = "//sys/strawberry/chyt_orchids"

DEFAULTS = {
    "memory_config": {
        "footprint": 1 * GB,
        "clickhouse": int(2.5 * GB),
        "reader": 1 * GB,
        "uncompressed_block_cache": 0,
        "compressed_block_cache": 0,
        "chunk_meta_cache": 0,
        "log_tailer": 0,
        "watchdog_oom_watermark": 0,
        "watchdog_window_oom_watermark": 0,
        "clickhouse_watermark": 1 * GB,
        "memory_limit": int((1 + 2.5 + 1 + 1) * GB),
        "max_server_memory_usage": int((1 + 2.5 + 1) * GB),
    },
    "host_ytserver_clickhouse_path": HOST_PATHS["ytserver-clickhouse"],
    "host_clickhouse_trampoline_path": HOST_PATHS["clickhouse-trampoline"],
    "host_ytserver_log_tailer_path": HOST_PATHS["ytserver-log-tailer"],
    "cpu_limit": 1,
    "enable_monitoring": False,
    "clickhouse_config": {},
    "max_instance_count": 100,
}

QUERY_TYPES_WITH_OUTPUT = ("describe", "select", "show", "exists", "explain", "with")

UserJobFailed = 1205
QueryFailedError = 2200
InstanceUnavailableCode = 2201


def get_current_test_name():
    return os.environ.get('PYTEST_CURRENT_TEST').split(':')[-1].split(' ')[0]


def _generate_random_alias():
    return ''.join(random.choices(string.ascii_lowercase, k=10))


class Clique(object):
    base_config = None
    clique_index = 0
    query_index = 0
    path_to_run = None
    core_dump_path = None
    proxy_address = None
    clique_index_by_test_name = {}
    alias = None
    tvm_secret = None
    tls_secrets = {}
    sql_udf_path = None
    query_log_table_path = None
    storage_artifacts_path = None
    materialized_views_path = None
    election_lock_path = None

    def __init__(self, instance_count,
                 max_failed_job_count=0,
                 config_patch=None,
                 cpu_limit=None,
                 alias=None,
                 export_query_log=False,
                 enable_object_repository=True,
                 remove_storage_artifacts_on_exit=True,
                 disable_chunk_spec_cache=False,
                 chunk_spec_cache_capacity=None,
                 disable_logging=False,
                 discovery_via_sql=False,
                 **kwargs):
        """
        alias: str
            Alias for the database. With or without asterisk: both forms are legal.
            It will be stored in self.alias with all asterisks discarded.

            Is generated randomly if not provided.

        disable_logging: bool
            Disable instance log files, only errors are written to stderr.
            Useful for tests with lots of queries, which may otherwise run out of disk space.
            System log tables (e.g. query log) are not affected.
        """

        self.yt_client = YtClient(config={
            "enable_token": False,
            "backend": "native",
            "driver_config": get_driver().get_config(),
        })

        self.discovery_via_sql = discovery_via_sql
        self.alias = (alias.removeprefix("*")
                      if alias is not None
                      else _generate_random_alias())

        assert self.alias != ""

        discovery_patch = {
            "yt": {
                "orchid_root": "{}/{}".format(DEFAULT_ORCHID_ROOT, self.alias),
                "discovery": {
                    "version": 2,
                    "heartbeat_period": 400,
                    "attribute_update_period": 2000,
                    "lease_timeout": 5000,
                },
                "user_defined_sql_objects_storage": {
                    "update_period": 300,
                    "expire_after_successful_sync_time": 1000,
                },
            },
        }
        if not disable_chunk_spec_cache:
            chunk_spec_cache_config = {}
            if chunk_spec_cache_capacity is not None:
                chunk_spec_cache_config["capacity"] = chunk_spec_cache_capacity
            discovery_patch["yt"]["subquery"] = {"chunk_spec_cache": chunk_spec_cache_config}
        config = update(Clique.base_config, discovery_patch)

        if export_query_log:
            system_log_table_dir = f"//sys/strawberry/chyt/{self.alias}/artifacts/system_log_tables"
            create("map_node", system_log_table_dir, recursive=True)

            self.query_log_table_path = f"{system_log_table_dir}/query_log/0"
            self.election_lock_path = f"//sys/strawberry/chyt/{self.alias}/leader_lock"

            log_table_config_patch = {
                "yt": {
                    "system_log_table_exporters": {
                        "cypress_root_directory": system_log_table_dir,
                        "default": {
                            "enabled": True,
                            "max_rows_to_keep": 100000,
                            "reporting_period": 100,
                        },
                    },
                    "election_manager": {
                        "lock_path": self.election_lock_path,
                        "lock_acquisition_period": 300,
                        "transaction_timeout": 5000,
                        "transaction_ping_period": 1000,
                    },
                },
            }
            config = update(config, log_table_config_patch)

        if config_patch is not None:
            config = update(config, config_patch)

        if disable_logging:
            # Replaced as a whole, since update() cannot remove rules and writers.
            config["logging"] = {
                "rules": [{"min_level": "error", "writers": ["stderr"]}],
                "writers": {"stderr": {"type": "stderr"}},
            }

        self.orchid_root = config["yt"]["orchid_root"]
        self.discovery_servers = ls("//sys/discovery_servers")

        # alias processing
        config["yt"]["clique_alias"] = self.alias

        self.sql_udf_path = "//sys/strawberry/chyt/{}/user_defined_sql_functions".format(self.alias)
        ace = make_ace("allow", "chyt-sql-objects", ["read", "write", "remove"])
        # A prior test may have died before __exit__ and left this node behind.
        create("map_node", self.sql_udf_path, recursive=True, force=True, attributes={
            "acl": [ace],
        })
        config["yt"]["user_defined_sql_objects_storage"]["path"] = self.sql_udf_path
        config["yt"]["user_defined_sql_objects_storage"]["enabled"] = True

        self.remove_storage_artifacts_on_exit = remove_storage_artifacts_on_exit
        if enable_object_repository:
            config["yt"]["object_repository"] = dict()
            self.storage_artifacts_path = "//sys/strawberry/chyt/{}/storage_artifacts".format(self.alias)
            self.materialized_views_path = "//sys/strawberry/chyt/{}/materialized_views".format(self.alias)
            config["yt"]["object_repository"]["root_path"] = self.storage_artifacts_path
            materialized_views_config = config["yt"].setdefault("materialized_views", {})
            materialized_views_config.setdefault("root_path", self.materialized_views_path)
            materialized_views_ace = make_ace(
                "allow",
                config["yt"]["user"],
                ["read", "write", "remove"],
            )
            create("map_node", self.storage_artifacts_path, recursive=True, ignore_existing=True, attributes={
                "acl": [ace],
            })
            create("map_node", self.materialized_views_path, recursive=True, ignore_existing=True, attributes={
                "acl": [
                    ace,
                    materialized_views_ace,
                    # Creating nodes with explicit ACLs requires administer on their parent maps.
                    make_ace(
                        "allow",
                        "chyt-sql-objects",
                        "administer",
                        inheritance_mode="immediate_descendants_only",
                    ),
                ],
            })

        spec = {"pool": None}
        self.is_tracing = False
        if "YT_TRACE_DUMP_DIR" in os.environ:
            self.is_tracing = True
            spec["tasks"] = {"instances": {"environment": {"YT_TRACE_DUMP_DIR": os.environ["YT_TRACE_DUMP_DIR"]}}}
        if "spec" in kwargs:
            spec = update(spec, kwargs.pop("spec"))

        test_name = get_current_test_name()
        clique_index_in_test = Clique.clique_index_by_test_name.get(test_name, 0)
        Clique.clique_index_by_test_name[test_name] = clique_index_in_test + 1
        clique_dir_name = "clickhouse-{}-{}".format(test_name, clique_index_in_test)

        self.log_root = os.path.join(self.path_to_run, "logs", clique_dir_name)
        self.stderr_root = os.path.join(self.path_to_run, "stderrs", clique_dir_name)
        for root in (self.log_root, self.stderr_root):
            try:
                os.makedirs(root)
            except OSError as e:
                if e.errno == errno.EEXIST:
                    pass
            os.chmod(root, 0o777)

        for writer_key, writer in config["logging"]["writers"].items():
            if writer["type"] == "file":
                writer["file_name"] = os.path.join(self.log_root, writer["file_name"])

        filename = "//sys/clickhouse/config-{}.yson".format(Clique.clique_index)
        Clique.clique_index += 1
        create("file", filename)
        config_str = yson.dumps(config, yson_format="pretty")
        assert config_str.find(b"TestSecret") == -1
        write_file(filename, config_str)

        cypress_config_paths = {"clickhouse_server": (filename, "config.yson")}
        if "cypress_ytserver_log_tailer_config_path" in kwargs:
            cypress_config_paths["log_tailer"] = (
                kwargs.pop("cypress_ytserver_log_tailer_config_path"),
                "log_tailer_config.yson",
            )

        if is_tsan_build():
            llvm_symbolizer_path = "//tmp/llvm-symbolizer"

            self._upload_llvm_symbolizer(llvm_symbolizer_path)

            # XXX: It is not a config. However there is no requirements to be config.
            cypress_config_paths["llvm-symbolizer"] = (
                llvm_symbolizer_path,
                None,
            )

        core_dump_destination = os.environ.get("YT_CORE_DUMP_DESTINATION")

        spec_builder = get_clique_spec_builder(
            instance_count,
            cypress_config_paths=cypress_config_paths,
            max_failed_job_count=max_failed_job_count,
            defaults=DEFAULTS,
            cpu_limit=cpu_limit,
            spec=spec,
            core_dump_destination=core_dump_destination,
            trampoline_log_file=os.path.join(self.log_root, "trampoline-$YT_JOB_INDEX.debug.log"),
            stderr_file=os.path.join(self.stderr_root, "stderr.clickhouse-$YT_JOB_INDEX"),
            ytserver_readiness_timeout=40,
            tvm_secret=Clique.tvm_secret,
            client=self.yt_client,
            **kwargs
        )

        self.spec = simplify_structure(spec_builder.build(client=self.yt_client))
        self.cluster_secret = self.spec["secure_vault"]["CHYT_CLUSTER_SECRET"]
        create_user("chyt-http-proxy", ignore_existing=True)
        self.cluster_secrets_root = f"//sys/strawberry/chyt/{self.alias}/cluster_secrets"
        create("map_node", f"//sys/strawberry/chyt/{self.alias}", recursive=True, ignore_existing=True)
        create("map_node", self.cluster_secrets_root, ignore_existing=True, attributes={
            "inherit_acl": False,
            "acl": [
                make_ace("allow", "root", ["read", "write", "remove", "administer"]),
                make_ace("allow", "chyt-http-proxy", "read"),
            ],
        })
        # Test cleanup recreates service users between cases; refresh their ACL identities.
        yt_set(self.cluster_secrets_root + "/@inherit_acl", False)
        yt_set(self.cluster_secrets_root + "/@acl", [
            make_ace("allow", "root", ["read", "write", "remove", "administer"]),
            make_ace("allow", "chyt-http-proxy", "read"),
        ])
        create("map_node", self.cluster_secrets_root + "/operations", ignore_existing=True)

        for key, value in Clique.tls_secrets.items():
            self.spec.setdefault("secure_vault", {})
            self.spec["secure_vault"][key] = value

        if not is_asan_build() and core_dump_destination is not None:
            self.spec["tasks"]["instances"]["force_core_dump"] = True

        self.spec["alias"] = "*" + self.alias

        if is_tsan_build():
            def _patch_external_symbolizer_path(options: str, path: str) -> str:
                patch = f"external_symbolizer_path={path}"

                if "external_symbolizer_path" not in options:
                    return options + " " + patch

                pattern = r"external_symbolizer_path=\S+"
                result = re.sub(pattern, patch, options)
                assert result != options, "external_symbolizer_path is either empty or badly formatted"

                return result

            if "tasks" not in spec:
                spec["tasks"] = {"instances": {}}

            for task_key in spec["tasks"]:
                task = spec["tasks"][task_key]
                environment = task.get("environment", {})

                environment["TSAN_OPTIONS"] = _patch_external_symbolizer_path(
                    environment.get("TSAN_OPTIONS", ""),
                    "./llvm-symbolizer",
                )

                task["environment"] = environment

        self.instance_count = instance_count

        create_access_control_object(name=self.alias, namespace="chyt", ignore_existing=True)

    def _upload_llvm_symbolizer(self, llvm_symbolizer_path):
        with open(yatest.common.binary_path("contrib/libs/llvm20/tools/llvm-symbolizer/llvm-symbolizer"), 'rb') as f:
            self.yt_client.create("file", llvm_symbolizer_path, attributes={"executable": True})
            self.yt_client.write_file(llvm_symbolizer_path, f)

    def get_group_id(self):
        return self.alias or self.get_clique_id()

    def get_active_instances(self):
        assert len(self.discovery_servers) > 0
        discovery_server = self.discovery_servers[0]
        group_id = self.get_group_id()
        clique_id = self.get_clique_id()
        try:
            instances = ls(
                "//sys/discovery_servers/{}/orchid/discovery_server/chyt/{}/@members"
                .format(discovery_server, group_id),
                attributes=["host", "http_port", "tcp_port", "monitoring_port", "job_cookie", "pid", "clique_id"],
                verbose=False,
            )
            return [
                instance for instance in instances
                if instance.attributes.get("clique_id") == clique_id
            ]
        except YtResponseError:
            return []

    def get_active_instance_count(self):
        return len(self.get_active_instances())

    # Returns the job cookie of the instance holding the leader lock or None if there is no leader.
    def get_leader_instance_cookie(self):
        assert self.election_lock_path is not None
        if not exists(self.election_lock_path, verbose=False):
            return None

        # Lock transaction title is "Lock transaction for <group name>:<member name>".
        title_prefix = "Lock transaction for clique:"

        for election_lock in get(self.election_lock_path + "/@locks", verbose=False):
            if election_lock["state"] != "acquired":
                continue
            title = get("#{}/@title".format(election_lock["transaction_id"]), default="", verbose=False)
            if title.startswith(title_prefix):
                return int(title[len(title_prefix):])
        return None

    # Validate number of rows that were read from storage.
    def make_query_and_validate_read_row_count(self, query, exact=None, min=None, max=None, verbose=True, **kwargs):
        result = self.make_query(query, verbose=verbose, only_rows=False, **kwargs)
        assert (exact is not None) ^ (min is not None and max is not None)
        if exact is not None:
            assert result["statistics"]["rows_read"] == exact, f"Expected {exact}, but got {result['statistics']['rows_read']}"
        else:
            assert min <= result["statistics"]["rows_read"] <= max
        return result["data"]

    # Validate number of rows retrieved from the ISource using the query log.
    # Rows that were filtered out during conversion are not counted.
    def make_query_and_validate_prewhered_row_count(self, query, exact=None, min=None, max=None, **kwargs):
        assert self.query_log_table_path is not None
        assert (exact is not None) ^ (min is not None and max is not None)

        result = self.make_query(query, full_response=True, **kwargs)
        query_log_rows = self.wait_and_get_query_log_rows(result.headers["X-ClickHouse-Query-Id"])

        block_rows = 0
        for row in query_log_rows:
            statistics = row.get('chyt_query_statistics', {})
            source = statistics.get("secondary_query_source", {})
            block = source.get("block_rows", {})
            block_rows += block.get("sum", 0)

        if exact is not None:
            assert block_rows == exact, f"Expected {exact} rows count, but get {block_rows}"
        else:
            assert min <= block_rows <= max

        return result.json()["data"]

    @contextmanager
    def batch_prewhered_row_count_checks(self):
        """Return query results immediately and validate exact row counts on exit."""
        assert self.query_log_table_path is not None
        query_checks = {}

        def query_with_row_count_check(query, exact, **kwargs):
            result = self.make_query(query, full_response=True, **kwargs)
            query_checks[result.headers["X-ClickHouse-Query-Id"]] = (query, exact)
            return result.json()["data"]

        yield query_with_row_count_check

        block_rows_by_query = defaultdict(int)
        for row in self.wait_and_get_query_log_rows_batch(list(query_checks)):
            block_rows_by_query[row["initial_query_id"]] += (
                row.get("chyt_query_statistics", {})
                .get("secondary_query_source", {})
                .get("block_rows", {})
                .get("sum", 0)
            )

        for query_id, (query, expected_rows) in query_checks.items():
            block_rows = block_rows_by_query[query_id]
            assert block_rows == expected_rows, (
                f"{query}: expected {expected_rows} rows, got {block_rows}"
            )

    def _print_progress(self):
        print_debug(self.op.build_progress(), "(active instance count: {})".format(self.get_active_instance_count()))

    def __enter__(self):
        self.op = start_op("vanilla", spec=self.spec, track=False)
        self.cluster_secret_path = self.cluster_secrets_root + "/operations/" + self.op.id
        create("document", self.cluster_secret_path, attributes={"value": self.cluster_secret})

        self.log_root_alternative = os.path.realpath(
            os.path.join(self.log_root, "..", "clickhouse-{}".format(self.op.id))
        )
        os.symlink(self.log_root, self.log_root_alternative)

        print_debug("Waiting for clique {} to become ready".format(self.op.id))
        print_debug("Logging roots:\n- {}\n- {}".format(self.log_root, self.log_root_alternative))

        max_counter_value = 600
        counter = 0
        while True:
            state = self.op.get_state(verbose=False)

            # ClickHouse operations should never complete by itself.
            assert state != "completed"

            if state == "aborted" or state == "failed":
                raise self.op.get_error()
            elif state == "running":
                if self.get_active_instance_count() == self.instance_count:
                    break

            if counter % 30 == 0:
                self._print_progress()
            elif counter >= max_counter_value:
                raise YtError("Clique did not start in time")

            time.sleep(self.op._poll_frequency)
            counter += 1

        self._print_progress()

        print_debug("Waiting for all instances to know about each other")

        def check_all_instance_pairs():
            instances = self.get_active_instances()
            return len(instances) == self.instance_count and self._check_discovery_sync(instances)

        wait(check_all_instance_pairs)

        return self

    def __exit__(self, exc_type, exc_value, traceback):
        print_debug("Exiting clique", self.op.id)
        try:
            self.op.complete()
            remove(self.cluster_secret_path, force=True)

            if self.sql_udf_path:
                remove(self.sql_udf_path, recursive=True, force=True)
            if self.storage_artifacts_path and self.remove_storage_artifacts_on_exit:
                remove(self.storage_artifacts_path, recursive=True, force=True)
            if self.materialized_views_path and self.remove_storage_artifacts_on_exit:
                remove(self.materialized_views_path, recursive=True, force=True)

        except YtError as err:
            print_debug("Error while completing clique operation:", err)
        clique_error = None
        try:
            self.op.track()
        except YtError as err:
            clique_error = err

        for breakpoint_name in ls("//sys/clickhouse/breakpoints"):
            remove("//sys/clickhouse/breakpoints/{}".format(breakpoint_name), recursive=True)

        if clique_error is not None:
            if exc_type is not None:
                original_error = exc_value
                raise YtError(
                    "ClickHouse request failed and resulted in clique failure",
                    inner_errors=[original_error, clique_error],
                )
            else:
                raise YtError("Clique failed", inner_errors=[clique_error])

        # Pass the error.
        return False

    @staticmethod
    def _parse_error(text):
        lines = text.split("\n")
        in_error = False
        result = []
        for line in lines:
            if line.startswith("std::exception") or line.startswith("Code:") or line.startswith('"exception"'):
                in_error = True
            if in_error:
                result.append(line)
        if len(result) == 0:
            return None
        return YtError("ClickHouse request failed:\n" + "\n".join(result))

    def make_request(self, url, query, headers, format="JSON", params=None, verbose=False,
                     only_rows=True, full_response=False, timeout=None, method="POST", auth=None, proxies=None):
        if params is None:
            params = {}
        # Make some improvements to query: strip trailing semicolon, add format if needed.

        def prepare_query(query):
            import re
            query = query.strip()

            assert not re.search(r'\bformat\s+\w+', query, re.IGNORECASE), \
                "Query should not contain FORMAT clause"
            query_type = query.strip().split(" ", 1)[0]
            if query.endswith(";"):
                query = query[:-1]
            output_present = query_type.lower() in QUERY_TYPES_WITH_OUTPUT
            if output_present:
                query = query + " format " + format

            return query, output_present

        if len(query) != 0:
            query, output_present = prepare_query(query)
        else:
            params["query"], output_present = prepare_query(params["query"])

        params["output_format_json_quote_64bit_integers"] = 0
        params["output_format_json_quote_denormals"] = 1

        result = requests.request(
            method=method, url=url, data=query, headers=headers, params=params,
            timeout=timeout, verify=False, auth=auth, proxies=proxies)

        inner_errors = []

        output = ""
        if result.status_code != 200:
            output += "Query failed, HTTP code: {}\n".format(result.status_code)
            if "X-Yt-Error" in result.headers:
                error = YtError(**json.loads(result.headers["X-Yt-Error"]))
            else:
                error = self._parse_error(result.text)

            if error:
                output += "Error: {}\n".format(error)
                inner_errors.append(error)
            else:
                output += "Cannot parse error from response data; full response is listed below.\n"
                verbose = True

        if verbose:
            output += "Headers:\n"
            output += json.dumps(dict(result.headers)) + "\n"
            output += "Data:\n"
            output += result.text

        print_debug(output)

        if full_response:
            return result

        if result.status_code != 200:
            raise YtError(
                message="ClickHouse query failed. Output:\n" + output,
                attributes={"query": query, "query_id": result.headers.get("query_id", "(n/a)")},
                code=QueryFailedError,
                inner_errors=inner_errors,
            )
        else:
            if output_present:
                if format == "JSON":
                    result = result.json()
                if only_rows and format == "JSON":
                    result = result["data"]
                return result
            else:
                return None

    def make_direct_query(
            self,
            instance,
            query,
            settings=None,
            user="root",
            format="JSON",
            verbose=True,
            only_rows=True,
            full_response=False,
            timeout=None,
            headers=None,
            query_id=None,
    ):
        host = instance.attributes["host"]
        port = instance.attributes["http_port"]
        proxies = None
        if host == "localhost":
            host = "[::1]"
            proxies = {"no_proxy": "::1"}

        if query_id is None:
            query_id = parts_to_uuid(random.randint(0, 2 ** 64 - 1), (Clique.clique_index << 32) | Clique.query_index)
            Clique.query_index += 1

        if headers is None:
            headers = {}

        headers = dict(headers)
        headers.setdefault("X-ClickHouse-Key", self.cluster_secret)
        headers["X-ClickHouse-User"] = user
        headers["X-Yt-Trace-Id"] = query_id
        headers["X-Yt-Span-Id"] = "0"
        headers["X-Yt-Sampled"] = str(int(self.is_tracing))

        print_debug()
        print_debug("Querying {0}:{1} with the following data:\n> {2}".format(host, port, query))
        print_debug("Query id: {}".format(query_id))
        print_debug("Query headers:", {
            key: "<redacted>" if key.lower() == "x-clickhouse-key" else value
            for key, value in headers.items()
        })

        try:
            return self.make_request(
                "http://{}:{}/query".format(host, port),
                query,
                params=settings,
                format=format,
                verbose=verbose,
                only_rows=only_rows,
                full_response=full_response,
                headers=headers,
                timeout=timeout,
                proxies=proxies,
            )
        except requests.ConnectionError as err:
            print_debug("Caught network level error: ", err)
            errors = [YtError("ConnectionError: " + str(err))]
            stderr = "(n/a)"
            print_debug("Waiting for instance {} to finish".format(str(instance)))
            try:
                wait(
                    lambda: get(
                        self.op.get_path() + "/controller_orchid/running_jobs/" + str(instance) + "/state", default=None
                    ) != "running"
                )
                print_debug("Instance {} has failed".format(str(instance)))
                stderr = self.op.read_stderr(str(instance)).decode()
                if verbose:
                    print_debug("Stderr:\n" + stderr)
            except YtError as err2:
                errors.append(err2)
            raise YtError("Instance unavailable, stderr:\n" + stderr, inner_errors=errors, code=InstanceUnavailableCode)

    def make_query_via_proxy(
        self,
        query,
        format="JSON",
        settings=None,
        verbose=True,
        only_rows=True,
        full_response=False,
        headers=None,
        alias=None,
        user="root",
        endpoint="/chyt",
        chyt_proxy=False,
        https_proxy=False,
        session_id: str | None = None,
        method="POST",
        autofill_clique_alias=True,
        auth=None,
    ):
        """
        chyt_proxy:
            Use special chyt-proxy instead of regular one.
            Note: at this moment the only valid for chyt-proxy endpoint is "/".
        https_proxy:
            Use https proxy instead of http one.
        autofill_clique_alias:
            fill corresponding query's field with 'self.alias' value
        """

        # Configure headers.
        if headers is None:
            headers = {}
        headers["X-Yt-User"] = user

        # Fill alias if necessary.
        if alias is None and autofill_clique_alias:
            alias = self.alias

        # Configure params.
        params = {}

        if alias is not None:
            params["chyt.clique_alias"] = alias
        if session_id is not None:
            params["session_id"] = session_id

        if settings is not None:
            update_inplace(params, settings)

        # Configure url.
        if chyt_proxy:
            address = (self.chyt_https_address if https_proxy
                       else self.chyt_http_address)
        else:
            address = (self.proxy_https_address if https_proxy
                       else self.proxy_address)

        assert address is not None
        url = address + endpoint

        print_debug("\nQuerying proxy {0} with the following data:\n> {1}".format(url, query))

        return self.make_request(
            url,
            query,
            headers,
            params=params,
            format=format,
            verbose=verbose,
            only_rows=only_rows,
            full_response=full_response,
            method=method,
            auth=auth,
        )

    def make_query(
            self,
            query,
            user="root",
            format="JSON",
            settings=None,
            verbose=True,
            only_rows=True,
            full_response=False,
            timeout=None,
            headers=None,
    ):
        instances = self.get_active_instances()
        assert len(instances) > 0
        instance = random.choice(instances)
        return self.make_direct_query(
            instance,
            query,
            settings=settings,
            user=user,
            format=format,
            verbose=verbose,
            only_rows=only_rows,
            full_response=full_response,
            timeout=timeout,
            headers=headers,
        )

    def make_async_query(self, *args, **kwargs):
        t = Thread(target=self.make_query, args=args, kwargs=kwargs)
        t.start()
        return t

    def make_async_query_via_proxy(self, *args, **kwargs):
        t = Thread(target=self.make_query_via_proxy, args=args, kwargs=kwargs)
        t.start()
        return t

    def get_orchid(self, instance, path, verbose=True):
        orchid_path = "{}/{}".format(self.orchid_root, instance.attributes["job_cookie"])
        return get(orchid_path + path, verbose=verbose)

    def get_profiler(self, instance_id=None):
        if instance_id is None:
            instance_id = self.get_active_instances()[0].attributes["job_cookie"]

        sensors_path = "{}/{}/sensors".format(self.orchid_root, instance_id)

        return Profiler(self.yt_client, sensors_path)

    def get_profiler_counter(self, sensor, instance_id=None):
        return self.get_profiler(instance_id).counter(sensor)

    def get_profiler_gauge(self, sensor, instance_id=None):
        return self.get_profiler(instance_id).gauge(sensor)

    def resize(self, size):
        patch_op_spec(self.op.id, patches=[{"path": "/tasks/instances/job_count", "value": size}])
        wait(lambda: self.get_active_instance_count() == size)

    def get_clique_id(self):
        return self.op.id

    def _check_discovery_sync(self, instances):
        if not instances:
            return False
        if self.discovery_via_sql:
            # Older images do not expose the current clique_discovery Orchid node.
            try:
                return all(self.make_direct_query(
                    instance, "select count() as instance_count from system.clique", verbose=False
                ) == [{"instance_count": self.instance_count}] for instance in instances)
            except YtError:
                return False
        job_ids = {str(instance) for instance in instances}
        for instance in instances:
            try:
                response = requests.get(
                    "http://{}:{}/orchid/clique_discovery".format(
                        instance.attributes["host"], instance.attributes["monitoring_port"]
                    ),
                    timeout=5,
                )
                response.raise_for_status()
                members = response.json()
            except (requests.ConnectionError, requests.Timeout):
                return False
            if set(members) != job_ids:
                return False
        return True

    def wait_instance_count(self, instance_count, unwanted_jobs=[], wait_discovery_sync=False):
        unwanted_jobs = [str(job) for job in unwanted_jobs]

        def check():
            instances = sorted(self.get_active_instances())
            if len(instances) != instance_count:
                return False
            for instance in instances:
                if str(instance) in unwanted_jobs:
                    return False
            if wait_discovery_sync:
                return self._check_discovery_sync(instances)
            return True

        wait(check)

    def wait_for_query_log_table(self):
        assert self.query_log_table_path is not None
        wait(lambda: exists(self.query_log_table_path))
        wait(lambda: get(self.query_log_table_path + "/@tablet_state") == "mounted")

    def get_query_log_rows(self, query_id, include_secondary_queries=True):
        query = f'* from [{self.query_log_table_path}] where [initial_query_id] = "{query_id}" and [type] = "QueryFinish"'
        if not include_secondary_queries:
            query += " and [is_initial_query] = 1"

        return select_rows(query, verbose=True)

    def wait_and_get_query_log_rows(self, query_id, include_secondary_queries=True):
        return self.wait_and_get_query_log_rows_batch(
            [query_id], include_secondary_queries=include_secondary_queries,
        )

    def wait_and_get_query_log_rows_batch(
        self,
        query_ids: List[str],
        include_secondary_queries: bool = True,
    ) -> List[dict]:
        """Wait for initial query finish entries and their declared secondary queries."""
        if not query_ids:
            return []

        self.wait_for_query_log_table()

        def wait_for_entries(ids, is_initial):
            ids = set(ids)
            if not ids:
                return []
            id_list = ", ".join(f'"{query_id}"' for query_id in sorted(ids))
            rows = []

            def check():
                nonlocal rows
                rows = select_rows(
                    f"* from [{self.query_log_table_path}] "
                    f"where [query_id] in ({id_list}) "
                    f'and [is_initial_query] = {int(is_initial)} and [type] = "QueryFinish"',
                    verbose=False,
                )
                actual_ids = {row["query_id"] for row in rows}
                assert len(rows) == len(actual_ids)
                return actual_ids == ids

            wait(check)
            return rows

        initial_rows = wait_for_entries(query_ids, is_initial=True)
        if not include_secondary_queries:
            return initial_rows
        secondary_ids = {
            query_id
            for row in initial_rows
            for query_id in row["chyt_secondary_query_ids"]
        }
        return initial_rows + wait_for_entries(secondary_ids, is_initial=False)

    def attach_gdb(self, ex, instance_cookie=0, autoresume=True):
        instances = self.get_active_instances()

        for inst in instances:
            if inst.attributes['job_cookie'] == instance_cookie:
                attach_gdb(inst.attributes['pid'], ex, autoresume=autoresume)


def with_tablet_cell(test):
    test.requires_tablet_cell = True
    return test


class ClickHouseTestBase(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 5
    NUM_SCHEDULERS = 1
    NUM_DISCOVERY_SERVERS = 1
    NODE_PORT_SET_SIZE = 25
    USE_DYNAMIC_TABLES = True

    ENABLE_HTTP_PROXY = True
    ENABLE_CHYT_HTTP_PROXIES = True

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "memory_watchdog_period": 100,
                },
            },
        },
        "job_resource_manager": {
            "resource_limits": {
                "memory": 10 * 2 ** 30,
            },
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "job_tracker": {
                "node_disconnection_timeout": 10_000,
            },
        },
    }

    DELTA_HTTP_PROXY_CONFIG = {
        "clickhouse": {
            "discovery_cache": {
                "soft_age_threshold": 500,
                "hard_age_threshold": 1500,
                "master_cache_expire_time": 500,
            },
            "operation_cache": {
                "expire_after_successful_update_time": 0,
                "refresh_time": yson.YsonEntity(),
            },
        },
    }

    DELTA_CHYT_CONFIG = {
        "solomon_exporter": {"grid_step": 100},
        "yt" : {
            "enable_schema_id_fetching": "1",
        }
    }

    @classmethod
    def _get_proxy_address(cls):
        return "http://" + cls.Env.get_http_proxy_address()

    @classmethod
    def _get_proxy_https_address(cls):
        return "https://" + cls.Env.get_http_proxy_address(https=True)

    @classmethod
    def _get_chyt_http_address(cls):
        return "http://" + cls.Env.get_http_proxy_address(chyt=True)

    @classmethod
    def _get_chyt_https_address(cls):
        return "https://" + cls.Env.get_http_proxy_address(chyt=True, https=True)

    @staticmethod
    def _signal_instance(pid, signal_number):
        print_debug("Killing instance with with os.kill({}, {})".format(pid, signal_number))
        os.kill(pid, signal_number)

    @classmethod
    def _collect_delta_chyt_config(cls):
        result = {}
        for base in cls.__mro__[::-1]:
            patch = base.__dict__.get("DELTA_CHYT_CONFIG", {})
            update_inplace(result, copy.deepcopy(patch))
        return result

    @classmethod
    def setup_class(cls, test_name=None, run_id=None):
        super().setup_class(test_name=test_name, run_id=run_id)
        Clique.path_to_run = cls.path_to_run
        Clique.core_dump_path = os.path.join(cls.path_to_run, "core_dumps")
        if not os.path.exists(Clique.core_dump_path):
            os.mkdir(Clique.core_dump_path)
            os.chmod(Clique.core_dump_path, 0o777)

        if not exists(DEFAULT_ORCHID_ROOT):
            create("map_node", DEFAULT_ORCHID_ROOT, recursive=True)

        if exists("//sys/clickhouse"):
            return

        create("map_node", "//sys/clickhouse")
        create("document", "//sys/clickhouse/config", attributes={"value": {}})
        create("map_node", "//sys/clickhouse/breakpoints")

        # We need to inject cluster_connection into yson config.
        Clique.base_config = get_clickhouse_server_config()
        trace_writer = Clique.base_config["logging"]["writers"].get("trace")
        if trace_writer is not None:
            trace_writer.update(
                file_name=trace_writer["file_name"] + ".zst",
                enable_compression=True,
                compression_method="zstd",
                compression_level=1,
            )

        # COMPAT(max42): see get_clickhouse_server_config() compats.
        Clique.base_config["clickhouse"] = Clique.base_config["engine"]
        del Clique.base_config["engine"]
        Clique.base_config["cluster_connection"] = copy.deepcopy(cls.Env.configs["driver"])
        if "bus_server" in cls.Env.configs["node"][0]:
            Clique.base_config["bus_server"] = copy.deepcopy(cls.Env.configs["node"][0]["bus_server"])
        if "tvm_service" in Clique.base_config["cluster_connection"]:
            Clique.base_config["native_authentication_manager"] = {
                "tvm_service": Clique.base_config["cluster_connection"].pop("tvm_service"),
                "enable_validation": True,
            }
            Clique.base_config["native_authentication_manager"]["tvm_service"].pop("client_dst_map")
            Clique.tvm_secret = Clique.base_config["native_authentication_manager"]["tvm_service"].pop("client_self_secret")

        if cls.Env.yt_config.enable_tls:
            # Pass bus certificates via secure vault environment variables.
            Clique.tls_secrets = {
                "CHYT_BUS_CA_BUNDLE": pathlib.Path(cls.Env.yt_config.internal_ca_cert).read_text(),
                "CHYT_BUS_SERVER_CERTIFICATE": pathlib.Path(cls.Env.yt_config.rpc_cert).read_text(),
                "CHYT_BUS_SERVER_PRIVATE_KEY": pathlib.Path(cls.Env.yt_config.rpc_cert_key).read_text(),
                "CHYT_BUS_CLIENT_CERTIFICATE": pathlib.Path(cls.Env.yt_config.rpc_client_cert).read_text(),
                "CHYT_BUS_CLIENT_PRIVATE_KEY": pathlib.Path(cls.Env.yt_config.rpc_client_cert_key).read_text(),
            }
            Clique.base_config["bus_server"]["ca"] = {
                "environment_variable": "YT_SECURE_VAULT_CHYT_BUS_CA_BUNDLE",
            }
            Clique.base_config["bus_server"]["cert_chain"] = {
                "environment_variable": "YT_SECURE_VAULT_CHYT_BUS_SERVER_CERTIFICATE",
            }
            Clique.base_config["bus_server"]["private_key"] = {
                "environment_variable": "YT_SECURE_VAULT_CHYT_BUS_SERVER_PRIVATE_KEY",
            }
            Clique.base_config["cluster_connection"]["bus_client"]["ca"] = {
                "environment_variable": "YT_SECURE_VAULT_CHYT_BUS_CA_BUNDLE",
            }
            Clique.base_config["cluster_connection"]["bus_client"]["cert_chain"] = {
                "environment_variable": "YT_SECURE_VAULT_CHYT_BUS_CLIENT_CERTIFICATE",
            }
            Clique.base_config["cluster_connection"]["bus_client"]["private_key"] = {
                "environment_variable": "YT_SECURE_VAULT_CHYT_BUS_CLIENT_PRIVATE_KEY",
            }

        Clique.base_config = update(Clique.base_config, cls._collect_delta_chyt_config())

        Clique.proxy_address = cls._get_proxy_address()
        Clique.chyt_http_address = cls._get_chyt_http_address()

    def _create_tmp_path(self):
        self.tmp_path = f"//tmp/{uuid4().hex}"
        create("map_node", self.tmp_path)

    def setup_method(self, method):
        super().setup_method(method)

        self._create_tmp_path()

        create_user("yt-clickhouse-cache")
        create_user("yt-clickhouse")
        create_user("yt-clickhouse-dictionaries")
        yt_set(
            DEFAULT_ORCHID_ROOT + "/@acl/end",
            make_ace("allow", "yt-clickhouse", ["write", "remove"]),
        )

        create_user("chyt-sql-objects")
        yt_set("//sys/accounts/sys/@acl/end", make_ace("allow", "chyt-sql-objects", "use"))

        if getattr(method, "requires_tablet_cell", False) or getattr(type(self), "requires_tablet_cell", False):
            sync_create_cells(1)
        create_access_control_object_namespace(name="chyt")


class ClickHouseTestBaseWithSharedClique(ClickHouseTestBase):
    @pytest.fixture(scope="class", autouse=True)
    def _shared_clique_environment(self):
        super().setup_method(None)
        try:
            yield
        finally:
            super().teardown_method(None)

    @pytest.fixture(scope="class")
    def clique(self, _shared_clique_environment):
        """Keep the default Clique alive until class-scoped environment cleanup."""
        # Per-test Cypress writes bypass CHYT cache invalidation.
        config_patch = update(get_disabled_cache_config(), self._collect_delta_chyt_config())
        with Clique(1, config_patch=config_patch) as clique:
            yield clique

    def setup_method(self, method):
        self._create_tmp_path()

    def teardown_method(self, method):
        pass


def enable_sequoia(test_class):
    test_class.USE_SEQUOIA = True
    test_class.ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    test_class.ENABLE_TMP_ROOTSTOCK = True
    test_class.ENABLE_SYS_OPERATIONS_ROOTSTOCK = True
    test_class.NUM_SECONDARY_MASTER_CELLS = 3
    test_class.MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "transaction_coordinator", "sequoia_node_host"]},
        "12": {"roles": ["sequoia_node_host"]},
        "13": {"roles": ["chunk_host"]},
    }
    return test_class


def grant_system_permissions_to_clickhouse_user(user="yt-clickhouse"):
    yt_set("//sys/clickhouse/@acl/end", make_ace("allow", user, "write"))
    yt_set("//sys/accounts/sys/@acl/end", make_ace("allow", user, "use"))
    yt_set("//sys/schemas/orchid/@acl/end", make_ace("allow", user, "create"))
