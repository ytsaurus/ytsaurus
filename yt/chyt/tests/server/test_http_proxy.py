from base import ClickHouseTestBase, Clique, QueryFailedError, InstanceUnavailableCode, enable_sequoia

from helpers import get_scheduling_options

from yt_commands import (get, write_table, authors, raises_yt_error, abort_job, update_op_parameters, print_debug,
                         create, sync_create_cells, create_user, create_group, add_member, ls,
                         make_ace, remove, set as yt_set)

from yt.common import wait, YtError

from yt_helpers import profiler_factory, write_log_barrier, read_structured_log

import yt.environment.init_operations_archive as init_operations_archive

import yt.packages.requests as requests

from yt_env_setup import Restarter, SCHEDULERS_SERVICE

from requests.auth import HTTPBasicAuth

import os
import pytest
import signal
import threading
import time
import random
import string


def _job_id_of_instance_picked_for_the_query(clique: Clique, query_in_url: bool = False, seed: str = "job_id", **kwargs) -> str:
    """
    seed:
        to produce different queries with the same result.
        (simply use it as a column name)
    """
    query = f"select job_id as {seed} from system.clique where self = 1"
    if query_in_url:
        if "settings" not in kwargs or kwargs["settings"] is None:
            kwargs["settings"] = {}
        kwargs["settings"]["query"] = query
        query = ""

    return clique.make_query_via_proxy(query, **kwargs)[0][seed]


def _job_cookie_of_instance_picked_for_the_query(clique: Clique, **kwargs) -> int:
    return clique.make_query_via_proxy(
        "select job_cookie from system.clique where self = 1", **kwargs)[0]["job_cookie"]


def _generate_string() -> str:
    return ''.join(random.choices(string.ascii_lowercase, k=10))


def _generate_session_id() -> str:
    return _generate_string()


class TestClickHouseHttpProxy(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 4

    ENABLE_TLS = True
    ENABLE_CHYT_HTTPS_PROXIES = True

    DELTA_HTTP_PROXY_CONFIG = {
        "clickhouse": {
            "operation_cache": {
                "refresh_time": 100,
                "expire_after_successful_update_time": 100,
            },
            "permission_cache": {
                "refresh_time": 100,
                "expire_after_failed_update_time": 100,
            },
            "operation_id_update_period": 100,
            "populate_user_with_token": True,
            "read_operation_ids_from": "follower",
        },
    }

    @classmethod
    def setup_class(cls, test_name=None, run_id=None):
        for base in cls.__mro__:
            cfg = base.__dict__.get("DELTA_HTTP_PROXY_CONFIG")
            if cfg and "clickhouse" in cfg:
                cfg["clickhouse"].pop("discovery_cache", None)

        super().setup_class(test_name=test_name, run_id=run_id)
        Clique.proxy_https_address = cls._get_proxy_https_address()
        Clique.chyt_https_address = cls._get_chyt_https_address()

    @authors("a-romanov")
    @pytest.mark.parametrize("method", ["GET", "POST"])
    def test_http_cluster_secret(self, method):
        with Clique(1) as first, Clique(1) as second:
            instance = first.get_active_instances()[0]
            address = "http://{}:{}/query".format(instance.attributes["host"], instance.attributes["http_port"])
            query = "select currentUser() as user format JSON"
            for key, status in [
                (None, 401), ("", 401), ("wrong-key", 401),
                (second.cluster_secret, 401), (first.cluster_secret, 200),
            ]:
                headers = {"X-ClickHouse-User": "root"}
                if key is not None:
                    headers["X-ClickHouse-Key"] = key
                response = requests.request(
                    method, address, headers=headers,
                    params={"query": query} if method == "GET" else None,
                    data=query if method == "POST" else None, timeout=30)
                assert response.status_code == status, response.text
                assert first.cluster_secret not in response.text
                assert second.cluster_secret not in response.text
                if status == 200:
                    assert response.json()["data"] == [{"user": "root"}]
            response = requests.request(
                method, address,
                headers={"X-ClickHouse-User": "root", "x-clickhouse-key": first.cluster_secret},
                params={"query": query} if method == "GET" else None,
                data=query if method == "POST" else None, timeout=30)
            assert response.status_code == 200
            assert response.json()["data"] == [{"user": "root"}]
            from http.client import HTTPConnection
            connection = HTTPConnection(instance.attributes["host"], int(instance.attributes["http_port"]), timeout=30)
            connection.putrequest("POST", "/query")
            connection.putheader("X-ClickHouse-User", "root")
            connection.putheader("X-ClickHouse-Key", first.cluster_secret)
            connection.putheader("x-clickhouse-key", first.cluster_secret)
            connection.putheader("Content-Length", str(len(query)))
            connection.endheaders(query.encode())
            duplicate_response = connection.getresponse()
            assert duplicate_response.status == 401
            duplicate_response.read()
            connection.close()
            assert first.make_query_via_proxy("select 1 as value") == [{"value": 1}]

    @authors("a-romanov")
    def test_http_proxy_legacy_image(self):
        import yatest.common
        legacy_binary = yatest.common.get_param("legacy_chyt_binary")
        if not legacy_binary:
            pytest.skip("A legacy CHYT binary is required for the compatibility check")
        create("table", "//tmp/legacy_table", attributes={"schema": [{"name": "key", "type": "int64"}]})
        write_table("//tmp/legacy_table", [{"key": 1}, {"key": 2}])
        with Clique(2, host_ytserver_clickhouse_path=legacy_binary, discovery_via_sql=True) as clique:
            assert clique.make_query_via_proxy("select sum(key) as value from `//tmp/legacy_table`") == [{"value": 3}]
            instance = clique.get_active_instances()[0]
            response = requests.post(
                "http://{}:{}/query".format(instance.attributes["host"], instance.attributes["http_port"]),
                headers={"X-ClickHouse-User": "root"},
                data="select 1 as value format JSON", timeout=30)
            # Demonstrate that this really is an image without HTTP key enforcement.
            assert response.status_code == 200
            assert response.json()["data"] == [{"value": 1}]

    @authors("a-romanov")
    def test_http_secret_not_logged(self):
        import json
        sync_create_cells(1)
        with Clique(1, export_query_log=True, config_patch={
            "yt": {"enable_http_header_log": True, "http_header_blacklist": "never-match"},
        }) as clique:
            response = clique.make_query_via_proxy("select 1 as value", full_response=True)
            rows = clique.wait_and_get_query_log_rows(response.headers["X-ClickHouse-Query-Id"])
            assert clique.cluster_secret not in json.dumps(rows)
            assert "x-clickhouse-key" not in json.dumps(rows).lower()
            create_user("secret_reader")
            with raises_yt_error("Access denied"):
                get(clique.cluster_secret_path, authenticated_user="secret_reader")
            with raises_yt_error("Access denied"):
                yt_set(clique.cluster_secret_path, "replacement", authenticated_user="secret_reader")
        from pathlib import Path
        for log in Path(clique.log_root).glob("*.log"):
            assert clique.cluster_secret not in log.read_text()
        for log in Path(clique.log_root).parent.glob("http-proxy-*.json.log"):
            assert clique.cluster_secret not in log.read_text()

    @authors("a-romanov")
    def test_http_proxy_requires_secret(self):
        with Clique(1) as clique:
            # The proxy must not fall back to forwarding unauthenticated requests.
            yt_set(clique.cluster_secret_path, "")
            with raises_yt_error("Failed to obtain clique credentials"):
                clique.make_query_via_proxy("select 1")
            yt_set(clique.cluster_secret_path, clique.cluster_secret)
            wait(lambda: clique.make_query_via_proxy("select 1 as value") == [{"value": 1}], ignore_exceptions=True)

    @authors("a-romanov")
    def test_http_proxy_secret_operation_binding(self):
        alias = "secret-operation-binding"
        with Clique(1, alias=alias) as first:
            assert first.make_query_via_proxy("select 1 as value") == [{"value": 1}]
            old_id, old_secret = first.op.id, first.cluster_secret
        with Clique(1, alias=alias) as second:
            assert second.op.id != old_id
            assert second.cluster_secret != old_secret
            # A previous operation's record under the same alias must not suffice.
            stale_path = second.cluster_secrets_root + "/operations/" + old_id
            create("document", stale_path, attributes={"value": old_secret})
            remove(second.cluster_secret_path)
            with raises_yt_error("Failed to obtain clique credentials"):
                second.make_query_via_proxy("select 1")
            create("document", second.cluster_secret_path, attributes={"value": second.cluster_secret})
            wait(lambda: second.make_query_via_proxy("select 1 as value") == [{"value": 1}], ignore_exceptions=True)
            remove(stale_path)

    def _get_proxy_metric(self, metric_name):
        return profiler_factory().at_http_proxy(self.Env.get_http_proxy_address()).counter(metric_name)

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize(
        "authentication_enabled,allowed_source,ticket_checking",
        [(False, True, True), (True, True, True), (True, False, True), (True, True, False)],
        ids=["disabled", "trusted-source", "empty-allowlist", "checking-disabled"],
    )
    def test_http_tvm_authentication(self, authentication_enabled, allowed_source, ticket_checking):
        native_authentication = Clique.base_config.get("native_authentication_manager")
        if not native_authentication:
            pytest.skip("TVM service support is required")
        tvm_id = native_authentication["tvm_service"]["client_self_id"]
        patch = {
            "yt": {
                "enable_http_tvm_authentication": authentication_enabled,
                "http_allowed_service_tvm_ids": [tvm_id] if allowed_source else [],
            },
            "native_authentication_manager": {
                "tvm_service": {
                    "client_enable_service_ticket_checking": ticket_checking,
                },
            },
        }

        with Clique(1, config_patch=patch) as clique:
            instance = clique.get_active_instances()[0]
            address = "http://{}:{}".format(
                instance.attributes["host"], instance.attributes["http_port"]
            )
            query = "select currentUser() as user format JSON"
            for method in ["GET", "POST"]:
                for ticket, status in [
                    (None, 403),
                    ("", 403),
                    ("invalid-ticket", 403),
                    (f"TestTicket-{tvm_id}-{tvm_id + 1}", 403),
                    (f"TestTicket-{tvm_id + 1}-{tvm_id}", 403),
                    (f"TestTicket-{tvm_id}-{tvm_id}", 200),
                ]:
                    if not authentication_enabled:
                        status = 200
                    elif status == 200 and not (allowed_source and ticket_checking):
                        status = 403
                    headers = {"X-ClickHouse-User": "root", "X-ClickHouse-Key": clique.cluster_secret}
                    if ticket is not None:
                        headers["X-Ya-Service-Ticket"] = ticket
                    response = requests.request(
                        method,
                        address + "/query",
                        headers=headers,
                        params={"query": query} if method == "GET" else None,
                        data=query if method == "POST" else None,
                        timeout=30,
                    )
                    assert response.status_code == status, (method, ticket, response.text)
                    if status == 200:
                        assert response.json()["data"] == [{"user": "root"}]

    @authors("ivanzhukov", "evgenstf", "barykinni")
    def test_instance_choice(self):
        with Clique(5, alias="test_alias") as clique:
            for job_cookie in range(5):
                for add_asterisk in [False, True]:  # alias can be written with or without an asterisk
                    database_alias = "*" * int(add_asterisk) + "test_alias"

                    proxy_response = clique.make_query_via_proxy(
                        "select * from system.clique", alias=database_alias + "@" + str(job_cookie)
                    )

                    for instance_response in proxy_response:
                        assert (
                            instance_response["self"] == 1
                            if instance_response["job_cookie"] == job_cookie
                            else instance_response["self"] == 0
                        )

                with raises_yt_error(code=QueryFailedError):  # operation-id is no longer supported
                    clique.make_query_via_proxy(
                        "select * from system.clique", alias=clique.op.id + "@" + str(job_cookie)
                    )

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select * from system.clique", alias="*test_alias@aaa")

    @authors("ivanzhukov", "dakovalkov", "gudqeit")
    @pytest.mark.parametrize("has_alias", [True, False])
    def test_http_proxy_simple(self, has_alias):
        discovery_version = 2
        patch = {
            "yt": {
                "discovery": {
                    "version": discovery_version,
                }
            }
        }
        alias = "*ch_alias_{}".format(discovery_version) if has_alias else None

        with Clique(1, config_patch=patch, alias=alias) as clique:
            proxy_response = clique.make_query_via_proxy("select * from system.clique")
            response = clique.make_query("select * from system.clique")
            assert len(response) == 1
            assert proxy_response == response

            jobs = list(clique.op.get_running_jobs())
            assert len(jobs) == 1

            print_debug("Aborting job", jobs[0])
            abort_job(jobs[0])
            clique.wait_instance_count(1, unwanted_jobs=jobs, wait_discovery_sync=True)

            proxy_response = clique.make_query_via_proxy("select * from system.clique")
            response = clique.make_query("select * from system.clique")
            assert len(response) == 1
            assert proxy_response == response

    @authors("ivanzhukov", "dakovalkov")
    def test_ban_dead_instance_in_proxy(self):
        patch = {
            "yt": {
                "discovery": {
                    # Set big value to prevent node disappearing from discovery group.
                    "lease_timeout": 50000,
                }
            }
        }

        cache_missed_count = self._get_proxy_metric("clickhouse_proxy/discovery_cache/missed_count")
        force_update_count = self._get_proxy_metric("clickhouse_proxy/force_update_count")
        banned_count = self._get_proxy_metric("clickhouse_proxy/banned_count")

        with Clique(2, config_patch=patch) as clique:
            jobs = list(clique.op.get_running_jobs())
            assert len(jobs) == 2

            clique.op.suspend()
            print_debug("Aborting job", jobs[0])
            abort_job(jobs[0])
            wait(lambda: len(clique.op.get_running_jobs()) == 1)
            update_op_parameters(clique.op.id, parameters=get_scheduling_options(user_slots=1))
            clique.op.resume()

            for instance in clique.get_active_instances():
                if str(instance) == jobs[0]:
                    continue
                else:
                    assert clique.make_direct_query(instance, "select 1") == [{"1": 1}]

            proxy_responses = []
            for i in range(50):
                print_debug("Iteration:", i)
                proxy_responses += [clique.make_query_via_proxy("select 1", full_response=True)]
                assert proxy_responses[i].status_code == 200
                assert proxy_responses[i].json()["data"] == proxy_responses[i - 1].json()["data"]
                time.sleep(0.05)
                if banned_count.get_delta(verbose=True) == 1:
                    break

            assert proxy_responses[0].json()["data"] == [{"1": 1}]
            assert clique.get_active_instance_count() == 2

        assert cache_missed_count.get_delta(verbose=True) == 1
        assert force_update_count.get_delta(verbose=True) == 0
        assert banned_count.get_delta(verbose=True) == 1

    @authors("ivanzhukov", "dakovalkov")
    def test_ban_stopped_instance_in_proxy(self):
        patch = {
            "graceful_interruption_delay": 100000,
        }

        cache_missed_count = self._get_proxy_metric("clickhouse_proxy/discovery_cache/missed_count")
        force_update_count = self._get_proxy_metric("clickhouse_proxy/force_update_count")
        banned_count = self._get_proxy_metric("clickhouse_proxy/banned_count")

        with Clique(2, config_patch=patch) as clique:
            # Add clique into the cache.
            proxy_responses = []
            proxy_responses += [clique.make_query_via_proxy("select 1", full_response=True)]

            instances = clique.get_active_instances()
            assert len(instances) == 2

            clique.resize(1)

            alive_instances = clique.get_active_instances()
            assert set(map(str, alive_instances)).issubset(set(map(str, instances)))

            # We want instances[0] be dead and instances[1] be alive.
            if str(alive_instances[0]) == str(instances[0]):
                instances[0], instances[1] = instances[1], instances[0]

            with raises_yt_error(code=InstanceUnavailableCode):
                clique.make_direct_query(instances[0], "select 1")
            assert clique.make_direct_query(instances[1], "select 1") == [{"1": 1}]

            for i in range(50):
                print_debug("Iteration:", i)
                proxy_responses += [clique.make_query_via_proxy("select 1", full_response=True)]
                assert proxy_responses[i + 1].status_code == 200
                assert proxy_responses[i].json()["data"] == proxy_responses[i + 1].json()["data"]
                time.sleep(0.05)
                if banned_count.get_delta(verbose=True) == 1:
                    break

            assert proxy_responses[0].json()["data"] == [{"1": 1}]
            assert clique.get_active_instance_count() == 1

        assert cache_missed_count.get_delta(verbose=True) == 1
        assert force_update_count.get_delta(verbose=True) == 0
        assert banned_count.get_delta(verbose=True) == 1

    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.skipif(True, reason="whatever")
    def test_clique_availability(self):
        create("table", f"{self.tmp_path}/table", attributes={"schema": [{"name": "i", "type": "int64"}]})
        write_table(f"{self.tmp_path}/table", [{"i": 0}, {"i": 1}, {"i": 2}, {"i": 3}])
        patch = {
            "graceful_interruption_delay": 600,
        }

        cache_missed_counter = self._get_proxy_metric("clickhouse_proxy/discovery_cache/missed_count")
        force_update_counter = self._get_proxy_metric("clickhouse_proxy/force_update_count")
        banned_count = self._get_proxy_metric("clickhouse_proxy/banned_count")

        with Clique(2, max_failed_job_count=2, config_patch=patch) as clique:
            running = True

            def pinger():
                while running:
                    full_response = clique.make_query_via_proxy(f'select * from "{self.tmp_path}/table"', full_response=True)
                    print_debug(full_response)
                    print_debug(full_response.json())
                    assert full_response.status_code == 200
                    response = sorted(full_response.json()["data"], key=lambda row: row["i"])
                    assert response == [{"i": 0}, {"i": 1}, {"i": 2}, {"i": 3}]
                    time.sleep(0.1)

            ping_thread = threading.Thread(target=pinger)
            ping_thread.start()
            time.sleep(1)

            instances = clique.get_active_instances()
            assert len(instances) == 2

            update_op_parameters(clique.op.id, parameters=get_scheduling_options(user_slots=1))

            self._signal_instance(instances[0].attributes["pid"], signal.SIGINT)

            wait(lambda: clique.get_active_instance_count() == 1, iter=10)
            clique.resize(2)

            new_instances = clique.get_active_instances()
            assert len(new_instances) == 2
            assert new_instances != instances

            assert ping_thread.is_alive()
            running = False
            ping_thread.join()

        assert cache_missed_counter.get_delta(verbose=True) == 1
        assert force_update_counter.get_delta(verbose=True) == 1
        assert banned_count.get_delta(verbose=True) == 1

    @authors("ivanzhukov", "max42", "barykinni")
    def test_database_specification(self):
        sync_create_cells(1)
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        with Clique(1, alias="*alias") as clique:
            assert clique.make_query_via_proxy("select 1 as a", alias="*alias")[0] == {"a": 1}
            assert clique.make_query_via_proxy("select 1 as a", alias="alias")[0] == {"a": 1}

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1 as a", alias=clique.op.id)[0]

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1 as a", alias="*alia")

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1 as a", alias="*")

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1 as a", alias="**")

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1 as a", alias="")

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1 as a", alias="1-2-3-4")

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1 as a", alias="1-2-3-x")

            clique.op.suspend()

            wait(lambda: get(clique.op.get_path() + "/@suspended"))
            time.sleep(1)

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1 as a", alias="*alias")

            clique.op.resume()

            wait(lambda: not get(clique.op.get_path() + "/@suspended"))
            time.sleep(1)

        wait(lambda: clique.get_active_instance_count() == 0)

        time.sleep(1)

        with raises_yt_error(code=QueryFailedError):
            assert clique.make_query_via_proxy("select 1 as a", alias="*alias")[0] == {"a": 1}

    @authors("ivanzhukov", "dakovalkov")
    def test_expect_100_continue(self):
        headers = {"Expect": "100-continue"}
        with Clique(1) as clique:
            assert clique.make_query_via_proxy("select 1 as a", headers=headers)[0] == {"a": 1}

    @authors("ivanzhukov", "max42", "coteeq")
    def test_operation_acl_validation(self):
        sync_create_cells(1)
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        create_user("u1")
        create_user("u2")
        create_user("u3")
        create_group("g")
        add_member("u1", "g")
        add_member("u2", "g")

        allow_g = {"subjects": ["g"], "action": "allow", "permissions": ["use"]}
        deny_u2 = {"subjects": ["u2"], "action": "deny", "permissions": ["use"]}

        with Clique(1, alias="alias") as clique:
            def has_access(user):
                try:
                    return clique.make_query_via_proxy("select 1 as a", user=user) == [{"a": 1}]
                except YtError as error:
                    if error.contains_code(901):
                        return False
                    raise

            yt_set("//sys/access_control_object_namespaces/chyt/alias/principal/@acl", [allow_g, deny_u2])
            for user in ("u1", "root"):
                assert clique.make_query_via_proxy("select 1 as a", user=user)[0] == {"a": 1}
            for user in ("u2", "u3"):
                with raises_yt_error(code=901):  # AuthorizationError
                    assert clique.make_query_via_proxy("select 1 as a", user=user)

            yt_set("//sys/access_control_object_namespaces/chyt/alias/principal/@acl", [allow_g])
            wait(lambda: has_access("u2"))

            for user in ("u1", "u2", "root"):
                assert clique.make_query_via_proxy("select 1 as a", user=user)[0] == {"a": 1}
            for user in ("u3",):
                with raises_yt_error(code=901):  # AuthorizationError
                    assert clique.make_query_via_proxy("select 1 as a", user=user)

            yt_set("//sys/access_control_object_namespaces/chyt/alias/principal/@acl", [])
            wait(lambda: all(not has_access(user) for user in ("u1", "u2", "u3")))

            for user in ("root",):
                assert clique.make_query_via_proxy("select 1 as a", user=user)[0] == {"a": 1}
            for user in ("u1", "u2", "u3"):
                with raises_yt_error(code=901):  # AuthorizationError
                    assert clique.make_query_via_proxy("select 1 as a", user=user)

    @authors("ivanzhukov", "gudqeit")
    def test_clique_works_without_scheduler(self):
        patch = {
            "yt": {
                "discovery": {
                    "version": 2
                }
            }
        }
        create_user("u1")

        with Clique(1, config_patch=patch) as clique:
            acl = [make_ace("allow", "u1", "use")]
            yt_set(f"//sys/access_control_object_namespaces/chyt/{clique.alias}/principal/@acl", acl)
            # TODO(gudqeit): this attribute should become unused and must be removed after we stop supporting discovery v1 in HTTP proxy.
            yt_set(
                f"//sys/strawberry/chyt/{clique.alias}/@strawberry_persistent_state",
                {
                    "yt_operation_id": clique.op.id,
                    "yt_operation_state": "running",
                }
            )
            time.sleep(1)
            with Restarter(self.Env, SCHEDULERS_SERVICE):
                assert clique.make_query_via_proxy("select 1 as a", user="u1") == [{"a": 1}]

            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1", user="u2")

            # Before exiting clique, wait for the operation to complete revive and materializing processes
            # caused by restarting the scheduler to tear down the test properly.
            clique.op.wait_for_job_revival_finished()
            wait(lambda: clique.op.get_state() == "running")

    @authors("ivanzhukov", "barykinni")
    def test_legacy_endpoint(self):
        alias = "alias"

        with Clique(1, alias=alias) as clique:
            assert clique.make_query_via_proxy("SELECT 1 AS a", endpoint="/query") == [{"a": 1}]
            assert clique.make_query_via_proxy("SELECT 1 AS a", endpoint="/query", https_proxy=True) == [{"a": 1}]

            assert clique.make_query_via_proxy("SELECT 1 AS a", settings={"database": alias}, endpoint="/query", autofill_clique_alias=False) == [{"a": 1}]
            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("SELECT 1 AS a", settings={"database": "abracadabra"}, endpoint="/query", autofill_clique_alias=False)

            # Alias-parameter dominates database-parameter.
            assert clique.make_query_via_proxy("SELECT 1 AS a", settings={"database": "abracadabra"}, endpoint="/query", alias=alias) == [{"a": 1}]

    @authors("ivanzhukov", "barykinni")
    def test_chyt_proxy(self):
        with Clique(1) as clique:
            assert clique.make_query_via_proxy("SELECT 1 AS a", endpoint="/", chyt_proxy=True) == [{"a": 1}]
            assert clique.make_query_via_proxy("SELECT 1 AS a", endpoint="/", chyt_proxy=True, https_proxy=True) == [{"a": 1}]

    @authors("ivanzhukov", "gudqeit")
    def test_http_proxy_banned_username(self):
        patch = {
            "yt": {
                "user_name_blacklist": "banned_user"
            }
        }
        create_user("banned_user")
        with Clique(1, alias="alias", config_patch=patch) as clique:
            access_control_entry = {"subjects": ["banned_user"], "action": "allow", "permissions": ["use"]}
            yt_set("//sys/access_control_object_namespaces/chyt/alias/principal/@acl", [access_control_entry])
            response = clique.make_query_via_proxy('select 1', full_response=True, user="banned_user")
            assert response.status_code == 403
            assert "X-ClickHouse-Server-Display-Name" in response.headers

    @authors("ivanzhukov", "barykinni")
    def test_http_proxy_authorization_via_x_click_house_key_header(self):
        username = "simple-dimple"
        create_user(username)

        with Clique(1) as clique:
            allowance = {"subjects": [username], "action": "allow", "permissions": ["use"]}
            yt_set(f"//sys/access_control_object_namespaces/chyt/{clique.alias}/principal/@acl", [allowance])
            # We expect token to be used as a username.

            correct_auth_response = clique.make_query_via_proxy(
                "select currentUser()", headers={"x-ClickHouse-Key": username})

            assert correct_auth_response == [{"currentUser()": username}]

            invalid_key = "mismatched"
            with raises_yt_error(code=900):  # user "mismatched" doesn't exist
                clique.make_query_via_proxy("select currentUser()", headers={"x-ClickHouse-Key": invalid_key})

    @authors("ivanzhukov", "barykinni")
    def test_same_instance_for_the_same_session_id(self):
        session_id = _generate_session_id()

        with Clique(2) as clique:
            NUM_REQUESTS = 10

            picked_instances = [_job_id_of_instance_picked_for_the_query(clique, session_id=session_id)
                                for _ in range(NUM_REQUESTS)]

            assert len(set(picked_instances)) == 1, "when session_id is provided, proxy must pick same instance every time"

    @authors("ivanzhukov", "barykinni")
    def test_job_cookie_dominates_session_id(self):
        with Clique(2, alias="*alias") as clique:
            NUM_REQUESTS = 10
            origin_job_cookie = _job_cookie_of_instance_picked_for_the_query(clique)

            for session_id in map(str, range(NUM_REQUESTS)):
                current_job_cookie = _job_cookie_of_instance_picked_for_the_query(
                    clique, alias=f"alias@{origin_job_cookie}", session_id=session_id)

                assert current_job_cookie == origin_job_cookie, "when job-cookie is provided, proxy must pick exact instance regardless of session-id"

    @authors("ivanzhukov", "barykinni")
    def test_sticky_cookie_uniform_distribution(self):
        """
        If sessions are being uniformly distributed among 3 instances
        then almost certainly it would take no more than 60 sessions
        to pick every instance at least once

        (Probability of not picking some instance in 60 sessions is less than 1e-10)

        However in most cases it will take signifficantly less amount of sessions to fulfill an expectation
        """
        NUM_INSTANCES = 3
        MAX_NUM_SESSIONS = 60

        with Clique(NUM_INSTANCES) as clique:
            picked_instances = set()
            for session_id in map(str, range(MAX_NUM_SESSIONS)):
                hit_instance = _job_id_of_instance_picked_for_the_query(clique, session_id=session_id)
                picked_instances.add(hit_instance)

                if len(picked_instances) == NUM_INSTANCES:
                    return

            assert False, "sessions must be distributed uniformly among instances"

    @authors("ivanzhukov", "barykinni")
    def test_rotation_after_instance_fault(self):
        NUM_INSTANCES = 3
        NUM_SESSIONS = 12
        SESSION_IDS = list(map(str, range(NUM_SESSIONS)))

        def get_distribution(clique):
            return {session_id: _job_cookie_of_instance_picked_for_the_query(clique, session_id=session_id)
                    for session_id in SESSION_IDS}

        with Clique(NUM_INSTANCES) as clique:
            initial_distribution = get_distribution(clique)

            clique.resize(NUM_INSTANCES - 1)

            update_distribution = get_distribution(clique)

            rotations = [initial_distribution[session_id]
                         for session_id in SESSION_IDS
                         if initial_distribution[session_id] != update_distribution[session_id]]  # instance changed

            assert len(set(rotations)) <= 1, "only sessions attached to the killed instance should rotate"

    @authors("ivanzhukov", "barykinni")
    def test_query_in_url(self):
        with Clique(1) as clique:
            assert clique.make_query_via_proxy("", settings={"query": "SELECT 1 AS a"}) == [{"a": 1}]

    @authors("ivanzhukov", "barykinni")
    def test_different_ways_to_pass_alias(self):
        alias = "alias"

        with Clique(1, alias=alias) as clique:
            # Shortcut.
            def make_query_via_proxy(*args, **kwargs):
                """in this test we make only modern queries (/chyt-endpoint) and we set clique-alias manually"""
                return clique.make_query_via_proxy(*args, endpoint="/chyt", autofill_clique_alias=False, **kwargs)

            # Pass alias in X-clickHouse-User.
            assert make_query_via_proxy("SELECT 1 AS a", headers={"X-ClickHouse-User": alias}) == [{"a": 1}]

            # Pass alias in 'user' url param.
            assert make_query_via_proxy("SELECT 1 AS a", settings={"user": alias}) == [{"a": 1}]

            # Pass alias in 'Authorization: Basic'.
            # Actual user will be populated from token (i.e. 'root').
            assert make_query_via_proxy("SELECT 1 AS a", auth=HTTPBasicAuth(alias, "root")) == [{"a": 1}]

            # Passing alias in 'database'-param is not supported in new version.
            with raises_yt_error(code=QueryFailedError):
                make_query_via_proxy("SELECT 1 AS a", settings={"database": alias})

            # 'chyt.clique_alias' dominates other clique-alias-headers.
            assert make_query_via_proxy("SELECT 1 AS a", alias=alias, settings={"user": "abracadabra"}) == [{"a": 1}]

            with raises_yt_error(code=QueryFailedError):
                # Swapped 'alias' and 'user'-param.
                make_query_via_proxy("SELECT 1 AS a", alias="abracadabra", settings={"user": alias})

            # Job cookie still works.
            assert make_query_via_proxy("SELECT 1 AS a", settings={"user": alias + "@0"}) == [{"a": 1}]

    @authors("ivanzhukov", "barykinni")
    def test_http_method_forward(self):
        with Clique(1) as clique:
            def get_setting_readonly(method, endpoint, token="") -> int:
                return clique.make_query_via_proxy("SELECT getSetting('readonly') AS a", method=method, endpoint=endpoint, headers={"x-ClickHouse-Key": token})[0]["a"]

            assert get_setting_readonly("POST", "/chyt") == 0
            assert get_setting_readonly("GET", "/chyt") != 0

            assert get_setting_readonly("POST", "/query") == 0

            # In the proxy's legacy endpoint GET transforms into POST.
            # Moreover in the legacy version GET-method is not allowed unless token is provided.

            # Either user will be populated with |token| or user will be empty
            # (depends on |populate_user_from_token|)
            # in both cases user is 'root'.
            assert get_setting_readonly("GET", "/query", token="root") == 0

    @authors("ivanzhukov", "barykinni")
    def test_sticky_group_pick_consistency(self):
        patch = {
            "yt": {
                "query_sticky_group_size": 1,
            }
        }

        NUM_REQUESTS = 5

        with Clique(2, config_patch=patch) as clique:
            for query_in_url in [False, True]:
                query_seed = _generate_string()

                picked_instances = [_job_id_of_instance_picked_for_the_query(clique, query_in_url=query_in_url, seed=query_seed)
                                    for _ in range(NUM_REQUESTS)]

                assert len(set(picked_instances)) == 1, "must pick same instance for the same query when QueryStickyGroupSize=1"

    @authors("ivanzhukov", "barykinni")
    def test_sticky_group_size_correctness(self):
        """
        When doing same queries
        proxy must coinflip between two instances
        and must not consider the last one.
        """

        patch = {
            "yt": {
                "query_sticky_group_size": 2,
            }
        }

        NUM_REQUESTS = 25  # (1/2)**25 ~ 3e-8

        with Clique(3, config_patch=patch) as clique:
            query_seed = _generate_string()

            picked_instances = [_job_id_of_instance_picked_for_the_query(clique, seed=query_seed)
                                for _ in range(NUM_REQUESTS)]

            assert len(set(picked_instances)) == 2, "QueryStickyGroupSize=2, therefore must pick exactly two instances"

    @authors("ivanzhukov", "barykinni")
    def test_session_id_dominates_sticky_group(self):
        patch = {
            "yt": {
                "query_sticky_group_size": 1,
            }
        }

        NUM_REQUESTS = 25  # (1/2)**25 ~ 3e-8

        with Clique(2, config_patch=patch) as clique:
            query_seed = _generate_string()

            # Same query but different session-ids.
            picked_instances = [_job_id_of_instance_picked_for_the_query(clique, session_id=_generate_session_id(), seed=query_seed)
                                for _ in range(NUM_REQUESTS)]

            assert len(set(picked_instances)) == 2, "Session mechanics are higher priority than sticky-group"

    @authors("ivanzhukov", "barykinni")
    def test_sticky_group_uniform_distribution(self):
        """
        Every instance can be picked using sticky-group technology.
        (similar to test_sticky_cookie_uniform_distribution,
        take a look at this test for more details)
        """
        patch = {
            "yt": {
                "query_sticky_group_size": 1,
            }
        }

        NUM_INSTANCES = 2
        MAX_NUM_QUERIES = 25

        with Clique(NUM_INSTANCES, config_patch=patch) as clique:
            picked_instances = set()
            for _ in range(MAX_NUM_QUERIES):
                hit_instance = _job_id_of_instance_picked_for_the_query(clique, seed=_generate_string())

                picked_instances.add(hit_instance)

                if len(picked_instances) == NUM_INSTANCES:
                    return

            assert False, "queries must be distributed uniformly among instances"

    @authors("ivanzhukov", "barykinni")
    def test_sticky_group_size_in_url_dominates_config(self):
        patch = {
            "yt": {
                "query_sticky_group_size": 2,
            }
        }

        NUM_REQUESTS = 6

        with Clique(2, config_patch=patch) as clique:
            query_seed = _generate_string()

            # Sticky group size is 2 in the config and 1 in the URL-parameter.
            picked_instances = [_job_id_of_instance_picked_for_the_query(clique, seed=query_seed, settings={"chyt.query_sticky_group_size": "1"})
                                for _ in range(NUM_REQUESTS)]

            assert len(set(picked_instances)) == 1, "QueryStickyGroupSize must be populated with value from URL parameter when specified"

    @authors("ivanzhukov", "barykinni")
    def test_sticky_group_size_bad_value(self):
        patch = {
            "yt": {
                "query_sticky_group_size": 0,  # Doesn't make any sense!
            }
        }

        with Clique(1, config_patch=patch) as clique:
            with raises_yt_error("Sticky group size should be positive"):
                clique.make_query_via_proxy("SELECT 1")

    @authors("ivanzhukov", "barykinni")
    def test_sticky_group_corner_cases(self):
        with Clique(1) as clique:
            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("SELECT 1", settings={"chyt.query_sticky_group_size": "abracadabra"})

            # QueryStickyGroupSize is greater than a number of instances but that's ok.
            assert clique.make_query_via_proxy("SELECT 1 AS a", settings={"chyt.query_sticky_group_size": "2"}) == [{"a": 1}]

    @authors("ivanzhukov", "barykinni")
    def test_passing_database_parameter(self):
        create("table", f"{self.tmp_path}/my_table", attributes={"schema": [{"name": "a", "type": "string"}]})

        with Clique(1, config_patch={"yt": {"database_directories": {"my_db": self.tmp_path}}}) as clique:
            clique.make_query_via_proxy("INSERT INTO my_table VALUES ('aboba')", settings={"database": "my_db"})
            assert clique.make_query_via_proxy("SELECT a FROM my_table", settings={"database": "my_db"}) == [{"a": "aboba"}]


class TestClickHouseProxyStructuredLog(ClickHouseTestBase):
    DELTA_HTTP_PROXY_CONFIG = {
        "clickhouse": {
            "operation_cache": {
                "refresh_time": 100,
                "expire_after_successful_update_time": 100,
            },
            "permission_cache": {
                "refresh_time": 100,
                "expire_after_failed_update_time": 100,
            },
        },
    }

    def setup_method(self, method):
        super(TestClickHouseProxyStructuredLog, self).setup_method(method)

        proxy_orchid = "//sys/http_proxies/" + ls("//sys/http_proxies")[0] + "/orchid"
        self.proxy_address = get(proxy_orchid + "/@remote_addresses/default")

        self.proxy_log_file = self.path_to_run + "/logs/http-proxy-0.chyt.yson.log"

    @classmethod
    def modify_http_proxy_config(cls, config, cluster_index, multidaemon_config, proxy_index):
        config["logging"]["rules"].append(
            {
                "min_level": "info",
                "writers": ["chyt"],
                "include_categories": ["ClickHouseProxyStructured", "Barrier"],
                "message_format": "structured",
            }
        )
        config["logging"]["writers"]["chyt"] = {
            "type": "file",
            "file_name": os.path.join(cls.path_to_run, f"logs/http-proxy-{proxy_index}.chyt.yson.log"),
            "format": "yson",
        }

    @authors("ivanzhukov", "dakovalkov")
    def test_structured_log(self):

        headers = {
            "x-ReQuEsT-Id": "1234-request-id-4321",
            "X-Yql-OpErAtIOn-Id": "abcd-1234-yql",
            "X-DataLens-Real-User": "dakovalkov",
        }

        with Clique(1) as clique:

            from_barrier = write_log_barrier(self.proxy_address)

            clique.make_query_via_proxy("select 1", headers=headers)
            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("invalid query")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query_via_proxy("select 1", alias='*invalid_database')

            to_barrier = write_log_barrier(self.proxy_address)

            log_entries = read_structured_log(self.proxy_log_file, from_barrier=from_barrier, to_barrier=to_barrier)
            print_debug(log_entries)
            assert len(log_entries) == 3

            def check_log_entry(actual, expected):
                for column, expected_value in expected.items():
                    assert column in actual and actual[column] == expected_value

            check_log_entry(log_entries[0], {
                "authenticated_user": "root",
                "http_method": "post",
                "clique_id": clique.op.id,
                "http_code": 200,
                "datalens_real_user": "dakovalkov",
                "x_request_id": "1234-request-id-4321",
                "yql_operation_id": "abcd-1234-yql",
            })

            check_log_entry(log_entries[1], {
                "authenticated_user": "root",
                "http_method": "post",
                "clique_id": clique.op.id,
                "http_code": 400,
                # query failed, but there were no errors on proxy side, so error_code is None.
            })

            check_log_entry(log_entries[2], {
                "authenticated_user": "root",
                "http_method": "post",
                "clique_alias": "invalid_database",  # alias is expected not to have an asterisk
                "http_code": 400,
                "error_code": 1,
            })


@enable_sequoia
class TestClickHouseHttpProxySequoia(TestClickHouseHttpProxy):
    pass


@enable_sequoia
class TestClickHouseProxyStructuredLogSequoia(TestClickHouseProxyStructuredLog):
    pass
