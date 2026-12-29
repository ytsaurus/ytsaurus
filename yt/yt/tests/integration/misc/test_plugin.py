from yt_env_setup import YTEnvSetup, Restarter, MASTERS_SERVICE

from yt_commands import (
    abort_all_user_transactions, abort_transaction, authors, build_master_snapshots, commit_transaction,
    copy, create, create_user, execute_command, exists, generate_uuid, get, get_driver,
    get_active_primary_master_follower_address, get_active_primary_master_leader_address,
    is_active_primary_master_leader, link, lock, ls, make_ace, move, multiset_attributes,
    raises_yt_error, remove, set, start_transaction, switch_leader, wait,
)
from yt_helpers import profiler_factory

from yt.environment import YTServerComponentBase
from yt.common import YtResponseError
import yt.packages.requests as requests
import yt.yson as yson

import pytest
import yatest.common

from io import BytesIO
from threading import Event
from typing import Iterator

import json
import os


PLUGIN_CONFIG = "//sys/@config/plugin_manager"
PLUGIN_TYPES = PLUGIN_CONFIG + "/registered_plugin_types"
NOT_ACTIVE = "Plugin node is (being created|not active)"
BEING_CLONED = "Plugin node is the source of a pending copy or move"
NOT_REACHABLE = "Plugin node is not reachable"


class PluginComponent(YTServerComponentBase):
    LOWERCASE_NAME = "test_plugin"
    DASHED_NAME = "test-plugin"
    PLURAL_HUMAN_READABLE_NAME = "test plugins"
    FAIL_FIRST_EVENTS = False

    def get_default_config(self, instance_index: int) -> dict:
        """Configure lost acknowledgments for lifecycle tests."""
        return {
            "fail_first_create": self.FAIL_FIRST_EVENTS,
            "fail_first_remove": self.FAIL_FIRST_EVENTS,
            "fail_first_copy": self.FAIL_FIRST_EVENTS,
            "fail_first_move": self.FAIL_FIRST_EVENTS,
        }

    def wait_for_readiness(self, address: str) -> None:
        """Wait for both content routing and create acknowledgment."""
        path = "//tmp/test_plugin_readiness"
        create("plugin", path, attributes={"plugin_type": "test_plugin", "timeout": 1000})
        try:
            wait(lambda: get(path + "/service/name") == "test_plugin", ignore_exceptions=True)
            wait(lambda: get(path + "/@state") == "active")
        finally:
            remove(path, force=True)


class PluginTestBase(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_MASTERS = 1
    NUM_NODES = 0
    FAIL_FIRST_PLUGIN_EVENTS = False
    DELTA_DYNAMIC_MASTER_CONFIG = {
        "plugin_manager": {"allow_create_plugins": True},
    }

    @pytest.fixture(autouse=True)
    def plugin(self) -> Iterator[PluginComponent]:
        """Keep the plugin server running until all removal events drain."""
        self.plugin_component = PluginComponent()
        self.plugin_component.FAIL_FIRST_EVENTS = self.FAIL_FIRST_PLUGIN_EVENTS
        self.plugin_component.PATH = os.path.dirname(yatest.common.binary_path(
            "yt/yt/tests/integration/test_plugin_server/ytserver-test-plugin"))
        self.plugin_component.prepare(self.Env, {"count": 1})
        try:
            self.plugin_component.run()
            self._register_plugin_type()
            self.plugin_component.wait()
            self._wait_for_empty_queues()
            yield self.plugin_component
        finally:
            try:
                # Restore endpoints without unregistering types that still own nodes.
                for plugin_type in get(PLUGIN_TYPES, default={}):
                    self._register_plugin_type(plugin_type=plugin_type)
                self._enable_delivery(True)
                abort_all_user_transactions()
                # Pending copies/moves must release their sources before cleanup.
                self._wait_for_empty_queues()
                for name in ls("//tmp"):
                    remove("//tmp/" + name, recursive=True, force=True)
                self._wait_for_empty_queues()
                # The next config reset may unregister types only after node destruction.
                wait(lambda: not get(self._manager_path() + "/plugin_counts"))
            finally:
                self.plugin_component.stop()

    def _register_plugin_type(self, remote_address=None, plugin_type="test_plugin"):
        address = self.plugin_component.addresses[0] if remote_address is None else remote_address
        types = get(PLUGIN_TYPES, default={})
        types[plugin_type] = {"remote_address": address}
        set(PLUGIN_TYPES, types)
        return address

    def _create_plugin(self, path, wait_active=True, **attributes):
        node_id = create("plugin", path, attributes={"plugin_type": "test_plugin", **attributes})
        if wait_active:
            self._wait_active(path)
        return node_id

    def _wait_active(self, *paths):
        wait(lambda: all(get(path + "/@state") == "active" for path in paths))

    def _enable_delivery(self, enabled):
        set(PLUGIN_CONFIG + "/enable_event_delivery", enabled)

    def _manager_path(self):
        master = get_active_primary_master_leader_address(self)
        return f"//sys/primary_masters/{master}/orchid/plugin_manager"

    def _events(self):
        return get(self._manager_path() + "/events")

    def _wait_for_empty_queues(self):
        master_dirs = ["//sys/primary_masters"] + [
            "//sys/secondary_masters/" + tag for tag in ls("//sys/secondary_masters")
        ]
        paths = [f"{directory}/{master}/orchid/plugin_manager/pending_event_count"
                 for directory in master_dirs for master in ls(directory)]
        wait(lambda: all(get(path) == 0 for path in paths))

    def _switch_leader(self):
        leader = get_active_primary_master_follower_address(self)
        switch_leader(get("//sys/@cell_id"), leader)
        wait(lambda: is_active_primary_master_leader(leader))

    def _check_ongoing_event(self, path):
        node_id = get(path + "/@id")
        events = [event for event in self._events()
                  if node_id in (event["node_id"], event.get("source_node_id"))]
        assert len(events) <= 1
        expected = events[0]["sequence_number"] if events else yson.YsonEntity()
        assert get(path + "/@ongoing_event_id") == expected


@authors("aleksandra-zh")
class TestPlugin(PluginTestBase):
    def test_builtin_attributes(self):
        node_id = self._create_plugin("//tmp/p", description="custom")
        attributes = get("//tmp/p/@")
        expected = {
            "type": "plugin", "id": node_id, "plugin_id": node_id, "plugin_type": "test_plugin",
            "state": "active", "ongoing_event_id": yson.YsonEntity(), "description": "custom",
        }
        assert {name: attributes[name] for name in expected} == expected
        assert "plugin_type" not in attributes["user_attribute_keys"]
        assert get("//tmp/p&") == yson.YsonEntity()

        for name, value in [("plugin_id", "1-2-3-4"), ("plugin_type", "other"),
                            ("state", "being_created"), ("ongoing_event_id", 0)]:
            with raises_yt_error():
                set("//tmp/p/@" + name, value)
            with raises_yt_error():
                remove("//tmp/p/@" + name)
        with raises_yt_error():
            self._create_plugin("//tmp/invalid", plugin_id=node_id)
        assert not exists("//tmp/invalid&")

    def test_creation_and_config_validation(self):
        address = self.plugin_component.addresses[0]
        for attributes in [{}, {"remote_addresses": {"default": address}},
                           {"plugin_type": "unknown"}, {"plugin_type": ""}, {"plugin_type": 42}]:
            with raises_yt_error():
                create("plugin", "//tmp/invalid", attributes=attributes)
            assert not exists("//tmp/invalid&")

        invalid_addresses = ["", 42, [], {"cluster": "sas"}, {"endpoint_set_id": "test-plugin"},
                             {"cluster": "sas", "endpoint_set_id": ""},
                             {"cluster": "", "endpoint_set_id": "test-plugin"}]
        for config in [{}, yson.YsonEntity()] + [{"remote_address": value} for value in invalid_addresses]:
            with raises_yt_error():
                set(PLUGIN_TYPES + "/test_plugin", config)
            assert get(PLUGIN_TYPES + "/test_plugin/remote_address") == address

        # Omitting the opt-in flag must restore the production default.
        remove(PLUGIN_CONFIG + "/allow_create_plugins")
        with raises_yt_error("Plugin creation is disabled"):
            self._create_plugin("//tmp/disabled")
        assert not exists("//tmp/disabled&")
        set(PLUGIN_CONFIG + "/allow_create_plugins", True)
        self._create_plugin("//tmp/p")
        assert get("//tmp/p/service/name") == "test_plugin"

    def test_endpoints_and_overrides(self):
        address = self.plugin_component.addresses[0]
        self._create_plugin("//tmp/p", timeout=500, remote_address="127.0.0.1:1",
                            remote_addresses={"default": "127.0.0.1:1"})
        assert get("//tmp/p/service/name") == "test_plugin"
        set("//tmp/p/@remote_addresses", ["127.0.0.1:1"])
        assert get("//tmp/p/service/name") == "test_plugin"
        self._create_plugin("//tmp/override", remote_address_override=address)
        assert "remote_address_override" not in get("//tmp/override/@user_attribute_keys")
        assert get("//tmp/override/@")["remote_address_override"] == address

        self._register_plugin_type("127.0.0.1:1")
        assert get("//tmp/override/service/name") == "test_plugin"
        # Parent reads and local attributes do not contact an unavailable endpoint.
        assert "p" in ls("//tmp")
        assert get("//tmp")["p"] == yson.YsonEntity()
        assert get("//tmp", attributes=["type"])["p"].attributes["type"] == "plugin"
        assert get("//tmp/p/@plugin_type") == "test_plugin"
        for path in ["//tmp/p", "//tmp/p/missing"]:
            for command in [get, ls, exists]:
                with raises_yt_error():
                    command(path)
        set("//tmp/p/@remote_address_override", address)
        assert get("//tmp/p/service/name") == "test_plugin"
        remove("//tmp/p/@remote_address_override")
        assert not exists("//tmp/p/@remote_address_override")
        with raises_yt_error():
            get("//tmp/p/service/name")
        self._register_plugin_type()
        assert get("//tmp/p/service/name") == "test_plugin"

        for override in ["", 42, [], yson.YsonEntity(), {"cluster": "sas"}]:
            with raises_yt_error("remote_address_override"):
                self._create_plugin("//tmp/invalid", remote_address_override=override)
            assert not exists("//tmp/invalid&")
            with raises_yt_error("remote_address_override"):
                set("//tmp/override/@remote_address_override", override)
            assert get("//tmp/override/@remote_address_override") == address
            assert get("//tmp/override/service/name") == "test_plugin"

        # Validate both discovery formats without requiring an external discovery service.
        for index, endpoint_set in enumerate([
            {"cluster": "sas", "endpoint_set_id": "test-plugin"},
            {"clusters": ["sas", "vla"], "endpoint_set_id": "test-plugin"},
        ]):
            self._enable_delivery(False)
            path = f"//tmp/discovery{index}"
            try:
                self._register_plugin_type(endpoint_set)
                self._create_plugin(path, wait_active=False)
                assert get(PLUGIN_TYPES + "/test_plugin/remote_address") == endpoint_set
                assert get(path + "/@plugin_type") == "test_plugin"
                self._create_plugin(path + "_override", wait_active=False, remote_address_override=endpoint_set)
                assert get(path + "_override/@remote_address_override") == endpoint_set
            finally:
                self._register_plugin_type()
                remove(path + "_override/@remote_address_override", force=True)
                self._enable_delivery(True)
            self._wait_active(path, path + "_override")
        remove("//tmp/override/@remote_address_override")
        assert get("//tmp/override/service/name") == "test_plugin"

    def test_plugin_restart(self):
        node_id = self._create_plugin("//tmp/p", timeout=500)
        self.plugin_component.stop()
        try:
            assert get("//tmp/p/@id") == node_id
            with raises_yt_error():
                get("//tmp/p/service/name")
        finally:
            self.plugin_component.run()
            self.plugin_component.wait()
        assert get("//tmp/p/@id") == node_id
        assert get("//tmp/p/service/name") == "test_plugin"

    def test_identity_and_metadata_survive_cloning_and_snapshot(self):
        create("map_node", "//tmp/source")
        original_ids = [self._create_plugin(f"//tmp/source/p{i}", description="custom") for i in range(2)]
        copy("//tmp/source", "//tmp/copy")
        copied_ids = [get(f"//tmp/copy/p{i}/@plugin_id") for i in range(2)]
        # One subtree-copy mutation must allocate a distinct ID for each plugin.
        assert len({*original_ids, *copied_ids}) == 4
        self._wait_active("//tmp/copy/p0", "//tmp/copy/p1")
        move("//tmp/copy", "//tmp/moved")
        self._wait_for_empty_queues()
        moved_node_ids = [get(f"//tmp/moved/p{i}/@id") for i in range(2)]

        build_master_snapshots()
        with Restarter(self.Env, MASTERS_SERVICE):
            pass
        for root, plugin_ids in [("source", original_ids), ("moved", copied_ids)]:
            for index, plugin_id in enumerate(plugin_ids):
                path = f"//tmp/{root}/p{index}"
                assert get(path + "/@plugin_id") == get(path + "/service/plugin_id") == plugin_id
                assert get(path + "/@description") == "custom"
        assert [get(f"//tmp/moved/p{i}/@id") for i in range(2)] == moved_node_ids
        assert all(node_id != plugin_id for node_id, plugin_id in zip(moved_node_ids, copied_ids))


@authors("aleksandra-zh")
class TestPluginVerbs(PluginTestBase):
    NUM_MASTERS = 3
    NUM_CYPRESS_PROXIES = 1

    @pytest.fixture(autouse=True)
    def content_node(self, plugin: PluginComponent) -> None:
        """Create the target for content requests."""
        self.node_id = self._create_plugin("//tmp/p")

    def _writes(self):
        return [request for request in get("//tmp/p/requests") if request["method"] == "Set"]

    def test_content_and_options(self):
        tree = {
            "a": yson.to_yson_type(1, attributes={"tag": "first", "hidden": True}),
            "b": yson.to_yson_type(2, attributes={"tag": "second", "hidden": True}),
        }
        path = "//tmp/p/data/nested/tree"
        set(path, tree, recursive=True)
        set(path + "/@foo", "bar")
        set(path + "/@number", 42)
        assert get(path + "/@foo") == "bar"
        assert get(path + "/@number") == 42
        assert int(get(path + "/b")) == 2
        assert exists(path + "/a")
        assert not exists(path + "/missing")
        value = get(path, attributes=["tag"])
        assert value["a"].attributes == {"tag": "first"}
        assert value["b"].attributes == {"tag": "second"}
        assert {str(child): child.attributes for child in ls(path, attributes=["tag"])} == {
            "a": {"tag": "first"}, "b": {"tag": "second"},
        }
        get(path, max_size=1)
        ls(path, max_size=1)
        records = get("//tmp/p/requests")
        for method in ["Get", "List"]:
            assert any(record["method"] == method and record.get("limit") == 1
                       and record["path"] == "/data/nested/tree" for record in records)
        writes = self._writes()
        assert len(writes) == len(get("//tmp/p/mutations")) == 3
        assert all(record["plugin_id"] == self.node_id for record in writes)
        assert [record["path"] for record in writes] == [
            "/data/nested/tree", "/data/nested/tree/@foo", "/data/nested/tree/@number",
        ]
        set(path, {"replacement": 3}, force=True)
        assert get(path, attributes=[]) == {"replacement": 3}
        assert get(path + "/@foo") == "bar"
        assert get(path + "/@number") == 42

    def test_content_method_boundary(self):
        set("//tmp/p/data/value", 1)
        self._create_plugin("//tmp/observer")
        for command in [
            lambda: create("map_node", "//tmp/p/data/unsupported"),
            lambda: remove("//tmp/p/data/value"),
            lambda: multiset_attributes("//tmp/p/data/@", {"tag": "unsupported"}),
        ]:
            with raises_yt_error("Plugin does not support content method"):
                command()
        for command in [copy, move]:
            for destination in ["//tmp/p/data/destination", "//tmp/observer/data/destination"]:
                with raises_yt_error("Plugin does not support content method"):
                    command("//tmp/p/data/value", destination)
                assert not exists(destination)
        assert get("//tmp/p/data/value") == 1
        assert not exists("//tmp/p/data/unsupported")
        assert not exists("//tmp/p/data/@tag")
        assert len(self._writes()) == 1
        # Removing the Cypress binding uses lifecycle Remove, never content Remove.
        remove("//tmp/p")
        wait(lambda: any(event["node_id"] == self.node_id and event["verb"] == "remove"
                         for event in get("//tmp/observer/events")))
        assert all(record["method"] in ["Get", "List", "Exists", "Set"]
                   for record in get("//tmp/observer/requests"))

    def test_content_permissions_and_identity(self):
        create_user("writer")
        set("//tmp/p/@inherit_acl", False)
        set("//tmp/p/@acl", [make_ace("allow", "writer", "read")])
        assert get("//tmp/p/data", authenticated_user="writer") == {}
        with raises_yt_error("Access denied"):
            set("//tmp/p/data/value", 1, authenticated_user="writer")
        assert self._writes() == []

        set("//tmp/p/@acl", [make_ace("allow", "writer", ["read", "write"])])
        set("//tmp/p/data/value", 2, authenticated_user="writer")
        assert self._writes()[0]["user"] == "writer"
        assert any(record["method"] == "Get" and record["user"] == "writer"
                   for record in get("//tmp/p/requests"))

        address = self.plugin_component.addresses[0]
        override_path = "//tmp/p/@remote_address_override"
        set(override_path, address)
        for command in [
            lambda: set(override_path, address, authenticated_user="writer"),
            lambda: remove(override_path, authenticated_user="writer"),
            lambda: multiset_attributes("//tmp/p/@", {"remote_address_override": address}, authenticated_user="writer"),
        ]:
            with raises_yt_error("Access denied"):
                command()
        set("//tmp/p/@acl", [make_ace("allow", "writer", ["read", "write", "administer"])])
        set(override_path, address, authenticated_user="writer")
        remove(override_path, authenticated_user="writer")
        assert not exists(override_path)

    def test_creation_and_cloning_require_parent_administer(self):
        create_user("creator")
        set("//sys/schemas/plugin/@acl/end", make_ace("allow", "creator", "create"))
        permissions = ["read", "write", "remove"]
        create("map_node", "//tmp/parent", attributes={
            "inherit_acl": False, "acl": [make_ace("allow", "creator", permissions)],
        })
        existing_id = self._create_plugin("//tmp/parent/existing", inherit_acl=False, acl=[
            make_ace("allow", "creator", ["read", "remove", "administer"]),
        ])
        # Administer on the existing child does not authorize replacing it.
        for path, options in [
            ("//tmp/parent/new", {}),
            ("//tmp/parent/nested/new", {"recursive": True}),
            ("//tmp/parent/existing", {"force": True}),
        ]:
            with raises_yt_error("Access denied"):
                create("plugin", path, attributes={"plugin_type": "test_plugin"},
                       authenticated_user="creator", **options)
        assert get("//tmp/parent/existing/@id") == existing_id
        assert not exists("//tmp/parent/new&")
        assert not exists("//tmp/parent/nested")

        address = self.plugin_component.addresses[0]
        create("map_node", "//tmp/source", attributes={
            "inherit_acl": False, "acl": [make_ace("allow", "creator", permissions + ["administer"])],
        })
        create("map_node", "//tmp/source/tree")
        sources = [("direct", ""), ("tree", "/p")]
        for name, suffix in sources:
            self._create_plugin("//tmp/source/" + name + suffix, remote_address_override=address)
        for command in [copy, move]:
            for name, _ in sources:
                with raises_yt_error("Access denied"):
                    command("//tmp/source/" + name, "//tmp/parent/existing", force=True,
                            preserve_acl=False, authenticated_user="creator")
        assert get("//tmp/parent/existing/@id") == existing_id
        assert self._events() == []

        set("//tmp/parent/@acl", [make_ace("allow", "creator", permissions + ["administer"])])
        for command in [copy, move]:
            for name, suffix in sources:
                destination = "//tmp/parent/" + command.__name__ + "_" + name
                command("//tmp/source/" + name, destination, preserve_acl=False, authenticated_user="creator")
                self._wait_active(destination + suffix)
                assert get(destination + suffix + "/@remote_address_override") == address

        for name, attributes in [("plain", {}), ("override", {"remote_address_override": address})]:
            create("plugin", "//tmp/parent/" + name, attributes={"plugin_type": "test_plugin", **attributes},
                   authenticated_user="creator")
        # Replacement requires Administer on the parent, not on the old child.
        set("//tmp/parent/existing/@acl", [make_ace("allow", "creator", ["read", "remove"])])
        replacement_id = create("plugin", "//tmp/parent/existing", attributes={"plugin_type": "test_plugin"},
                                authenticated_user="creator", force=True)
        assert replacement_id != existing_id

    def test_prerequisites_are_rejected(self):
        tx = start_transaction()
        try:
            for prerequisites in [
                {"prerequisite_transaction_ids": [tx]},
                {"prerequisite_revisions": [{"path": "//tmp/p", "revision": get("//tmp/p/@revision")}]},
            ]:
                with raises_yt_error("Prerequisites are not supported by plugin content methods"):
                    set("//tmp/p/data/value", 3, **prerequisites)
        finally:
            abort_transaction(tx)
        assert self._writes() == []

        set("//tmp/p/@description", "original")
        revision = get("//tmp/p/@revision")
        with raises_yt_error("revision prerequisites are not supported for plugin nodes"):
            set("//tmp/p/@description", "changed", prerequisite_revisions=[
                {"path": "//tmp/p", "revision": revision},
            ])
        assert get("//tmp/p/@revision") == revision
        assert get("//tmp/p/@description") == "original"

    def test_mutation_retries(self):
        # Resolution failures use the master's ordinary response keeper.
        failed_mutation_id = generate_uuid()
        set("//tmp/p/@timeout", "invalid")
        with raises_yt_error("Error parsing plugin manifest"):
            set("//tmp/p/data/value", 1, mutation_id=failed_mutation_id)
        remove("//tmp/p/@timeout")
        with raises_yt_error("Error parsing plugin manifest"):
            set("//tmp/p/data/value", 1, mutation_id=failed_mutation_id, retry=True)
        assert self._writes() == []

        # A failure inside the plugin service must release the pending mutation ID.
        mutation_id = generate_uuid()
        tx = start_transaction()
        try:
            with raises_yt_error("Prerequisites are not supported by plugin content methods"):
                set("//tmp/p/data/value", 1, mutation_id=mutation_id, prerequisite_transaction_ids=[tx])
        finally:
            abort_transaction(tx)
        set("//tmp/p/data/value", 1, mutation_id=mutation_id, retry=True)
        assert get("//tmp/p/data/value") == 1
        assert len(self._writes()) == 1

        lost_ack_id = generate_uuid()
        with raises_yt_error("Injected write acknowledgment failure"):
            set("//tmp/p/data/fail_after_apply", 1, mutation_id=lost_ack_id)
        assert get("//tmp/p/data/fail_after_apply") == 1
        set("//tmp/p/data/fail_after_apply", 1, mutation_id=lost_ack_id, retry=True)
        assert len(self._writes()) == 3
        assert len(get("//tmp/p/mutations")) == 2
        self._switch_leader()
        for name, request_id in [("value", mutation_id), ("fail_after_apply", lost_ack_id)]:
            set("//tmp/p/data/" + name, 1, mutation_id=request_id, retry=True)
        writes = self._writes()
        assert [record["mutation_id"] for record in writes] == [
            mutation_id, lost_ack_id, lost_ack_id, mutation_id, lost_ack_id,
        ]
        assert len(get("//tmp/p/mutations")) == 2
        set("//tmp/p/data/value", 2)
        assert get("//tmp/p/data/value") == 2
        assert len(self._writes()) == 6
        assert len(get("//tmp/p/mutations")) == 3

    @pytest.mark.parametrize("snapshot", [False, True])
    def test_recovery_does_not_forward_writes(self, snapshot):
        set("//tmp/p/data/value", 1)
        if snapshot:
            build_master_snapshots()
        with Restarter(self.Env, MASTERS_SERVICE):
            pass
        assert get("//tmp/p/data/value") == 1
        assert len(self._writes()) == 1
        set("//tmp/p/data/value", 2)
        assert len(self._writes()) == len(get("//tmp/p/mutations")) == 2


@authors("aleksandra-zh")
class TestPluginExecute(PluginTestBase):
    NUM_MASTERS = 3
    NUM_CYPRESS_PROXIES = 1
    ENABLE_HTTP_PROXY = True
    NUM_HTTP_PROXIES = 1

    @pytest.fixture(autouse=True)
    def execution_node(self, plugin: PluginComponent) -> None:
        """Create the binding used by HTTP and driver requests."""
        create("map_node", "//tmp/a")
        self.path = "//tmp/a/p"
        self.node_id = self._create_plugin(self.path)

    def _execute(self, path, payload=b"", user="root", version=4, **parameters):
        response = requests.put(
            f"http://{self.Env.get_proxy_address()}/api/v{version}/execute_plugin",
            headers={
                "X-YT-Parameters": yson.dumps({"path": path, **parameters}),
                "X-YT-Header-Format": "<format=text>yson",
                "X-YT-User-Name": user,
            },
            data=payload,
            timeout=20,
        )
        if "X-YT-Error" in response.headers:
            raise YtResponseError(json.loads(response.headers["X-YT-Error"]))
        response.raise_for_status()
        return response.content

    def test_routing_and_command_visibility(self):
        payload = b"\x00{\"command\": \"hello\"}\n"
        for version in [3, 4]:
            base_url = f"http://{self.Env.get_proxy_address()}/api/v{version}"
            response = requests.get(base_url, timeout=20)
            response.raise_for_status()
            names = [descriptor["name"] for descriptor in response.json()]
            assert "execute_plugin" in names
            assert "locate" not in names
            assert requests.get(base_url + "/locate", timeout=20).status_code == 404
            assert self._execute(self.path, payload, version=version) == payload

        link(self.path, "//tmp/link")
        paths = [(self.path + suffix, suffix[1:]) for suffix in ["/", "/b/c", "/b/c/", r"/a\/b"]]
        paths += [(f"#{self.node_id}/b/c", "b/c"), ("//tmp/link/b/c", "b/c")]
        for path, _ in paths:
            assert self._execute(path, payload) == payload
        executions = get(self.path + "/executions")
        assert [event["path"] for event in executions] == ["", ""] + [suffix for _, suffix in paths]
        assert all(event["node_id"] == event["plugin_id"] == self.node_id for event in executions)

    def test_permissions_and_identity_through_http_and_driver(self):
        create_user("executor")
        set("//tmp/a/@inherit_acl", False)
        set("//tmp/a/@acl", [make_ace("allow", "executor", "read")])
        # A caller cannot downgrade the permission required by Locate.
        with raises_yt_error("Access denied"):
            self._execute(self.path, user="executor", permission="read")
        set("//tmp/a/@acl", [make_ace("allow", "executor", ["read", "write"])])
        assert self._execute(self.path, b"allowed", user="executor") == b"allowed"
        set(self.path + "/@acl", [make_ace("deny", "executor", "write")])
        with raises_yt_error("Access denied"):
            self._execute(self.path, user="executor")

        payload = BytesIO(b"payload")
        parameters = {"path": self.path, "authenticated_user": "executor"}
        with raises_yt_error("Access denied"):
            execute_command("execute_plugin", dict(parameters), input_stream=payload)
        assert payload.tell() == 0  # Permission checking must precede reading the payload.
        set(self.path + "/@acl", [])
        assert execute_command("execute_plugin", dict(parameters), input_stream=payload) == b"payload"
        executions = get(self.path + "/executions")
        assert len(executions) == 2
        assert all(event["user"] == "executor" and event["plugin_id"] == self.node_id for event in executions)

    @pytest.mark.parametrize("retry", [False, True])
    def test_move_between_locate_and_execute(self, retry):
        create_user("executor")
        set("//tmp/a/@acl", [make_ace("allow", "executor", ["read", "write"])])
        create("map_node", "//tmp/private", attributes={
            "inherit_acl": False,
            "acl": [make_ace("deny", "executor", "write")],
        })
        mutation_id = generate_uuid()
        payload = b"payload"
        if retry:
            assert self._execute(self.path, payload, user="executor", mutation_id=mutation_id) == payload
            assert self._execute(self.path, payload, user="executor", mutation_id=mutation_id, retry=True) == payload
            assert execute_command("execute_plugin", {
                "path": self.path,
                "authenticated_user": "executor",
                "mutation_id": mutation_id,
                "retry": True,
            }, input_stream=BytesIO(payload)) == payload
            assert [event["mutation_id"] for event in get(self.path + "/executions")] == [mutation_id]
            assert get(self.path + "/execute_attempt_count") == 3
        executions = get(self.path + "/executions")

        payload_requested = Event()
        resume_reading = Event()

        class DelayedInput(BytesIO):
            def read(self, size: int = -1) -> bytes:
                """Pause after authorization until the move completes."""
                payload_requested.set()
                if not resume_reading.wait(timeout=30):
                    raise RuntimeError("Timed out waiting for the plugin move")
                return super().read(size)

        response = execute_command("execute_plugin", {
            "path": self.path,
            "authenticated_user": "executor",
            "mutation_id": mutation_id,
            "retry": retry,
        }, input_stream=DelayedInput(payload), return_response=True)
        destination = "//tmp/private/p"
        try:
            assert payload_requested.wait(timeout=30)
            move(self.path, destination)
            self._wait_active(destination)
            assert get(destination + "/@id") != self.node_id
            assert get(destination + "/@plugin_id") == self.node_id
        finally:
            resume_reading.set()
            response.wait()

        assert not response.is_ok()
        assert YtResponseError(response.error()).contains_text("Plugin Cypress binding has changed")
        assert get(destination + "/executions") == executions
        with raises_yt_error("Access denied"):
            self._execute(destination, payload, user="executor")
        assert self._execute(destination, payload) == payload

    def test_errors_and_endpoint_selection(self):
        create("document", "//tmp/document")
        for path in ["//tmp/missing", "//tmp/document", "//tmp/a"]:
            with raises_yt_error():
                self._execute(path)
        tx = start_transaction()
        try:
            with raises_yt_error("does not support transactions"):
                self._execute(self.path, transaction_id=tx)
            for prerequisites in [
                {"prerequisite_transaction_ids": [tx]},
                {"prerequisite_revisions": [{"path": self.path, "revision": get(self.path + "/@revision")}]},
            ]:
                with raises_yt_error("ExecutePlugin does not support prerequisites"):
                    self._execute(self.path, b"payload", **prerequisites)
        finally:
            abort_transaction(tx)
        assert get(self.path + "/executions") == []
        assert get(self.path + "/execute_attempt_count") == 0
        with raises_yt_error("Injected Execute failure"):
            self._execute(self.path + "/fail", b"payload")
        assert len(get(self.path + "/executions")) == 1
        assert get(self.path + "/execute_attempt_count") == 1  # Execute is not retried.

        set(self.path + "/@remote_address_override", self.plugin_component.addresses[0])
        self._register_plugin_type("127.0.0.1:1")
        assert self._execute(self.path + "/b/c", b"override") == b"override"
        remove(self.path + "/@remote_address_override")
        with raises_yt_error():
            self._execute(self.path + "/b/c", timeout=500)
        self._register_plugin_type()
        assert self._execute(self.path + "/b/c", b"fallback") == b"fallback"
        assert len(get(self.path + "/executions")) == 3


@authors("aleksandra-zh")
class TestPluginLifecycle(PluginTestBase):
    NUM_MASTERS = 3
    NUM_CYPRESS_PROXIES = 1
    FAIL_FIRST_PLUGIN_EVENTS = True
    DELTA_DYNAMIC_MASTER_CONFIG = {
        "plugin_manager": {"event_delivery_period": 50, "event_delivery_timeout": 500},
    }

    @pytest.fixture(autouse=True)
    def lifecycle(self, plugin: PluginComponent) -> None:
        """Keep an observer available after the target is removed."""
        self._create_plugin("//tmp/observer")
        self._wait_for_empty_queues()

    def _remote_events(self, node_id, attempts=False):
        key = "attempts" if attempts else "events"
        return [event for event in get("//tmp/observer/" + key) if event["node_id"] == node_id]

    def _check_delivery(self, node_id, verbs, plugin_id, path):
        assert [event["verb"] for event in self._remote_events(node_id)] == verbs
        attempts = self._remote_events(node_id, attempts=True)
        # The test component applies each event, then loses its first acknowledgment.
        assert [event["verb"] for event in attempts] == [verb for verb in verbs for _ in range(2)]
        assert all(event["plugin_id"] == plugin_id and event["path_to_plugin"] == path for event in attempts)

    def _check_pending_destination(self, path):
        assert get(path + "/@state") == "being_created"
        assert get(path + "/service/name") == "test_plugin"
        set(path + "/@description", "local metadata is writable")
        for command in [
            lambda: set(path + "/data/value", 2),
            lambda: remove(path, force=True),
            lambda: copy(path, "//tmp/another"),
            lambda: move(path, "//tmp/another"),
            lambda: execute_command("execute_plugin", {"path": path}, input_stream=BytesIO(b"blocked")),
        ]:
            with raises_yt_error(NOT_ACTIVE):
                command()

    def test_creation_barrier(self):
        create("map_node", "//tmp/parent")
        self._enable_delivery(False)
        node_id = self._create_plugin("//tmp/parent/p", wait_active=False)
        assert [(event["node_id"], event["type"]) for event in self._events()] == [(node_id, "create")]
        self._check_ongoing_event("//tmp/parent/p")
        self._check_pending_destination("//tmp/parent/p")

        # Operating on an ancestor must honor the same creation barrier.
        for command in [
            lambda: remove("//tmp/parent", recursive=True, force=True),
            lambda: copy("//tmp/parent", "//tmp/another"),
            lambda: move("//tmp/parent", "//tmp/another"),
            lambda: create("document", "//tmp/parent", force=True),
            lambda: remove("//tmp/parent/*"),
            lambda: set("//tmp/parent", {}, force=True),
        ]:
            with raises_yt_error(NOT_ACTIVE):
                command()
        assert get("//tmp/parent/p/@id") == node_id
        self._enable_delivery(True)
        self._wait_active("//tmp/parent/p")
        set("//tmp/parent/p/data/value", 1)
        self._check_delivery(node_id, ["create"], node_id, "//tmp/parent/p")

    def test_removal_keeps_detached_node_until_acknowledged(self):
        create_user("denied")
        node_id = self._create_plugin("//tmp/p", acl=[make_ace("deny", "denied", ["read", "write"])])
        target = f"#{node_id}"
        with raises_yt_error("Access denied"):
            get(target + "/data", authenticated_user="denied")
        self._enable_delivery(False)
        remove("//tmp/p")
        assert not exists("//tmp/p&")
        assert get(target + "/@state") == "being_removed"
        self._check_ongoing_event(target)

        # The event retains the node, but object-ID requests must not reach the plugin.
        for command in [
            lambda: get(target, authenticated_user="denied"),
            lambda: get(target),
            lambda: ls(target),
            lambda: exists(target + "/data"),
            lambda: set(target + "/data/value", 1),
            lambda: execute_command("execute_plugin", {"path": target}, input_stream=BytesIO(b"blocked")),
        ]:
            with raises_yt_error(NOT_REACHABLE):
                command()
        self._enable_delivery(True)
        self._wait_for_empty_queues()
        wait(lambda: not exists(target + "&"))
        self._check_delivery(node_id, ["create", "remove"], node_id, "//tmp/p")

    def test_broken_plugin_recovery(self):
        create_user("writer")
        # Exhausting retries deliberately emits this alert; keep other alerts fatal.
        set("//sys/@config/cell_master/logging/message_level_overrides", {
            "Plugin event error limit exceeded": "warning",
        })
        config = get(PLUGIN_CONFIG)
        set(PLUGIN_CONFIG + "/max_event_error_count", 0)
        try:
            node_id = self._create_plugin("//tmp/p", wait_active=False, inherit_acl=False, acl=[
                make_ace("allow", "writer", ["read", "write"]),
            ])
            wait(lambda: get("//tmp/p/@state") == "broken")
            self._wait_for_empty_queues()
        finally:
            # Removal also loses its first acknowledgment, so restore retries before cleanup.
            set(PLUGIN_CONFIG, config)

        self._check_ongoing_event("//tmp/p")
        assert len(self._remote_events(node_id, attempts=True)) == 1
        assert get("//tmp/observer/live_plugins")[node_id] == node_id
        for command in [lambda: get("//tmp/p/data"), lambda: remove("//tmp/p")]:
            with raises_yt_error("Plugin node is broken"):
                command()
        with raises_yt_error("only superusers can change"):
            set("//tmp/p/@state", "active", authenticated_user="writer")
        assert get("//tmp/p/@state", authenticated_user="writer") == "broken"

        with raises_yt_error("Plugin state can only be changed from \"broken\" to \"active\""):
            set("//tmp/p/@state", "being_created")
        set("//tmp/p/@state", "active")
        set("//tmp/p/data/value", 1, authenticated_user="writer")
        assert get("//tmp/p/data/value") == 1
        remove("//tmp/p")
        self._wait_for_empty_queues()
        wait(lambda: not exists(f"#{node_id}&"))
        assert [event["verb"] for event in self._remote_events(node_id)] == ["create", "remove"]

    @pytest.mark.parametrize("nested_transaction", [False, True])
    def test_transactions_are_rejected_without_side_effects(self, nested_transaction):
        create("map_node", "//tmp/source")
        node_id = self._create_plugin("//tmp/source/p")
        link("//tmp/source/p", "//tmp/link")
        set("//tmp/source/p/data/value", 1)
        create("document", "//tmp/destination")
        set("//tmp/destination", {"preserved": True})
        self._enable_delivery(False)
        outer_tx = start_transaction()
        tx = start_transaction(tx=outer_tx) if nested_transaction else outer_tx
        try:
            # Resolve through paths, IDs, links and ampersands; none may bypass the guard.
            for target in ["//tmp/source/p", f"#{node_id}", "//tmp/link", "//tmp/source/p&"]:
                with raises_yt_error("Plugin nodes do not support transactions"):
                    get(target + "/@plugin_type", tx=tx)
            for command in [
                lambda: get("//tmp/source/p/data", tx=tx),
                lambda: ls("//tmp/source/p", tx=tx),
                lambda: exists("//tmp/source/p", tx=tx),
                lambda: set("//tmp/source/p/data/value", 2, tx=tx),
                lambda: set("//tmp/source/p&/@description", "changed", tx=tx),
                lambda: multiset_attributes("//tmp/source/p/@", {"description": "changed"}, tx=tx),
                lambda: lock("//tmp/source/p", tx=tx),
                lambda: lock("//tmp/source/p", mode="snapshot", tx=tx),
                lambda: create("plugin", "//tmp/new_plugin", attributes={"plugin_type": "test_plugin"}, tx=tx),
                lambda: remove("//tmp/source", recursive=True, tx=tx),
                lambda: create("document", "//tmp/source", force=True, tx=tx),
                lambda: set("//tmp/source", {}, force=True, tx=tx),
                lambda: copy("//tmp/source", "//tmp/destination", force=True, tx=tx),
                lambda: move("//tmp/source", "//tmp/destination", force=True, tx=tx),
            ]:
                with raises_yt_error("Plugin nodes do not support transactions"):
                    command()
            # No rejected request may leave changes for the topmost commit to apply.
            if nested_transaction:
                commit_transaction(tx)
            commit_transaction(outer_tx)
        finally:
            if exists("#" + outer_tx):
                abort_transaction(outer_tx)
        assert get("//tmp/source/p/@id") == node_id
        assert get("//tmp/source/p/@locks") == []
        assert not exists("//tmp/source/p/@description")
        assert get("//tmp/source/p/data/value") == 1
        assert get("//tmp/destination") == {"preserved": True}
        assert not exists("//tmp/new_plugin&")
        assert self._events() == []

    @pytest.mark.parametrize("command", [copy, move])
    def test_clone_capabilities(self, command):
        create("map_node", "//tmp/source")
        node_id = self._create_plugin("//tmp/source/p")
        create("document", "//tmp/destination")
        set("//tmp/destination", "preserved")
        config_path = PLUGIN_TYPES + "/test_plugin"
        for operation in ["copy", "move"]:
            set(config_path + "/supports_" + operation, False)
        with raises_yt_error("does not support"):
            command("//tmp/source", "//tmp/destination", force=True)
        assert get("//tmp/destination") == "preserved"
        assert get("//tmp/source/p/@id") == node_id
        assert self._events() == []

        # Enabling one capability must work while the other remains disabled.
        set(config_path + "/supports_" + command.__name__, True)
        command("//tmp/source", "//tmp/destination", force=True)
        self._wait_active("//tmp/destination/p")

    def test_failed_clone_rolls_back_only_its_own_event(self):
        create("map_node", "//tmp/source/tree", recursive=True)
        node_id = self._create_plugin("//tmp/source/tree/p")
        set("//tmp/source/value", 42)
        self._enable_delivery(False)
        self._create_plugin("//tmp/pending", wait_active=False)
        events = self._events()
        # Cloning queues an event, then replacing the ancestor fails because the
        # source plugin has become the source of that pending clone.
        with raises_yt_error(BEING_CLONED):
            copy("//tmp/source/tree", "//tmp/source", force=True)
        assert get("//tmp/source/tree/p/@id") == node_id
        assert get("//tmp/source/value") == 42
        assert self._events() == events
        self._check_ongoing_event("//tmp/source/tree/p")
        self._check_ongoing_event("//tmp/pending")
        set("//tmp/source/tree/p/data/value", 1)
        self._enable_delivery(True)
        self._wait_active("//tmp/pending")

    def _check_clone_source(self, source_id, command):
        target = f"#{source_id}"
        if command == move:
            with raises_yt_error(NOT_REACHABLE):
                get(target + "/data/value")
        else:
            assert get(target + "/data/value") == 1
        for mutate in [
            lambda: set(target + "/data/value", 2),
            lambda: set(target + "&/@description", "changed"),
            lambda: remove(target + "/@description"),
            lambda: multiset_attributes(target + "/@", {"description": "changed"}),
            lambda: remove(target, force=True),
            lambda: copy(target, "//tmp/another"),
            lambda: move(target, "//tmp/another"),
            lambda: execute_command("execute_plugin", {"path": target}, input_stream=BytesIO(b"blocked")),
        ]:
            with raises_yt_error(BEING_CLONED):
                mutate()

    @pytest.mark.parametrize("command", [copy, move])
    def test_clone_delivery_and_source_barrier(self, command):
        source = r"//tmp/source/plugin\/name"
        destination = r"//tmp/destination/plugin\/name"
        create("map_node", "//tmp/source")
        address = self.plugin_component.addresses[0]
        set("//tmp/observer/@remote_address_override", address)
        self._register_plugin_type("127.0.0.1:1")
        source_id = self._create_plugin(source, description="original", remote_address_override=address)
        set(source + "/data/value", 1)
        set(source + "/data/@tag", "original")
        link(source, "//tmp/link")
        self._enable_delivery(False)
        command("//tmp/source", "//tmp/destination")
        cloned_id = get(destination + "/@id")
        plugin_id = source_id if command == move else cloned_id
        event, = self._events()
        assert (event["type"], event["node_id"], event["plugin_id"]) == (command.__name__, cloned_id, plugin_id)
        assert (event["source_node_id"], event["source_plugin_id"]) == (source_id, source_id)
        assert (event["source_path"], event["destination_path"]) == (source, destination)
        self._check_ongoing_event(f"#{source_id}")
        self._check_ongoing_event(destination)
        self._check_pending_destination(destination)
        self._check_clone_source(source_id, command)
        if command == copy:
            for mutate in [
                lambda: set("//tmp/link/data/value", 2),
                lambda: remove("//tmp/source", recursive=True, force=True),
                lambda: create("document", "//tmp/source", force=True),
            ]:
                with raises_yt_error(BEING_CLONED):
                    mutate()
        assert self._events() == [event]

        # Disabling new clones must not prevent delivery of an already queued event.
        set(PLUGIN_TYPES + "/test_plugin/supports_" + command.__name__, False)
        self._enable_delivery(True)
        self._wait_for_empty_queues()
        assert get(destination + "/@remote_address_override") == address
        assert get(destination + "/data/value") == 1
        assert get(destination + "/data/@tag") == "original"
        set(destination + "/data/value", 3)
        set(destination + "/data/@tag", "cloned")
        if command == copy:
            assert get(source + "/data/value") == 1
            assert get(source + "/data/@tag") == "original"
            set(source + "/data/value", 2)
            assert get(destination + "/data/value") == 3
        else:
            wait(lambda: not exists(f"#{source_id}&"))
        assert execute_command("execute_plugin", {"path": destination}, input_stream=BytesIO(b"active")) == b"active"
        execution, = get("//tmp/observer/executions")
        assert (execution["node_id"], execution["plugin_id"]) == (cloned_id, plugin_id)
        self._check_delivery(cloned_id, [command.__name__], plugin_id, destination)
        delivered, = self._remote_events(cloned_id)
        for field in ["source_node_id", "source_plugin_id", "source_path", "destination_path"]:
            assert delivered[field] == event[field]
        remove("//tmp/destination", recursive=True)
        self._wait_for_empty_queues()
        assert plugin_id not in get("//tmp/observer/live_plugins")

    @pytest.mark.parametrize("recovery", ["changelog", "snapshot", "leader_switch"])
    def test_event_recovery(self, recovery):
        address = self.plugin_component.addresses[0]
        set("//tmp/observer/@remote_address_override", address)
        self._register_plugin_type("127.0.0.1:1")
        removed_id = self._create_plugin("//tmp/remove", remote_address_override=address)
        source_plugin_ids = {}
        source_node_ids = {}
        for operation in ["copy", "move"]:
            initial = "//tmp/" + operation + "_initial"
            source = "//tmp/" + operation + "_source"
            source_plugin_ids[operation] = self._create_plugin(initial, remote_address_override=address)
            # Persist sources whose Cypress node ID already differs from their plugin ID.
            move(initial, source)
            self._wait_active(source)
            source_node_ids[operation] = get(source + "/@id")
        self._wait_for_empty_queues()
        self._enable_delivery(False)
        if recovery == "changelog":
            build_master_snapshots(set_read_only=False)
        created_id = self._create_plugin("//tmp/keep", wait_active=False, remote_address_override=address)
        remove("//tmp/remove")
        copy("//tmp/copy_source", "//tmp/copied")
        move("//tmp/move_source", "//tmp/moved")
        events = self._events()
        assert [event["type"] for event in events] == ["create", "remove", "copy", "move"]
        counts_path = "/plugin_counts/test_plugin"
        # The removal event and move event still retain their detached sources.
        wait(lambda: get(self._manager_path() + counts_path) == 7)

        if recovery == "snapshot":
            build_master_snapshots(set_read_only=False)
        if recovery == "leader_switch":
            self._switch_leader()
        else:
            with Restarter(self.Env, MASTERS_SERVICE):
                pass
        assert self._events() == events
        assert get(self._manager_path() + counts_path) == 7
        self._check_ongoing_event(f"#{removed_id}")
        for path in ["//tmp/keep", "//tmp/copied", "//tmp/moved"]:
            assert get(path + "/@state") == "being_created"
            with raises_yt_error(NOT_ACTIVE):
                set(path + "/data/value", 1)
        for node_id in source_node_ids.values():
            self._check_ongoing_event(f"#{node_id}")
            with raises_yt_error(BEING_CLONED):
                set(f"#{node_id}/data/value", 1)
            with raises_yt_error(BEING_CLONED):
                execute_command("execute_plugin", {"path": f"#{node_id}"}, input_stream=BytesIO(b"blocked"))

        self._enable_delivery(True)
        self._wait_for_empty_queues()
        wait(lambda: not exists(f"#{removed_id}&") and not exists(f"#{source_node_ids['move']}&"))
        wait(lambda: get(self._manager_path() + counts_path) == 5)
        self._check_delivery(created_id, ["create"], created_id, "//tmp/keep")
        self._check_delivery(removed_id, ["create", "remove"], removed_id, "//tmp/remove")
        for event in events[2:]:
            operation = event["type"]
            destination = event["destination_path"]
            assert get(destination + "/@state") == "active"
            assert get(destination + "/@remote_address_override") == address
            self._check_ongoing_event(destination)
            self._check_delivery(event["node_id"], [operation], event["plugin_id"], destination)
            delivered, = self._remote_events(event["node_id"])
            assert delivered["source_node_id"] == source_node_ids[operation]
            assert delivered["source_plugin_id"] == source_plugin_ids[operation]
            assert get("//tmp/observer/live_plugins")[event["plugin_id"]] == event["node_id"]
        set("//tmp/copy_source/data/value", 2)
        for event in events[2:]:
            remove(event["destination_path"])
        self._wait_for_empty_queues()
        live_plugins = get("//tmp/observer/live_plugins")
        for event in events[2:]:
            assert event["plugin_id"] not in live_plugins

    def test_queue_observability_and_type_registration(self):
        self._register_plugin_type(plugin_type="counted")
        self._register_plugin_type(plugin_type="unused")
        profiler = profiler_factory().at_primary_master(get_active_primary_master_leader_address(self))
        queue_size = profiler.gauge("plugin_server/event_queue_size")
        node_count = profiler.gauge("plugin_server/plugin_count", fixed_tags={"plugin_type": "counted"})
        unused_count = profiler.gauge("plugin_server/plugin_count", fixed_tags={"plugin_type": "unused"})
        wait(lambda: node_count.get() == unused_count.get() == 0)
        remove(PLUGIN_TYPES + "/unused")
        self._enable_delivery(False)
        create("map_node", "//tmp/batch")
        ids = [self._create_plugin(f"//tmp/batch/p{i}", wait_active=False, plugin_type="counted") for i in range(101)]
        manager = self._manager_path()
        assert get(manager + "/pending_event_count") == 101
        events = self._events()
        assert len(events) == 100
        assert [event["node_id"] for event in events] == ids[:100]
        assert get("//tmp/batch/p100/@ongoing_event_id") == events[-1]["sequence_number"] + 1
        assert get(manager + "/plugin_counts/counted") == 101
        wait(lambda: queue_size.get() == node_count.get() == 101)
        with raises_yt_error("Cannot unregister plugin type"):
            remove(PLUGIN_TYPES + "/counted")
        assert exists(PLUGIN_TYPES + "/counted")

        # A temporarily unreachable endpoint must retain its event and node count.
        set(PLUGIN_CONFIG + "/max_event_error_count", 1000)
        self._register_plugin_type("127.0.0.1:1", plugin_type="counted")
        self._enable_delivery(True)
        wait(lambda: self._events()[0]["error_count"] > 0)
        assert get("//tmp/batch/p0/@state") == "being_created"
        with raises_yt_error(NOT_ACTIVE):
            remove("//tmp/batch/p0")
        assert get(manager + "/pending_event_count") == 101
        self._register_plugin_type(plugin_type="counted")
        self._wait_for_empty_queues()
        assert all(get(f"//tmp/batch/p{i}/@state") == "active" for i in range(101))
        with raises_yt_error("Cannot unregister plugin type"):
            remove(PLUGIN_TYPES + "/counted")
        self._enable_delivery(False)
        remove("//tmp/batch", recursive=True)
        assert get(manager + "/plugin_counts/counted") == 101
        with raises_yt_error("Cannot unregister plugin type"):
            remove(PLUGIN_TYPES + "/counted")
        self._enable_delivery(True)
        self._wait_for_empty_queues()
        wait(lambda: get(manager + "/plugin_counts").get("counted", 0) == 0)
        wait(lambda: queue_size.get() == node_count.get() == 0)
        remove(PLUGIN_TYPES + "/counted")
        with raises_yt_error("is not registered"):
            self._create_plugin("//tmp/unregistered", plugin_type="counted")
        assert not exists("//tmp/unregistered&")


@authors("aleksandra-zh")
class TestPluginMulticell(PluginTestBase):
    NUM_SECONDARY_MASTER_CELLS = 1
    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["cypress_node_host", "chunk_host"]},
    }

    @pytest.mark.parametrize("nested", [False, True])
    def test_portal_creation_and_cross_shard_cloning_are_rejected(self, nested):
        config = get(PLUGIN_TYPES)
        wait(lambda: get(PLUGIN_TYPES, driver=get_driver(1)) == config)
        create("portal_entrance", "//tmp/portal", attributes={"exit_cell_tag": 11})
        assert get("//tmp/@shard_id") != get("//tmp/portal/@shard_id")

        secondary_path = "//tmp/portal/p"
        if nested:
            create("map_node", "//tmp/portal/inner")
            secondary_path = "//tmp/portal/inner/p"
        with raises_yt_error("Plugin nodes cannot be created inside portals"):
            self._create_plugin(secondary_path)
        assert not exists(secondary_path + "&")
        for master in ls("//sys/secondary_masters/11"):
            manager = f"//sys/secondary_masters/11/{master}/orchid/plugin_manager"
            assert get(manager + "/pending_event_count") == 0
            assert get(manager + "/plugin_counts") == {}

        source = "//tmp/source"
        destination = "//tmp/portal/destination"
        if nested:
            create("map_node", source)
            set(source + "/value", 42)
        path = source + "/plugin" if nested else source
        node_id = self._create_plugin(path)
        # Cross-cell operations open a transaction, which plugin nodes reject.
        for command in [copy, move]:
            with raises_yt_error("Plugin nodes do not support transactions"):
                command(source, destination)
            assert not exists(destination + "&")
            assert get(path + "/@id") == node_id
            assert get(path + "/@plugin_type") == "test_plugin"
            assert get(path + "/service/name") == "test_plugin"
            if nested:
                assert get(source + "/value") == 42
