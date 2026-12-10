from yt_env_setup import (
    YTEnvSetup, Restarter, MASTERS_SERVICE, with_additional_threads, with_portals_dir)

from yt_sequoia_helpers import not_implemented_in_sequoia

from yt_type_helpers import make_schema

from yt_commands import (
    authors, wait, create, ls, get, set, copy, move, remove, link, exists,
    multiset_attributes, create_account, create_user, create_group, create_domestic_medium,
    create_tablet_cell_bundle, remove_tablet_cell_bundle, create_dynamic_table, make_ace,
    remove_user, make_batch_request, execute_batch, start_transaction, abort_transaction,
    commit_transaction, lock, unlock, read_file, read_table, raises_yt_error, create_access_control_object,
    gc_collect, execute_command, get_batch_output, switch_leader, is_active_primary_master_leader,
    is_active_primary_master_follower, get_active_primary_master_leader_address,
    get_active_primary_master_follower_address, sync_mount_table, sync_create_cells, check_permission,
    get_driver, create_access_control_object_namespace, create_chaos_cell_bundle)

from yt_helpers import parse_yt_time, get_current_time, profiler_factory, account_usage_all_zero

from yt.common import YtError, YtResponseError, WaitFailed
from yt.environment.helpers import assert_items_equal
import yt.yson as yson

from yt_driver_bindings import Driver

import yt_error_codes

from flaky import flaky
import pytest

import requests

from copy import deepcopy
from io import BytesIO
import json
from datetime import timedelta
import functools
from string import printable
import time

##################################################################


class TestCypressRootCreationTime(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_CELLS = 1
    NUM_NODES = 0

    @authors("kvk1920")
    def test_root_creation_time(self):
        creation_time = get("//@creation_time")
        tx = start_transaction()
        create("map_node", "//a", tx=tx)
        commit_transaction(tx)
        assert creation_time == get("//@creation_time")
        remove("//a")


##################################################################


class TestCypressConfig(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_CELLS = 1
    NUM_NODES = 0

    DELTA_MASTER_CONFIG = {
        "logging": {
            "abort_on_alert": False,
        },
    }

    @authors("h0pless")
    def test_strong_ordering_tags_config(self):
        initial_config = get("//sys/@config/sequoia_manager")

        # Expected initial configuration.
        assert not get("//sys/@config/sequoia_manager/use_coarse_grained_ordering_tags")
        assert get("//sys/@config/sequoia_manager/use_fine_grained_ordering_tags")

        try:
            # Both true.
            set("//sys/@config/sequoia_manager/use_coarse_grained_ordering_tags", True)
            # Inverted.
            set("//sys/@config/sequoia_manager/use_fine_grained_ordering_tags", False)
            # Both false.
            with raises_yt_error("Cannot disable both coarse and fine grained strong ordering tags"):
                set("//sys/@config/sequoia_manager/use_coarse_grained_ordering_tags", False)

            # Default is "true" and it's not serialized.
            assert not exists("//sys/@config/sequoia_manager/use_coarse_grained_ordering_tags")
        finally:
            set("//sys/@config/sequoia_manager", initial_config)


##################################################################


class TestCypress(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 12

    NUM_MASTERS = 3
    NUM_NODES = 0
    NUM_CYPRESS_PROXIES = 2

    @classmethod
    def setup_class(cls):
        super(TestCypress, cls).setup_class()
        create_domestic_medium("ssd")
        create_domestic_medium("hdd")

    @authors("babenko")
    def test_root(self):
        # should not crash
        get("//@")

    @authors("h0pless")
    def test_list_node_deprecation(self):
        with raises_yt_error("List nodes cannot be created inside (Sequoia|Cypress)"):
            set("//tmp/some_node", ["something", "something"])

        with raises_yt_error("List nodes cannot be created inside (Sequoia|Cypress)"):
            set("//tmp/some_node", {"my_list": []})

        time.sleep(2)  # Just don't crash...

    @authors("panin", "ignat")
    def test_invalid_cases(self):
        # path not starting with /
        with raises_yt_error("Path .* does not start with a valid root-designator"):
            set("a", 20)

        with raises_yt_error("Expected .* in YPath but found .*"):
            set("/a", 20)

        # empty path
        with raises_yt_error("YPath cannot be empty"):
            set("", 20)

        # empty token in path
        # TODO(h0pless): Maybe make sure the error doesn't change.
        if self.ENABLE_TMP_ROOTSTOCK:
            error_message = "Expected \"literal\" in YPath but found \"slash\" token \"/\""
        else:
            error_message = "Unexpected \"slash\" token \"/\" in YPath"
        with raises_yt_error(error_message):
            set("//tmp//a/b", 20)

        # change the type of root
        with raises_yt_error("\"set\" command without \"force\" flag is forbidden"):
            set("/", [])

        # remove the root
        with raises_yt_error("Node / cannot be removed"):
            remove("/")

        # get non existent child
        with raises_yt_error("Node .* has no child with key .*"):
            get("//tmp/b")

        # remove non existent child
        with raises_yt_error("Node .* has no child with key .*"):
            remove("//tmp/b")

        # can"t create entity node inside cypress
        with raises_yt_error("Entity nodes cannot be created"):
            set("//tmp/entity", None)

    @authors("ignat")
    def test_remove(self):
        with raises_yt_error("Node .* has no child with key .*"):
            remove("//tmp/x", recursive=False)
        with raises_yt_error("Node .* has no child with key .*"):
            remove("//tmp/x")
        remove("//tmp/x", force=True)

        with raises_yt_error("Node .* has no child with key .*"):
            remove("//tmp/1", recursive=False)
        with raises_yt_error("Node .* has no child with key .*"):
            remove("//tmp/1")
        remove("//tmp/1", force=True)

        create("map_node", "//tmp/x/1/y", recursive=True)
        with raises_yt_error("Cannot remove non-empty composite node"):
            remove("//tmp/x", recursive=False)
        with raises_yt_error("Cannot remove non-empty composite node"):
            remove("//tmp/x", recursive=False, force=True)
        remove("//tmp/x/1/y", recursive=False)
        remove("//tmp/x")

        set("//tmp/@test_attribute", 10)
        remove("//tmp/@test_attribute")

        for path in [
            "//tmp/@test_attribute",
            "//tmp/@test_attribute/inner",
        ]:
            with raises_yt_error("Attribute .* is not found"):
                remove(path)
        for path in [
            "//tmp/@recursive_resource_usage/disk_space_per_medium",
            "//tmp/@recursive_resource_usage/missing",
        ]:
            with raises_yt_error("Attribute .* cannot be removed"):
                remove(path)

        for path in ["//tmp/@test_attribute", "//tmp/@test_attribute/inner"]:
            remove(path, force=True)

        for builtin_path in ["//tmp/@key", "//tmp/@key/inner"]:
            with raises_yt_error("Attribute .* cannot be removed"):
                remove(builtin_path, force=True)

    @authors("kvk1920")
    def test_non_recursive_attribute_set(self):
        create_user("u")
        create("map_node", "//tmp/m1")

        with raises_yt_error("Node .* has no child with key .*"):
            set("//tmp/m1/m2/@acl", [make_ace("allow", ["u"], ["read", "write"])])

        set("//tmp/m1/m2", {})
        set("//tmp/m1/m2/@acl", [make_ace("allow", ["u"], ["read", "write"])])

    @authors("babenko", "ignat")
    def test_list_command(self):
        set("//tmp/map", {"a": 1, "b": 2, "c": 3}, force=True)
        assert ls("//tmp/map") == ["a", "b", "c"]

        assert ls("//tmp/map", max_size=1).attributes["incomplete"]

        set("//tmp/map", {"a": 1}, force=True)
        assert ls("//tmp/map", max_size=1) == ["a"]

        ls("//sys/chunks")
        ls("//sys/accounts")
        ls("//sys/transactions")

    @authors("ignat")
    def test_map(self):
        set("//tmp/map", {"hello1": "world1", "hello2": "world2"})
        assert get("//tmp/map") == {"hello1": "world1", "hello2": "world2"}

        set("//tmp/map/hello1", "not_world1")
        assert get("//tmp/map") == {"hello1": "not_world1", "hello2": "world2"}

        remove("//tmp/map/hello2")
        assert get("//tmp/map") == {"hello1": "not_world1"}

        remove("//tmp/map/hello1")
        assert get("//tmp/map") == {}

        with raises_yt_error("Node .* has no child with key .*"):
            set("//tmp/missing/node", {})

        set("//tmp/missing/node", {}, recursive=True)
        assert get("//tmp/missing") == {"node": {}}

    @authors("ignat", "danilalexeev")
    def test_attributes(self):
        set("//tmp/t", b"<attr=100;mode=rw> {nodes={a=1; b=2}}", is_raw=True)
        assert get("//tmp/t/@attr") == 100
        assert get("//tmp/t/@mode") == "rw"
        assert get("//tmp/t/@key") == "t"

        attrs = get("//tmp/t/@")
        assert "attr" in attrs
        assert "mode" in attrs
        assert "path" in attrs
        assert attrs["key"] == "t"
        assert isinstance(attrs["path"], yson.YsonEntity)

        attrs = get("//tmp/t/@", attributes=["attr", "path"])
        assert sorted(attrs.keys()) == ["attr", "path"]
        assert attrs["path"] == "//tmp/t"

        remove("//tmp/t/@*")
        with raises_yt_error("Attribute .* is not found"):
            get("//tmp/t/@attr")
        with raises_yt_error("Attribute .* is not found"):
            get("//tmp/t/@mode")

        # changing attributes
        set("//tmp/t/a", b"<author = ignat> {}", is_raw=True)
        assert get("//tmp/t/a") == {}
        assert get("//tmp/t/a/@author") == "ignat"

        set("//tmp/t/a/@author", "not_ignat")
        assert get("//tmp/t/a/@author") == "not_ignat"

        # nested attributes (actually shows <>)
        set("//tmp/t/b", b"<dir = <file = <>-100> #> {}", is_raw=True)
        assert get("//tmp/t/b/@dir/@") == {"file": -100}
        assert get("//tmp/t/b/@dir/@file") == -100
        assert get("//tmp/t/b/@dir/@file/@") == {}

        set("//tmp/t/b", b"<foo=1; bar=2> {m = {}}", is_raw=True, force=True)
        assert get("//tmp/t/b/@dir/@") == {"file": -100}
        assert get("//tmp/t/b/@foo") == 1
        assert get("//tmp/t/b/@bar") == 2
        assert get("//tmp/t/b/m") == {}

        # set attributes directly
        set("//tmp/t/@", {"key1": "value1", "key2": "value2"})
        assert get("//tmp/t/@key1") == "value1"
        assert get("//tmp/t/@key2") == "value2"

        # error cases
        # typo (extra slash)
        with raises_yt_error("Expected .* in YPath but found .*"):
            get("//tmp/t/@/key1")
        # change type
        with raises_yt_error("Attributes can only be set from a map"):
            set("//tmp/t/@", 1)
        with raises_yt_error("Attributes can only be set from a map"):
            set("//tmp/t/@", "a")
        with raises_yt_error("Attributes can only be set from a map"):
            set("//tmp/t/@", [])
        with raises_yt_error("Attributes can only be set from a map"):
            set("//tmp/t/@", [1, 2, 3])

    @authors("danilalexeev")
    def test_error_reading_attributes(self):
        set("//tmp", b"{foo=<attr=100>1;bar=2}", is_raw=True, force=True)
        for func in [get, ls]:
            with raises_yt_error("Error reading the attribute"):
                func("//tmp", attributes=["attr", "wrong_door_sync"])
            with raises_yt_error("Error reading the attribute"):
                func("//tmp", attributes=["attr", "wrong_door_async"])

    @authors("ifsmirnov")
    def test_reserved_attributes(self):
        set(
            "//sys/@config/object_manager/reserved_attributes/table",
            {"cool_feature": "my error message"},
        )
        create("table", "//tmp/t")
        with raises_yt_error("Attribute .* is deprecated or reserved for future use: my error message"):
            set("//tmp/t/@cool_feature", 123)

        # Setting the attribute onto the object of different type is allowed.
        create("map_node", "//tmp/m")
        set("//tmp/m/@cool_feature", "foobar")

        # Interned attributes cannot be reserved.
        set("//sys/@config/object_manager/reserved_attributes/table/account", "message")
        set("//tmp/t/@account", "tmp")

        with raises_yt_error("Error parsing .* value"):
            set(
                "//sys/@config/object_manager/reserved_attributes/bad_object_name",
                {"foo": "bar"},
            )

    @authors("babenko", "ignat")
    def test_attributes_tx_read_table(self):
        set("//tmp/t", b"<attr=100> 123", is_raw=True)
        assert get("//tmp/t") == 123
        assert get("//tmp/t/@attr") == 100
        assert "attr" in get("//tmp/t/@")

        tx = start_transaction()
        assert get("//tmp/t/@attr", tx=tx) == 100
        assert "attr" in get("//tmp/t/@", tx=tx)

    @authors("shakurov")
    def test_attributes_yt_11973(self):
        create("table", "//tmp/test_node")

        set("//tmp/test_node/@opaque", True)
        set("//tmp/test_node/@expiration_time", "2100-01-01T00:00:00.000000Z")
        set("//tmp/test_node/@desired_tablet_count", 42)
        assert get("//tmp/test_node/@opaque")
        assert get("//tmp/test_node/@expiration_time") == "2100-01-01T00:00:00.000000Z"
        assert get("//tmp/test_node/@desired_tablet_count") == 42

        # Mustn't throw.
        set("//tmp/test_node/@", {"foo": "bar", "baz": 1})

        assert not get("//tmp/test_node/@opaque")
        assert not exists("//tmp/test_node/@expiration_time")
        assert not exists("//tmp/test_node/@desired_tablet_count")

    @authors("panin", "ignat")
    def test_json_format(self):
        create("document", "//tmp/d")
        # check input format for json
        set(
            "//tmp/d",
            b'{"list": [1,2,{"string": "this"}]}',
            is_raw=True,
            input_format="json",
        )
        assert get("//tmp/d") == {"list": [1, 2, {"string": "this"}]}

        # check output format for json
        assert get(b"//tmp/d", is_raw=True, output_format="json") == b'{"list":[1,2,{"string":"this"}]}'

    @authors("ignat")
    def test_map_remove_all1(self):
        # remove items from map
        set("//tmp/map", {"a": "b", "c": "d"}, force=True)
        assert get("//tmp/map/@count") == 2
        remove("//tmp/map/*")
        assert get("//tmp/map") == {}
        assert get("//tmp/map/@count") == 0

    @authors("babenko", "ignat")
    def test_map_remove_all2(self):
        set("//tmp/map", {"a": 1}, force=True)
        tx = start_transaction()
        set("//tmp/map", {"b": 2}, tx=tx, force=True)
        remove("//tmp/map/*", tx=tx)
        assert get("//tmp/map", tx=tx) == {}
        assert get("//tmp/map/@count", tx=tx) == 0
        assert get("//tmp/map") == {"a": 1}
        assert get("//tmp/map/@count") == 1
        commit_transaction(tx)
        assert get("//tmp/map") == {}
        assert get("//tmp/map/@count") == 0

    @authors("aleksandra-zh")
    def test_ref_count(self):
        create("map_node", "//tmp/d")
        assert get("//tmp/d/@ref_counter") == 1

        tx = start_transaction()
        create("table", "//tmp/d/t", tx=tx)
        assert get("//tmp/d/@ref_counter") == 2
        abort_transaction(tx)
        assert get("//tmp/d/@ref_counter") == 1

        tx = start_transaction()
        lock("//tmp/d", tx=tx, mode="snapshot")
        assert get("//tmp/d/@ref_counter") == 2
        commit_transaction(tx)
        assert get("//tmp/d/@ref_counter") == 1

        remove("//tmp/d")
        tx = start_transaction()
        d = create("map_node", "//tmp/d", tx=tx)
        if self.ENABLE_TMP_ROOTSTOCK:
            assert get(f"#{d}/@ref_counter") == 1
        else:
            # parent + branch
            assert get(f"#{d}/@ref_counter") == 2
        commit_transaction(tx)
        assert get(f"#{d}/@ref_counter") == 1

    @authors("aleksandra-zh")
    def test_ref_count_move(self):
        create("table", "//tmp/t")
        assert get("//tmp/t/@ref_counter") == 1

        tx = start_transaction()
        move("//tmp/t", "//tmp/t1", tx=tx)
        assert get("//tmp/t/@ref_counter") == 2
        abort_transaction(tx)
        assert get("//tmp/t/@ref_counter") == 1

        tx = start_transaction()
        move("//tmp/t", "//tmp/t1", tx=tx)
        assert get("//tmp/t/@ref_counter") == 2
        commit_transaction(tx)
        # Should not crash.
        with raises_yt_error("Node .* has no child with key .*"):
            get("//tmp/t/@ref_counter")
        assert get("//tmp/t1/@ref_counter") == 1

    @authors("ignat")
    def test_attr_remove_all1(self):
        # remove items from attributes
        set("//tmp/attr", b"<_foo=bar;_key=value>42", is_raw=True)
        remove("//tmp/attr/@*")
        with raises_yt_error("Attribute .* is not found"):
            get("//tmp/attr/@_foo")
        with raises_yt_error("Attribute .* is not found"):
            get("//tmp/attr/@_key")

    @authors("babenko", "ignat")
    def test_attr_remove_all2(self):
        set("//tmp/@a", 1)
        tx = start_transaction()
        set("//tmp/@b", 2, tx=tx)
        remove("//tmp/@*", tx=tx)
        with raises_yt_error("Attribute .* is not found"):
            get("//tmp/@a", tx=tx)
        with raises_yt_error("Attribute .* is not found"):
            get("//tmp/@b", tx=tx)
        commit_transaction(tx)
        with raises_yt_error("Attribute .* is not found"):
            get("//tmp/@a")
        with raises_yt_error("Attribute .* is not found"):
            get("//tmp/@b")

    @authors("babenko", "ignat")
    def test_copy_scalar(self):
        set("//tmp/a", 1)
        copy("//tmp/a", "//tmp/b")
        assert get("//tmp/b") == 1

    @authors("babenko", "ignat")
    def test_copy_scalar_with_attr(self):
        set("//tmp/a", b"<x=y> 1", is_raw=True)
        copy("//tmp/a", "//tmp/b")
        assert get("//tmp/b/@x") == "y"

    @authors("babenko", "ignat")
    def test_copy_map(self):
        set("//tmp/a", {"x1": "y1", "x2": "y2"})
        assert get("//tmp/a/@count") == 2

        copy("//tmp/a", "//tmp/b")
        assert get("//tmp/b/@count") == 2

    @authors("babenko", "ignat")
    def test_path_after_copy(self):
        set("//tmp/a", {"b": 1})
        assert get("//tmp/a/b/@path") == "//tmp/a/b"

        copy("//tmp/a", "//tmp/c")
        assert get("//tmp/c/b/@path") == "//tmp/c/b"

        remove("//tmp/a")
        assert get("//tmp/c/b/@path") == "//tmp/c/b"

    @authors("babenko", "ignat")
    def test_cannot_copy_to_itself(self):
        create("map_node", "//tmp/a")
        with raises_yt_error("Cannot copy or move a node to itself"):
            copy("//tmp/a", "//tmp/a/b")

    @authors("babenko")
    def test_cannot_copy_to_descendant(self):
        tx = start_transaction()
        create("map_node", "//tmp/a", tx=tx)
        create("map_node", "//tmp/a/b", tx=tx)
        with raises_yt_error("Cannot copy or move a node to its descendant"):
            copy("//tmp/a", "//tmp/a/b/c", tx=tx)

    @authors("babenko")
    def test_cannot_copy_unversioned_object(self):
        tx = start_transaction()
        if self.ENABLE_TMP_PORTAL:
            msg = "Attribute \"path\" is not found"
        else:
            msg = f"Path #{tx} points to a nonversioned \"transaction\" object instead of a node"
        with raises_yt_error(msg):
            copy("#" + tx, "//tmp/t")

    @authors("babenko", "ignat")
    def test_copy_through_link(self):
        create("map_node", "//tmp/a")
        create("table", "//tmp/a/t")
        link("//tmp/a", "//tmp/b")
        copy("//tmp/b/t", "//tmp/t")

    @authors("babenko")
    def test_copy_recursive_success(self):
        create("map_node", "//tmp/a")
        copy("//tmp/a", "//tmp/b/c", recursive=True)

    @authors("babenko", "kvk1920")
    def test_copy_recursive_fail(self):
        create("map_node", "//tmp/a")
        with raises_yt_error("Node .* has no child with key .*"):
            copy("//tmp/a", "//tmp/b/c", recursive=False)

        if self.ENABLE_TMP_ROOTSTOCK:
            error = "\"Copy\" method is not supported for attributes"
        else:
            error = "Expected \"literal\" in YPath but found \"at\" token \"@\""
        with raises_yt_error(error):
            copy("//tmp/a", "//tmp/b/c/d/@e", recursive=True)
        assert not exists("//tmp/b/c/d")

    @authors("h0pless")
    def test_child_count(self):
        topmost_tx = start_transaction()
        parent_tx = start_transaction(tx=topmost_tx)
        child_tx = start_transaction(tx=parent_tx)
        uncle_tx = start_transaction(tx=topmost_tx)

        create("map_node", "//tmp/map_node")
        create("map_node", "//tmp/map_node/child", tx=topmost_tx)
        create("map_node", "//tmp/map_node/other_child", tx=parent_tx)
        create("map_node", "//tmp/map_node/child", tx=child_tx, force=True)
        create("map_node", "//tmp/map_node/nephew", tx=uncle_tx)

        assert get("//tmp/map_node/@count") == 0
        assert get("//tmp/map_node/@count", tx=topmost_tx) == 1
        assert get("//tmp/map_node/@count", tx=parent_tx) == 2
        assert get("//tmp/map_node/@count", tx=child_tx) == 2
        assert get("//tmp/map_node/@count", tx=uncle_tx) == 2

        remove("//tmp/map_node/other_child", tx=child_tx)
        assert get("//tmp/map_node/@count") == 0
        assert get("//tmp/map_node/@count", tx=topmost_tx) == 1
        assert get("//tmp/map_node/@count", tx=parent_tx) == 2
        assert get("//tmp/map_node/@count", tx=child_tx) == 1
        assert get("//tmp/map_node/@count", tx=uncle_tx) == 2

    @authors("babenko", "ignat")
    def test_copy_tx1(self):
        tx = start_transaction()

        set("//tmp/a", {"x1": "y1", "x2": "y2"}, tx=tx)
        assert get("//tmp/a/@count", tx=tx) == 2

        copy("//tmp/a", "//tmp/b", tx=tx)
        assert get("//tmp/b/@count", tx=tx) == 2

        commit_transaction(tx)

        assert get("//tmp/a/@count") == 2
        assert get("//tmp/b/@count") == 2

    @authors("babenko", "ignat")
    def test_copy_tx2(self):
        set("//tmp/a", {"x1": "y1", "x2": "y2"})

        tx = start_transaction()

        remove("//tmp/a/x1", tx=tx)
        assert get("//tmp/a/@count", tx=tx) == 1

        copy("//tmp/a", "//tmp/b", tx=tx)
        assert get("//tmp/b/@count", tx=tx) == 1

        commit_transaction(tx)

        assert get("//tmp/a/@count") == 1
        assert get("//tmp/b/@count") == 1

    @authors("shakurov")
    def test_copy_tx_builtin_versioned_attributes(self):
        create(
            "table",
            "//tmp/t1",
            attributes={
                "optimize_for": "lookup",
                "compression_codec": "zlib_6",
                "erasure_codec": "reed_solomon_6_3",
                "chunk_merger_mode": "auto",
            },
        )

        assert get("//tmp/t1/@optimize_for") == "lookup"
        assert get("//tmp/t1/@compression_codec") == "zlib_6"
        assert get("//tmp/t1/@erasure_codec") == "reed_solomon_6_3"
        assert not get("//tmp/t1/@enable_striped_erasure")
        assert not get("//tmp/t1/@enable_skynet_sharing")
        assert get("//tmp/t1/@chunk_merger_mode") == "auto"

        tx = start_transaction()
        copy("//tmp/t1", "//tmp/t2", tx=tx)
        copy("//tmp/t2", "//tmp/t3", tx=tx)

        for table in ("t2", "t3"):
            table_path = f"//tmp/{table}"
            assert get(f"{table_path}/@optimize_for", tx=tx) == "lookup"
            assert get(f"{table_path}/@compression_codec", tx=tx) == "zlib_6"
            assert get(f"{table_path}/@erasure_codec", tx=tx) == "reed_solomon_6_3"
            assert not get(f"{table_path}/@enable_striped_erasure", tx=tx)
            assert not get(f"{table_path}/@enable_skynet_sharing", tx=tx)
            assert get(f"{table_path}/@chunk_merger_mode", tx=tx) == "auto"

        commit_transaction(tx)

        for table in ("t2", "t3"):
            table_path = f"//tmp/{table}"
            assert get(f"{table_path}/@optimize_for") == "lookup"
            assert get(f"{table_path}/@compression_codec") == "zlib_6"
            assert get(f"{table_path}/@erasure_codec") == "reed_solomon_6_3"
            assert not get(f"{table_path}/@enable_striped_erasure")
            assert not get(f"{table_path}/@enable_skynet_sharing")
            assert get(f"{table_path}/@chunk_merger_mode") == "auto"

    @authors("babenko", "ignat")
    def test_copy_account1(self):
        create_account("a1")
        create_account("a2")

        set("//tmp/a1", {})
        set("//tmp/a1/@account", "a1")
        set("//tmp/a2", {})
        set("//tmp/a2/@account", "a2")

        set("//tmp/a1/x", {"y": "z"})
        copy("//tmp/a1/x", "//tmp/a2/x")

        assert get("//tmp/a2/@account") == "a2"
        assert get("//tmp/a2/x/@account") == "a2"
        assert get("//tmp/a2/x/y/@account") == "a2"

    @authors("babenko", "ignat")
    def test_copy_account2(self):
        create_account("a1")
        create_account("a2")

        set("//tmp/a1", {})
        set("//tmp/a1/@account", "a1")
        set("//tmp/a2", {})
        set("//tmp/a2/@account", "a2")

        set("//tmp/a1/x", {"y": "z"})
        copy("//tmp/a1/x", "//tmp/a2/x", preserve_account=True)

        assert get("//tmp/a2/@account") == "a2"
        assert get("//tmp/a2/x/@account") == "a1"
        assert get("//tmp/a2/x/y/@account") == "a1"

    @authors("babenko", "ignat")
    def test_copy_unexisting_path(self):
        with raises_yt_error("Node .* has no child with key .*"):
            copy("//non_existing_path", "//tmp/copy_path")

    @authors("babenko", "ignat")
    def test_copy_cannot_have_children(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        with raises_yt_error("Node .* cannot have children"):
            copy("//tmp/t2", "//tmp/t1/xxx")

    @authors("ignat")
    def test_copy_table_compression_codec(self):
        create("table", "//tmp/t1")
        assert get("//tmp/t1/@compression_codec") == "lz4"
        set("//tmp/t1/@compression_codec", "zlib_6")
        copy("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t2/@compression_codec") == "zlib_6"

    @authors("levysotsky")
    def test_copy_ignore_existing(self):
        create("map_node", "//tmp/a")
        create("map_node", "//tmp/b/c", recursive=True)

        copy("//tmp/b", "//tmp/a", ignore_existing=True)
        assert not exists("//tmp/a/c")

        copy("//tmp/b", "//tmp/a", force=True)
        assert exists("//tmp/a/c")

        with raises_yt_error("Node .* already exists"):
            copy("//tmp/b", "//tmp/a")
        # Two options simultaneously are forbidden.
        with raises_yt_error("Cannot specify"):
            copy("//tmp/b", "//tmp/new", ignore_existing=True, force=True)

    @authors("babenko", "theevilbird")
    def test_copy_removed_account(self):
        create_account("a")
        create("map_node", "//tmp/p1")
        create("map_node", "//tmp/p2")

        create("file", "//tmp/p1/f", attributes={"account": "a"})
        wait(lambda: get("//sys/accounts/a/@resource_usage/node_count") > 0)

        with raises_yt_error("Cannot remove account .* because its usage is not zero"):
            remove("//sys/accounts/a")
        assert get("//sys/accounts/a/@life_stage") == "creation_committed"

        copy("//tmp/p1/f", "//tmp/p2/f", preserve_account=True)

        remove("//tmp/p1/f")
        remove("//tmp/p2/f")
        gc_collect()
        wait(lambda: account_usage_all_zero(get("//sys/accounts/a/@recursive_resource_usage")))
        remove("//sys/accounts/a")
        wait(lambda: not exists("//sys/accounts/a"))

    @authors("babenko")
    def test_copy_removed_bundle(self):
        create_tablet_cell_bundle("b")
        create("map_node", "//tmp/p1")
        create("map_node", "//tmp/p2")

        create("table", "//tmp/p1/t", attributes={"tablet_cell_bundle": "b"})

        remove_tablet_cell_bundle("b")
        wait(lambda: get("//sys/tablet_cell_bundles/b/@life_stage") in ["removal_started", "removal_pre_committed"])

        with raises_yt_error("Tablet cell bundle .* cannot be used"):
            copy("//tmp/p1/t", "//tmp/p2/t")

        remove("//tmp/p1/t")
        wait(lambda: not exists("//sys/tablet_cell_bundles/b"))

    @authors("babenko")
    def test_compression_codec_in_tx(self):
        create("table", "//tmp/t", attributes={"compression_codec": "none"})
        assert get("//tmp/t/@compression_codec") == "none"
        tx = start_transaction()
        assert get("//tmp/t/@compression_codec", tx=tx) == "none"
        set("//tmp/t/@compression_codec", "zlib_9", tx=tx)
        assert get("//tmp/t/@compression_codec", tx=tx) == "zlib_9"
        assert get("//tmp/t/@compression_codec") == "none"
        locks = get("//tmp/t/@locks")
        assert len(locks) == 1
        assert locks[0]["mode"] == "shared"
        assert locks[0]["transaction_id"] == tx
        assert locks[0]["attribute_key"] == "compression_codec"
        with raises_yt_error(f"since this attribute is locked by concurrent transaction {tx}"):
            set("//tmp/t/@compression_codec", "zlib_9")
        commit_transaction(tx)
        assert get("//tmp/t/@compression_codec") == "zlib_9"

    @authors("babenko", "ignat")
    def test_copy_id1(self):
        set("//tmp/a", 123)
        a_id = get("//tmp/a/@id")
        copy("#" + a_id, "//tmp/b")
        assert get("//tmp/b") == 123

    @authors("babenko", "ignat")
    def test_copy_id2(self):
        set("//tmp/a", 123)
        tmp_id = get("//tmp/@id")
        copy("#" + tmp_id + "/a", "//tmp/b")
        assert get("//tmp/b") == 123

    @authors("babenko", "ignat")
    def test_copy_dont_preserve_account(self):
        create_account("max")
        create("table", "//tmp/t1")
        set("//tmp/t1/@account", "max")
        copy("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t2/@account") == "tmp"

    @authors("babenko", "ignat")
    def test_copy_preserve_account(self):
        create_account("max")
        create("table", "//tmp/t1")
        set("//tmp/t1/@account", "max")
        copy("//tmp/t1", "//tmp/t2", preserve_account=True)
        assert get("//tmp/t2/@account") == "max"

    @authors("babenko")
    def test_copy_force1(self):
        create("table", "//tmp/t1")
        set("//tmp/t1/@a", 1)
        create("table", "//tmp/t2")
        set("//tmp/t2/@a", 2)
        copy("//tmp/t1", "//tmp/t2", force=True)
        assert get("//tmp/t2/@a", 1)

    @authors("babenko")
    def test_copy_force2(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        tx = start_transaction()
        lock("//tmp/t2", tx=tx)
        with raises_yt_error("Cannot take \"exclusive\" lock for node //tmp/t2 "
                             "since \"exclusive\" lock is taken by concurrent "
                             f"transaction {tx}"):
            copy("//tmp/t1", "//tmp/t2", force=True)

    @authors("babenko")
    def test_copy_force3(self):
        create("table", "//tmp/t1")
        set("//tmp/t2", {})
        copy("//tmp/t1", "//tmp/t2", force=True)
        assert get("//tmp/t2/@type") == "table"

    @authors("babenko")
    def test_copy_force_account1(self):
        create_account("a")

        set("//tmp/a1", {})
        set("//tmp/a1/@account", "a")
        set("//tmp/a2", {})

        copy("//tmp/a1", "//tmp/a2", force=True, preserve_account=True)

        assert get("//tmp/a2/@account") == "a"

    @authors("babenko")
    def test_copy_force_account2(self):
        create_account("a")

        set("//tmp/a1", {})
        set("//tmp/a1/@account", "a")
        set("//tmp/a2", {})

        copy("//tmp/a1", "//tmp/a2", force=True, preserve_account=False)

        assert get("//tmp/a2/@account") == "tmp"

    @authors("babenko")
    def test_copy_locked(self):
        create("table", "//tmp/t1")
        tx = start_transaction()
        lock("//tmp/t1", tx=tx)
        copy("//tmp/t1", "//tmp/t2")
        commit_transaction(tx)

    @authors("babenko")
    def test_copy_acd(self):
        create("table", "//tmp/t1")
        set("//tmp/t1/@inherit_acl", False)
        acl = [make_ace("deny", "guest", "write")]
        set("//tmp/t1/@acl", acl)
        copy("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t2/@inherit_acl")
        assert_items_equal(get("//tmp/t2/@acl"), [])

    @authors("babenko")
    def test_move_acd(self):
        create("table", "//tmp/t1")
        set("//tmp/t1/@inherit_acl", False)
        acl = [make_ace("deny", "guest", "write")]
        set("//tmp/t1/@acl", acl)
        move("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t2/@inherit_acl")
        assert_items_equal(get("//tmp/t2/@acl"), [])

    @authors("ignat")
    def test_move_simple1(self):
        set("//tmp/a", 1)
        move("//tmp/a", "//tmp/b")
        assert get("//tmp/b") == 1
        with raises_yt_error("Node .* has no child with key .*"):
            get("//tmp/a")

    @authors("babenko", "ignat")
    def test_move_simple2(self):
        set("//tmp/a", 1)

        tx = start_transaction()
        lock("//tmp/a", tx=tx)

        with raises_yt_error("Cannot take \"exclusive\" lock for node //tmp/a "
                             "since \"exclusive\" lock is taken by concurrent "
                             f"transaction {tx}"):
            move("//tmp/a", "//tmp/b")
        assert not exists("//tmp/b")

    @authors("babenko", "ignat")
    def test_move_simple3(self):
        create("map_node", "//tmp/a")
        with raises_yt_error("Cannot copy or move a node to itself"):
            move("//tmp/a", "//tmp/a/b")

    @authors("babenko", "ignat")
    def test_move_dont_preserve_account(self):
        create_account("max")
        create("table", "//tmp/t1")
        set("//tmp/t1/@account", "max")
        move("//tmp/t1", "//tmp/t2", preserve_account=True)
        assert get("//tmp/t2/@account") == "max"

    @authors("babenko", "ignat")
    def test_move_preserve_account(self):
        create_account("max")
        create("table", "//tmp/t1")
        set("//tmp/t1/@account", "max")
        move("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t2/@account") == "tmp"

    @authors("babenko")
    def test_move_recursive_success(self):
        create("map_node", "//tmp/a")
        move("//tmp/a", "//tmp/b/c", recursive=True)

    @authors("babenko", "kvk1920")
    def test_move_recursive_fail(self):
        create("map_node", "//tmp/a")
        with raises_yt_error("Node .* has no child with key .*"):
            move("//tmp/a", "//tmp/b/c", recursive=False)

        if self.ENABLE_TMP_ROOTSTOCK:
            # NB: there is no method "move" in our system. "Move" is just a
            # "copy" with "mode = move".
            error = "\"Copy\" method is not supported for attributes"
        else:
            error = "Expected \"literal\" in YPath but found \"at\" token \"@\""
        with raises_yt_error(error):
            move("//tmp/a", "//tmp/b/c/d/@e", recursive=True)
        assert not exists("//tmp/b/c/d")

    @authors("babenko")
    def test_move_force1(self):
        create("table", "//tmp/t1")
        set("//tmp/t1/@a", 1)
        create("table", "//tmp/t2")
        set("//tmp/t2/@a", 2)
        move("//tmp/t1", "//tmp/t2", force=True)
        assert get("//tmp/t2/@a", 1)
        assert not exists("//tmp/t1")

    @authors("babenko")
    def test_move_force2(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        tx = start_transaction()
        lock("//tmp/t2", tx=tx)
        with raises_yt_error("Cannot take \"exclusive\" lock for node //tmp/t2 "
                             "since \"exclusive\" lock is taken by concurrent "
                             f"transaction {tx}"):
            move("//tmp/t1", "//tmp/t2", force=True)
        assert exists("//tmp/t1")

    @authors("babenko")
    def test_move_force3(self):
        create("table", "//tmp/t1")
        set("//tmp/t2", {})
        move("//tmp/t1", "//tmp/t2", force=True)
        assert get("//tmp/t2/@type") == "table"
        assert not exists("//tmp/t1")

    @authors("babenko")
    def test_move_force4(self):
        with raises_yt_error("Node / cannot be replaced"):
            copy("//tmp", "/", force=True)

    @authors("babenko")
    def test_move_tx_commit(self):
        create("table", "//tmp/t1")
        tx = start_transaction()
        move("//tmp/t1", "//tmp/t2", tx=tx)
        assert exists("//tmp/t1")
        assert not exists("//tmp/t2")
        assert not exists("//tmp/t1", tx=tx)
        assert exists("//tmp/t2", tx=tx)
        commit_transaction(tx)
        assert not exists("//tmp/t1")
        assert exists("//tmp/t2")

    @authors("babenko")
    def test_move_tx_abort(self):
        create("table", "//tmp/t1")
        tx = start_transaction()
        move("//tmp/t1", "//tmp/t2", tx=tx)
        assert exists("//tmp/t1")
        assert not exists("//tmp/t2")
        assert not exists("//tmp/t1", tx=tx)
        assert exists("//tmp/t2", tx=tx)
        abort_transaction(tx)
        assert exists("//tmp/t1")
        assert not exists("//tmp/t2")

    @authors("babenko")
    def test_move_tx_nested(self):
        create("table", "//tmp/t1")
        tx1 = start_transaction()
        move("//tmp/t1", "//tmp/t2", tx=tx1)
        tx2 = start_transaction(tx=tx1)
        move("//tmp/t2", "//tmp/t3", tx=tx2)
        commit_transaction(tx2)
        commit_transaction(tx1)
        assert not exists("//tmp/t1")
        assert not exists("//tmp/t2")
        assert exists("//tmp/t3")

    @authors("babenko")
    def test_move_tx_locking1(self):
        create("table", "//tmp/t1")
        tx1 = start_transaction()
        move("//tmp/t1", "//tmp/t2", tx=tx1)
        tx2 = start_transaction()
        with raises_yt_error() as err:
            move("//tmp/t1", "//tmp/t3", tx=tx2)
        assert \
            f"Cannot take \"exclusive\" lock for node //tmp/t1 since \"exclusive\" lock is taken by concurrent transaction {tx1}" \
            in str(err) or \
            f"Cannot take lock for child \"t1\" of node //tmp since this child is locked by concurrent transaction {tx1}" \
            in str(err)

    @authors("babenko")
    def test_move_tx_locking2(self):
        create("table", "//tmp/t1")
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)
        tx3 = start_transaction(tx=tx1)
        move("//tmp/t1", "//tmp/t2", tx=tx1)
        move("//tmp/t2", "//tmp/t3", tx=tx2)
        with raises_yt_error() as err:
            move("//tmp/t2", "//tmp/t4", tx=tx3)
        assert \
            f"Cannot take \"exclusive\" lock for node //tmp/t2 since \"exclusive\" lock is taken by concurrent transaction {tx2}" \
            in str(err) or \
            f"Cannot take lock for child \"t2\" of node //tmp since this child is locked by concurrent transaction {tx2}" \
            in str(err)

    @authors("h0pless")
    def test_copy_table_snapshot(self):
        src_path = "//tmp/original"
        original_node_id = create("table", src_path, attributes={"is_original": True})

        tx = start_transaction()
        lock(src_path, tx=tx, mode="snapshot")

        create("table", src_path, force=True, attributes={"is_original": False})

        copy(f"#{original_node_id}", "//tmp/snapshot_table_copy", tx=tx)
        assert get("//tmp/snapshot_table_copy/@is_original", tx=tx)

    @authors("h0pless")
    @pytest.mark.parametrize("replace_trunk", [True, False])
    def test_copy_link_snapshot(self, replace_trunk):
        create("map_node", "//tmp/map_node/child", recursive=True)
        link_id = link("//tmp/map_node", "//tmp/link")
        tx = start_transaction()
        lock("//tmp/link&", tx=tx, mode="snapshot")

        if replace_trunk:
            remove("//tmp/link")
            link("//tmp/map_node/child", "//tmp/link")

        copy(f"#{link_id}&", "//tmp/link_copy", tx=tx)
        assert get("//tmp/link_copy&/@type", tx=tx) == "link"
        assert get("//tmp/link_copy&/@target_path", tx=tx) == "//tmp/map_node"

    @authors("ignat")
    def test_embedded_attributes(self):
        set("//tmp/a", {})
        set("//tmp/a/@attr", {"key": "value"})
        set("//tmp/a/@attr/key/@embedded_attr", "emb")
        assert get("//tmp/a/@attr") == {"key": yson.to_yson_type("value", attributes={"embedded_attr": "emb"})}
        assert get("//tmp/a/@attr/key") == yson.to_yson_type("value", attributes={"embedded_attr": "emb"})
        assert get("//tmp/a/@attr/key/@embedded_attr") == "emb"

    @authors("babenko")
    def test_get_with_attributes(self):
        set("//tmp/a/b", {}, recursive=True, force=True)
        expected = yson.to_yson_type(
            {"b": yson.to_yson_type({}, {"type": "map_node"})}, {"type": "map_node"}
        )
        assert get("//tmp/a", attributes=["type"]) == expected
        assert get("//tmp/a", attributes={"keys": ["type"]}) == expected

    @authors("babenko")
    def test_list_with_attributes(self):
        set("//tmp/a/b", {}, recursive=True, force=True)
        expected = [yson.to_yson_type("b", attributes={"type": "map_node"})]
        assert ls("//tmp/a", attributes=["type"]) == expected
        assert ls("//tmp/a", attributes={"keys": ["type"]}) == expected

        set("//tmp/a/c", b"<attr=100>{}", is_raw=True)
        expected = ["b", yson.to_yson_type("c", attributes={"attr": 100})]
        assert sorted(ls("//tmp/a", attributes=["attr"])) == sorted(expected)

    @authors("kiselyovp")
    def test_get_with_attributes_objects(self):
        assert get("//sys/accounts/tmp", attributes=["name"]) == yson.to_yson_type({}, {"name": "tmp"})
        assert get("//sys/users/root", attributes=["name", "type"]) == yson.to_yson_type(
            None, {"name": "root", "type": "user"}
        )

    @authors("max42")
    def test_attribute_path_filtering(self):
        schema = [{"name": "x", "type": "int64"}, {"name": "y", "type": "int64"}]
        attributes = {"schema": schema, "custom": {"foo": 42, "bar": 57}}
        create("table", "//tmp/a/b1", recursive=True, attributes=attributes)
        create("table", "//tmp/a/b2", recursive=True, attributes=attributes)

        paths = [
            # A sync user attribute.
            "/custom/bar",
            # A sync builtin attribute.
            "/resource_usage/node_count",
            # An async builtin attribute.
            "/schema/1/name",
        ]

        expected_table_attributes = {
            "custom": {"bar": 57},
            "resource_usage": {"node_count": 1},
            "schema": [yson.YsonEntity(), {"name": "y"}],
        }
        expected_map_node_attributes = {
            "resource_usage": {"node_count": 1},
        }

        assert_items_equal(
            ls("//tmp/a", attributes={"paths": paths}),
            [
                yson.to_yson_type("b1", attributes=expected_table_attributes),
                yson.to_yson_type("b2", attributes=expected_table_attributes),
            ])

        assert \
            get("//tmp/a", attributes={"paths": paths}) == \
            yson.to_yson_type({
                "b1": yson.to_yson_type(yson.YsonEntity(), attributes=expected_table_attributes),
                "b2": yson.to_yson_type(yson.YsonEntity(), attributes=expected_table_attributes),
            }, attributes=expected_map_node_attributes)

    @authors("max42")
    def test_get_with_attributes_path_filtering_for_virtual_objects(self):
        create("table", "//tmp/t", attributes={"schema": [{"name": "i_am_column_name", "type": "int64"}]})
        our_schema_id = get("//tmp/t/@schema_id")
        schemas = get("//sys/master_table_schemas", attributes={"keys": ["ref_counter"], "paths": ["/value/0/name"]})
        schemas = [(schema_id, schema) for schema_id, schema in schemas.items() if schema_id == our_schema_id]
        assert len(schemas) == 1
        assert schemas[0][1].attributes["ref_counter"] == 1
        assert schemas[0][1].attributes["value"][0]["name"] == "i_am_column_name"

    @authors("babenko")
    def test_get_with_attributes_virtual_maps(self):
        tx = start_transaction()
        txs = get("//sys/transactions", attributes=["type"])
        assert txs.attributes["type"] == "transaction_map"
        assert txs[tx] == yson.to_yson_type(None, attributes={"type": "transaction"})

    @authors("babenko")
    def test_epoch_bound_attributes_in_virtual_maps(self):
        # Accessing "ephemeral_ref_counter" attribute in read-offloaded virtual maps requires special care.
        for x in ls("//sys/accounts", attributes=["ephemeral_ref_counter"]):
            assert x.attributes["ephemeral_ref_counter"] == 0

    @authors("babenko")
    # Virtual maps are not implemented in Sequoia.
    @not_implemented_in_sequoia
    def test_move_virtual_maps1(self):
        create("tablet_map", "//tmp/t")
        move("//tmp/t", "//tmp/tt")

    @authors("babenko")
    # Virtual maps are not implemented in Sequoia.
    @not_implemented_in_sequoia
    def test_move_virtual_maps2(self):
        create("chunk_map", "//tmp/c")
        move("//tmp/c", "//tmp/cc")

    @authors("babenko")
    def test_list_with_attributes_virtual_maps(self):
        tx = start_transaction()
        txs = ls("//sys/transactions", attributes=["type"])
        assert yson.to_yson_type(tx, attributes={"type": "transaction"}) in txs

    @authors("babenko", "kvk1920")
    def test_map_node_branch(self):
        create("map_node", "//tmp/m")
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)
        node_id = create("table", "//tmp/m/t", tx=tx1)
        lock("//tmp/m", tx=tx2, mode="snapshot")
        lock("//tmp/m/t", tx=tx2, mode="snapshot")
        assert get("//tmp/m/t/@key", tx=tx2) == "t"
        remove("//tmp/m/t", tx=tx1)

        assert get(f"#{node_id}/@key", tx=tx2) == "t"

    @authors("babenko", "ignat")
    def test_exists(self):
        assert exists("//tmp")
        assert not exists("//tmp/a")
        assert not exists("//tmp/a/f/e")
        assert not exists("//tmp/a/1/e")
        assert not exists("//tmp/a/2/1")

        set("//tmp/1", {})
        assert exists("//tmp/1")
        assert not exists("//tmp/1/2")

        set("//tmp/a", {})
        assert exists("//tmp/a")

        set("//tmp/a/@list", [10])
        assert exists("//tmp/a/@list")
        assert exists("//tmp/a/@list/0")
        assert not exists("//tmp/a/@list/1")

        assert not exists("//tmp/a/@attr")
        set("//tmp/a/@attr", {"key": "value"})
        assert exists("//tmp/a/@attr")

        assert exists("//sys/operations")
        assert exists("//sys/transactions")
        assert not exists("//sys/xxx")
        assert not exists("//sys/operations/xxx")

    @authors("kvk1920")
    def test_node_parent_id(self):
        parent_id = create("map_node", "//tmp/m")
        create("table", "//tmp/m/t")
        tx = start_transaction()
        lock("//tmp/m/t", mode="exclusive", tx=tx)
        assert get("//tmp/m/t/@parent_id") == parent_id
        assert get("//tmp/m/t/@parent_id", tx=tx) == parent_id

    @authors("babenko", "ignat")
    def test_remove_tx1(self):
        set("//tmp/a", 1)
        assert get("//tmp/@id") == get("//tmp/a/@parent_id")
        tx = start_transaction()
        remove("//tmp/a", tx=tx)
        assert get("//tmp/@id") == get("//tmp/a/@parent_id")
        abort_transaction(tx)
        assert get("//tmp/@id") == get("//tmp/a/@parent_id")

    @authors("ignat")
    def test_create(self):
        create("map_node", "//tmp/some_node")

    @authors("babenko")
    def test_create_recursive_fail(self):
        create("map_node", "//tmp/some_node")
        with raises_yt_error("Node .* has no child with key .*"):
            create("map_node", "//tmp/a/b")

    @authors("babenko", "ignat")
    def test_create_recursive_success(self):
        create("map_node", "//tmp/a/b", recursive=True)

    @authors("babenko", "ignat")
    def test_create_ignore_existing_success(self):
        create("map_node", "//tmp/a/b", recursive=True)
        create("map_node", "//tmp/a/b", ignore_existing=True)

    @authors("babenko")
    def test_create_ignore_existing_fail(self):
        create("map_node", "//tmp/a/b", recursive=True)
        existing_type = "sequoia_map_node" if self.ENABLE_TMP_ROOTSTOCK else "map_node"
        with raises_yt_error(f"//tmp/a/b already exists and has type \"{existing_type}\" while node of \"table\" type is about to be created"):
            create("table", "//tmp/a/b", ignore_existing=True)

    @authors("babenko")
    def test_create_ignore_existing_force_fail(self):
        with raises_yt_error("Cannot specify"):
            create("table", "//tmp/t", ignore_existing=True, force=True)

    @authors("gritukan")
    def test_create_ignore_type_mismatch(self):
        create("map_node", "//tmp/a/b", recursive=True)
        create("map_node", "//tmp/a/b", ignore_existing=True, ignore_type_mismatch=True)
        create("table", "//tmp/a/b", ignore_existing=True, ignore_type_mismatch=True)
        assert get("//tmp/a/b/@type") == "map_node"

    @authors("gritukan")
    def test_create_ignore_type_mismatch_without_ignore_existing_fail(self):
        create("map_node", "//tmp/a/b", recursive=True)
        with raises_yt_error("Cannot specify"):
            create("map_node", "//tmp/a/b", ignore_type_mismatch=True)

    @authors("babenko")
    def test_create_force(self):
        id1 = create("table", "//tmp/t", force=True)
        assert get("//tmp/t/@id") == id1
        id2 = create("table", "//tmp/t", force=True)
        assert get("//tmp/t/@id") == id2
        id3 = create("file", "//tmp/t", force=True)
        assert get("//tmp/t/@id") == id3

    @authors("kvk1920")
    def test_create_recursive(self):
        assert not exists("//tmp/a/b/c/d")
        if self.ENABLE_TMP_ROOTSTOCK:
            error = "\"Create\" method is not supported for attributes"
        else:
            error = "Expected \"literal\" in YPath but found \"at\" token \"@\""
        with raises_yt_error(error):
            create("map_node", "//tmp/a/b/c/d/@d", recursive=True)
        assert not exists("//tmp/a/b/c/d")
        create("map_node", "//tmp/a/b/c/d", recursive=True)
        assert exists("//tmp/a/b/c/d")

    @authors("kvk1920")
    def test_create_object_ignore_existing(self):
        user_u = create_user("u", ignore_existing=True)
        group_g = create_group("g", ignore_existing=True)
        assert create_user("u", ignore_existing=True) == user_u
        assert create_group("g", ignore_existing=True) == group_g

    @authors("kiselyovp")
    def test_remove_from_virtual_map(self):
        create_user("u")
        with raises_yt_error("Expected .* in YPath but found .*"):
            remove("//sys/users/*")
        assert exists("//sys/users/u")
        remove_user("u")
        assert not exists("//sys/users/u")
        with raises_yt_error("Node .* has no child with key .*"):
            remove_user("u", sync=False)
        remove_user("u", force=True)

    @authors("babenko", "s-v-m", "danilalexeev")
    def test_link1(self):
        set("//tmp/a", 1)
        link("//tmp/a", "//tmp/b")
        assert not get("//tmp/b&/@broken")
        remove("//tmp/a")
        assert get("//tmp/b&/@broken")

    @authors("babenko", "danilalexeev")
    def test_link2(self):
        set("//tmp/t1", 1)
        link("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t2") == 1
        assert get("//tmp/t2/@type") == "int64_node"
        assert get("//tmp/t1/@id") == get("//tmp/t2/@id")
        assert get("//tmp/t2&/@type") == "link"
        assert not get("//tmp/t2&/@broken")

        set("//tmp/t1", 2)
        assert get("//tmp/t2") == 2

    @authors("babenko", "danilalexeev")
    def test_link3(self):
        set("//tmp/t1", 1)
        link("//tmp/t1", "//tmp/t2")
        remove("//tmp/t1")
        assert get("//tmp/t2&/@broken")

    @authors("babenko")
    def test_link4(self):
        set("//tmp/t1", 1)
        link("//tmp/t1", "//tmp/t2")

        tx = start_transaction()
        id = get("//tmp/t1/@id")
        lock("#%s" % id, mode="snapshot", tx=tx)

        remove("//tmp/t1")

        assert get("#%s" % id, tx=tx) == 1
        assert get("//tmp/t2&/@broken")
        with raises_yt_error("Node .* has no child with key .*"):
            read_table("//tmp/t2")

    @authors("babenko", "danilalexeev")
    def test_link5(self):
        set("//tmp/t1", 1)
        set("//tmp/t2", 2)
        with raises_yt_error(".* already exists"):
            link("//tmp/t1", "//tmp/t2")

    @authors("babenko", "danilalexeev")
    def test_link6(self):
        create("table", "//tmp/a")
        link("//tmp/a", "//tmp/b")

        assert exists("//tmp/a")
        assert exists("//tmp/b")
        assert exists("//tmp/b&")
        assert exists("//tmp/b/@id")
        assert exists("//tmp/b/@row_count")
        assert exists("//tmp/b&/@target_path")
        assert not exists("//tmp/b/@x")
        assert not exists("//tmp/b/x")
        assert not exists("//tmp/b&/@x")
        assert not exists("//tmp/b&/x")

        remove("//tmp/a")

        assert not exists("//tmp/a")
        assert not exists("//tmp/b")
        assert exists("//tmp/b&")
        assert not exists("//tmp/b/@id")
        assert not exists("//tmp/b/@row_count")
        assert exists("//tmp/b&/@target_path")
        assert not exists("//tmp/b/@x")
        assert not exists("//tmp/b/x")
        assert not exists("//tmp/b&/@x")
        assert not exists("//tmp/b&/x")

    @authors("ignat", "danilalexeev")
    def test_link7(self):
        tx = start_transaction()
        set("//tmp/t1", 1, tx=tx)
        link("//tmp/t1", "//tmp/l1", tx=tx)
        assert get("//tmp/l1", tx=tx) == 1

    @authors("s-v-m", "danilalexeev")
    def test_link_dst_does_not_exist(self):
        tx = start_transaction()
        set("//tmp/t", 1, tx=tx)
        with raises_yt_error("Target .* for the link .* does not exist"):
            link("//tmp/t", "//tmp/link1")
        link("//tmp/t", "//tmp/link1", tx=tx)
        link("//tmp/t", "//tmp/link2", force=True)
        assert get("//tmp/link2&/@broken")
        commit_transaction(tx)
        assert not get("//tmp/link1&/@broken")
        assert not get("//tmp/link2&/@broken")

    @authors("babenko", "danilalexeev")
    def test_link_existing_fail(self):
        id1 = create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        link("//tmp/t1", "//tmp/l")
        assert get("//tmp/l/@id") == id1
        with raises_yt_error(".* already exists"):
            link("//tmp/t2", "//tmp/l")

    @authors("babenko", "danilalexeev")
    def test_link_ignore_existing(self):
        id1 = create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        link("//tmp/t1", "//tmp/l")
        link("//tmp/t2", "//tmp/l", ignore_existing=True)
        assert get("//tmp/l/@id") == id1

    @authors("babenko", "danilalexeev")
    def test_link_force1(self):
        id1 = create("table", "//tmp/t1")
        id2 = create("table", "//tmp/t2")
        link("//tmp/t1", "//tmp/l")
        link("//tmp/t2", "//tmp/l", force=True)
        assert get("//tmp/t1/@id") == id1
        assert get("//tmp/l/@id") == id2

    @authors("babenko", "danilalexeev")
    def test_link_force2(self):
        create("table", "//tmp/t1")
        id2 = create("table", "//tmp/t2")
        link("//tmp/t1", "//tmp/l")
        remove("//tmp/t1")
        assert get("//tmp/l&/@broken")
        link("//tmp/t2", "//tmp/l", force=True)
        assert get("//tmp/l/@id") == id2

    @authors("babenko", "danilalexeev")
    def test_link_ignore_existing_force_fail(self):
        create("table", "//tmp/t")
        with raises_yt_error("Cannot specify"):
            link("//tmp/t", "//tmp/l", ignore_existing=True, force=True)

    @authors("babenko", "danilalexeev")
    def test_link_to_link(self):
        id = create("table", "//tmp/t")
        link("//tmp/t", "//tmp/l1")
        link("//tmp/l1", "//tmp/l2")
        assert lambda: get("//tmp/l2/@id") == id
        assert not get("//tmp/l2&/@broken")
        remove("//tmp/l1")
        assert get("//tmp/l2&/@broken")

    @authors("h0pless")
    def test_link_broken_under_tx(self):
        create("table", "//tmp/table")
        link("//tmp/table", "//tmp/link")
        tx = start_transaction()
        remove("//tmp/table", tx=tx)
        assert not get("//tmp/link&/@broken")
        assert get("//tmp/link&/@broken", tx=tx)

    @authors("h0pless")
    def test_link_broken_under_tx_snapshot(self):
        table_id = create("table", "//tmp/table")
        link("//tmp/table", "//tmp/path_link")
        link(f"#{table_id}", "//tmp/id_link")

        tx = start_transaction()
        lock("//tmp/table", mode="snapshot", tx=tx)
        remove("//tmp/table")

        assert get("//tmp/path_link&/@broken", tx=tx)
        assert not get("//tmp/id_link&/@broken", tx=tx)

    @authors("babenko", "danilalexeev")
    def test_link_as_copy_target_fail(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        link("//tmp/t1", "//tmp/l")
        with raises_yt_error(".* already exists"):
            copy("//tmp/t2", "//tmp/l")

    @authors("babenko", "danilalexeev")
    def test_link_as_copy_target_success(self):
        id1 = create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        link("//tmp/t1", "//tmp/l")
        copy("//tmp/t2", "//tmp/l", force=True)
        assert lambda: get("//tmp/l/@type") == "table"
        assert get("//tmp/t1/@id") == id1

    @authors("babenko", "danilalexeev")
    def test_link_as_move_target_fail(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        link("//tmp/t1", "//tmp/l")
        with raises_yt_error(".* already exists"):
            move("//tmp/t2", "//tmp/l")

    @authors("babenko", "danilalexeev")
    def test_link_as_move_target_success(self):
        id1 = create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        link("//tmp/t1", "//tmp/l")
        move("//tmp/t2", "//tmp/l", force=True)
        assert get("//tmp/l/@type") == "table"
        assert not exists("//tmp/t2")
        assert get("//tmp/t1/@id") == id1

    @authors("h0pless", "danilalexeev")
    def test_cyclic_link(self):
        create("map_node", "//tmp/a/b/c", recursive=True)
        link("//tmp/a/b/c", "//tmp/a/l1")
        create("map_node", "//tmp/r")
        link("//tmp/r", "//tmp/r/l2")
        with raises_yt_error("Failed to create link: link is cyclic"):
            link("//tmp/a/l1", "//tmp/a/b/c", force=True)
        with raises_yt_error("Failed to create link: link is cyclic"):
            link("//tmp/r/l2", "//tmp/r/l2", force=True)
        with raises_yt_error("Failed to create link: link is cyclic"):
            link("//tmp/r/l2/l2/l2", "//tmp/r/l2", force=True)
        with raises_yt_error("Failed to create link: link is cyclic"):
            create("link", "//tmp/a/b/c/d", attributes={"target_path": "//tmp/a/b/c/d"})
        with raises_yt_error("Failed to create link: link is cyclic"):
            create("link", "//tmp/a/b/c/d/e", attributes={"target_path": "//tmp/a/b/c/d/e"}, recursive=True)
        with raises_yt_error("Failed to create link: link is cyclic"):
            create("link", "//tmp/a/b/c/d/e", attributes={"target_path": "//tmp/a/b/c/d/e"}, recursive=True, force=True)

    # Test for YTADMINREQ-29192 issue.
    @authors("h0pless", "danilalexeev")
    def test_non_cyclic_link_to_link(self):
        create("table", "//tmp/t1")
        link("//tmp/t1", "//tmp/l1")
        link("//tmp/l1", "//tmp/l2")
        link("//tmp/l1", "//tmp/l2", force=True)

    @authors("babenko")
    def test_move_in_tx_with_link_yt_6610(self):
        create("map_node", "//tmp/a")
        link("//tmp/a", "//tmp/b")
        tx = start_transaction()
        set("//tmp/a/x", 1, tx=tx)
        set("//tmp/a/y", 2, tx=tx)
        assert get("//tmp/a/y", tx=tx) == 2
        assert get("//tmp/b/y", tx=tx) == 2
        move("//tmp/b/x", "//tmp/b/y", force=True, tx=tx)
        assert not exists("//tmp/b/x", tx=tx)
        assert get("//tmp/b/y", tx=tx) == 1
        commit_transaction(tx)
        assert not exists("//tmp/b/x")
        assert get("//tmp/b/y") == 1

    @authors("danilalexeev")
    def test_invalid_link_path_yt_23838(self):
        # Must not crash.
        error_message = "Expected \"literal\" in YPath but found end-of-string"
        with raises_yt_error("Node //tmp has no child with key \"l\"" if not self.ENABLE_TMP_ROOTSTOCK else error_message):
            link("//tmp", "//tmp/l/")
        with raises_yt_error(error_message):
            link("//tmp", "//tmp/l/", recursive=True)

    @authors("babenko", "danilalexeev")
    def test_resolve_suppress_via_object_id_yt_6694(self):
        create("map_node", "//tmp/a")
        link("//tmp/a", "//tmp/b")
        id = get("//tmp/b&/@id")
        assert get("//tmp/b/@type") == "map_node"
        assert get("//tmp/b&/@type") == "link"
        assert get("#{0}/@type".format(id)) == "map_node"
        assert get("#{0}&/@type".format(id)) == "link"

    @authors("kiselyovp")
    def test_escaped_symbols(self):
        with raises_yt_error("Unexpected .* of type .*"):
            create("map_node", "//tmp/special@&*[{symbols")
        path = r"//tmp/special\\\/\@\&\*\[\{symbols"
        create("string_node", path)
        set(path, "abacaba")
        assert exists(path)
        assert r"special\/@&*[{symbols" in ls("//tmp")
        assert get(path) == "abacaba"
        set(path + "/@attr", 42)
        assert get(path + "/@attr") == 42

        move(path, "//tmp/string_node")
        assert not exists(path)
        assert exists("//tmp/string_node")

    @authors("babenko")
    def test_access_stat1(self):
        create("map_node", "//tmp/d")
        time.sleep(1)
        c1 = get("//tmp/d/@access_counter")
        time.sleep(1)
        c2 = get("//tmp/d/@access_counter")
        assert c2 == c1

    @authors("babenko", "ignat")
    def test_access_stat2(self):
        create("map_node", "//tmp/d")
        time.sleep(1)
        c1 = get("//tmp/d/@access_counter")
        tx = start_transaction()
        lock("//tmp/d", mode="snapshot", tx=tx)
        time.sleep(1)
        c2 = get("//tmp/d/@access_counter", tx=tx)
        assert c2 == c1 + 1

    @authors("babenko", "ignat")
    def test_access_stat3(self):
        create("map_node", "//tmp/d")
        time.sleep(1)
        c1 = get("//tmp/d/@access_counter")
        get("//tmp/d/@")
        time.sleep(1)
        c2 = get("//tmp/d/@access_counter")
        assert c1 == c2

    @authors("babenko", "ignat")
    def test_access_stat4(self):
        create("map_node", "//tmp/d")
        time.sleep(1)
        c1 = get("//tmp/d/@access_counter")
        assert exists("//tmp/d")
        time.sleep(1)
        c2 = get("//tmp/d/@access_counter")
        assert c1 == c2

    @authors("babenko", "ignat")
    def test_access_stat5(self):
        create("map_node", "//tmp/d")
        time.sleep(1)
        c1 = get("//tmp/d/@access_counter")
        assert exists("//tmp/d/@id")
        time.sleep(1)
        c2 = get("//tmp/d/@access_counter")
        assert c1 == c2

    @authors("babenko", "ignat")
    def test_access_stat6(self):
        create("map_node", "//tmp/d")
        time.sleep(1)
        c1 = get("//tmp/d/@access_counter")
        ls("//tmp/d/@")
        time.sleep(1)
        c2 = get("//tmp/d/@access_counter")
        assert c1 == c2

    @authors("babenko", "ignat")
    def test_access_stat7(self):
        create("map_node", "//tmp/d")
        time.sleep(1)
        c1 = get("//tmp/d/@access_counter")
        ls("//tmp/d")
        time.sleep(1)
        c2 = get("//tmp/d/@access_counter")
        assert c2 == c1 + 1

    @authors("babenko", "ignat")
    def test_access_stat8(self):
        create("table", "//tmp/t")
        assert get("//tmp/t/@access_time") == get("//tmp/t/@creation_time")

    @authors("babenko", "ignat")
    def test_access_stat9(self):
        create("table", "//tmp/t1")
        copy("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t2/@access_time") == get("//tmp/t2/@creation_time")

    @authors("cherepashka")
    def test_access_time_in_copy(self):
        create("table", "//tmp/t1")
        creation_time = get("//tmp/t1/@access_time")
        copy("//tmp/t1", "//tmp/t2")
        time.sleep(1)
        assert get("//tmp/t1/@access_time") > creation_time

    @authors("babenko", "ignat")
    def test_access_stat_suppress1(self):
        create("map_node", "//tmp/d")
        time.sleep(1)
        c1 = get("//tmp/d/@access_counter")
        get("//tmp/d", suppress_access_tracking=True)
        time.sleep(1)
        c2 = get("//tmp/d/@access_counter")
        assert c1 == c2

    @authors("babenko", "ignat")
    def test_access_stat_suppress2(self):
        create("map_node", "//tmp/d")
        time.sleep(1)
        c1 = get("//tmp/d/@access_counter")
        ls("//tmp/d", suppress_access_tracking=True)
        time.sleep(1)
        c2 = get("//tmp/d/@access_counter")
        assert c1 == c2

    @authors("babenko", "ignat", "h0pless")
    def test_access_stat_suppress3(self):
        create("table", "//tmp/t")
        time.sleep(1)
        c1 = get("//tmp/t/@access_counter")

        read_table("//tmp/t", table_reader={"suppress_access_tracking": True})
        time.sleep(1)
        assert c1 == get("//tmp/t/@access_counter")

        read_table("//tmp/t", suppress_access_tracking=True)
        time.sleep(1)
        assert c1 == get("//tmp/t/@access_counter")

        read_table("//tmp/t")
        time.sleep(1)
        assert c1 != get("//tmp/t/@access_counter")

    @authors("babenko", "ignat")
    def test_access_stat_suppress4(self):
        time.sleep(1)
        create("file", "//tmp/f")
        c1 = get("//tmp/f/@access_counter")
        read_file("//tmp/f", suppress_access_tracking=True)
        time.sleep(1)
        c2 = get("//tmp/f/@access_counter")
        assert c1 == c2

    @authors("babenko")
    def test_modification_suppress1(self):
        create("map_node", "//tmp/m")
        time.sleep(1)
        time1 = get("//tmp/m/@modification_time")
        set("//tmp/m/@x", 1, suppress_modification_tracking=True)
        time.sleep(1)
        time2 = get("//tmp/m/@modification_time")
        assert time1 == time2

    @authors("babenko", "ignat", "danilalexeev")
    def test_chunk_maps(self):
        gc_collect()
        assert get("//sys/chunks/@count") == 0
        assert get("//sys/underreplicated_chunks/@count") == 0
        assert get("//sys/overreplicated_chunks/@count") == 0
        assert get("//sys/unexpected_overreplicated_chunks/@count") == 0
        assert get("//sys/replica_temporarily_unavailable_chunks/@count") == 0

    @authors("ignat")
    def test_list_attributes(self):
        create("map_node", "//tmp/map", attributes={"user_attr1": 10})
        set("//tmp/map/@user_attr2", "abc")
        assert sorted(get("//tmp/map/@user_attribute_keys")) == sorted(["user_attr1", "user_attr2"])
        assert get("//tmp/map/@user_attributes") == {
            "user_attr1": 10,
            "user_attr2": "abc",
        }

        create("table", "//tmp/table")
        assert get("//tmp/table/@user_attribute_keys") == []
        assert get("//tmp/table/@user_attributes") == {}

        create("file", "//tmp/file")
        assert get("//tmp/file/@user_attribute_keys") == []
        assert get("//tmp/file/@user_attributes") == {}

    @authors("babenko")
    def test_opaque_attribute_keys(self):
        create("table", "//tmp/t")
        assert "compression_statistics" in get("//tmp/t/@opaque_attribute_keys")

    @authors("ignat")
    def test_boolean(self):
        yson_format = yson.loads(b"yson")
        set("//tmp/boolean", b"%true", is_raw=True)
        assert get("//tmp/boolean/@type") == "boolean_node"
        assert get("//tmp/boolean", output_format=yson_format)

    @authors("lukyan")
    def test_uint64(self):
        yson_format = yson.loads(b"yson")
        set("//tmp/my_uint", b"123456u", is_raw=True)
        assert get("//tmp/my_uint/@type") == "uint64_node"
        assert get("//tmp/my_uint", output_format=yson_format) == 123456

    @authors("babenko", "ignat")
    def test_map_node_children_limit(self):
        set("//sys/@config/cypress_manager/max_node_child_count", 100)
        create("map_node", "//tmp/test_node")
        for i in range(100):
            create("map_node", "//tmp/test_node/" + str(i))
        with raises_yt_error("Composite node .* is not allowed to contain more than .* items"):
            create("map_node", "//tmp/test_node/100")

    @authors("babenko")
    def test_string_node_length_limit(self):
        set("//sys/@config/cypress_manager/max_string_node_length", 300)
        set("//tmp/test_node", "x" * 300)
        remove("//tmp/test_node")

        with raises_yt_error("String node length limit exceeded"):
            set("//tmp/test_node", "x" * 301)

        with raises_yt_error("String node length limit exceeded"):
            set("//tmp/test_node", {"key": "x" * 301})

    @authors("babenko")
    def test_attribute_size_limit(self):
        set("//sys/@config/cypress_manager/max_attribute_size", 300)
        set("//tmp/test_node", {})

        # The limit is 300 but this is for binary YSON.
        set("//tmp/test_node/@test_attr", "x" * 290)

        with raises_yt_error("Attribute size limit exceeded"):
            # This must definitely exceed the limit of 300.
            set("//tmp/test_node/@test_attr", "x" * 301)

    @authors("babenko")
    def test_map_node_key_length_limits(self):
        set("//sys/@config/cypress_manager/max_map_node_key_length", 300)
        set("//tmp/" + "a" * 300, 0)
        with raises_yt_error(code=yt_error_codes.MaxKeyLengthViolation):
            set("//tmp/" + "a" * 301, 0)

    @authors("babenko")
    def test_invalid_external_cell_bias(self):
        with raises_yt_error(".* must be in range .*"):
            create("table", "//tmp/t", attributes={"external_cell_bias": -1.0})
        with raises_yt_error(".* must be in range .*"):
            create("table", "//tmp/t", attributes={"external_cell_bias": 100.0})

    @authors("babenko")
    def test_expiration_time_validation(self):
        create("table", "//tmp/t")
        with raises_yt_error("Error setting builtin attribute"):
            set("//tmp/t/@expiration_time", "hello")

    @authors("babenko")
    @pytest.mark.parametrize("expiration", [("expiration_time", str(get_current_time())), ("expiration_timeout", 3600000)])
    def test_expiration_change_requires_remove_permission_failure(self, expiration):
        create_user("u")
        create("table", "//tmp/t")
        set(
            "//tmp/t/@acl",
            [make_ace("allow", "u", "write"), make_ace("deny", "u", "remove")],
        )
        with raises_yt_error("Access denied"):
            set(
                "//tmp/t/@" + expiration[0],
                expiration[1],
                authenticated_user="u",
            )

    @authors("babenko")
    @pytest.mark.parametrize("expiration", [("expiration_time", str(get_current_time() + timedelta(days=1))), ("expiration_timeout", 3600000)])
    def test_expiration_reset_requires_write_permission_success(self, expiration):
        create_user("u")
        create(
            "table",
            "//tmp/t",
            attributes={expiration[0]: expiration[1]},
        )
        set(
            "//tmp/t/@acl",
            [make_ace("allow", "u", "write"), make_ace("deny", "u", "remove")],
        )
        remove("//tmp/t/@" + expiration[0], authenticated_user="u")

    @authors("babenko")
    @pytest.mark.parametrize("expiration", [("expiration_time", str(get_current_time() + timedelta(days=1))), ("expiration_timeout", 3600000)])
    def test_expiration_reset_requires_write_permission_failure(self, expiration):
        create_user("u")
        create(
            "table",
            "//tmp/t",
            attributes={expiration[0]: expiration[1]},
        )
        set("//tmp/t/@acl", [make_ace("deny", "u", "write")])
        with raises_yt_error("Access denied"):
            remove("//tmp/t/@" + expiration[0], authenticated_user="u")

    @authors("babenko")
    def test_expiration_time_change(self):
        create(
            "table",
            "//tmp/t",
            attributes={"expiration_time": "2030-04-03T21:25:29.000000Z"},
        )
        assert get("//tmp/t/@expiration_time") == "2030-04-03T21:25:29.000000Z"
        remove("//tmp/t/@expiration_time")
        assert not exists("//tmp/t/@expiration_time")

    @authors("babenko")
    def test_expiration_time_can_be_set_upon_construction1(self):
        create_user("u")
        create(
            "table",
            "//tmp/t",
            attributes={"expiration_time": str(get_current_time())},
            authenticated_user="u",
        )
        wait(lambda: not exists("//tmp/t"))

    @authors("babenko")
    def test_expiration_time_can_be_set_upon_construction2(self):
        create(
            "table",
            "//tmp/t",
            attributes={"expiration_time": str(get_current_time() + timedelta(seconds=10.0))},
        )
        time.sleep(1)
        assert exists("//tmp/t")

    @authors("babenko")
    def test_expiration_time_can_be_set_upon_construction3(self):
        tx = start_transaction()
        create(
            "table",
            "//tmp/t",
            attributes={"expiration_time": str(get_current_time())},
            tx=tx,
        )
        time.sleep(1)
        assert not exists("//tmp/t")
        assert exists("//tmp/t", tx=tx)
        commit_transaction(tx)
        time.sleep(1)
        assert not exists("//tmp/t")

    @authors("babenko")
    def test_expiration_time_removal(self):
        create("table", "//tmp/t", attributes={"expiration_time": str(get_current_time())})
        time.sleep(1)
        assert not exists("//tmp/t")

    @authors("babenko", "shakurov")
    def test_expiration_time_lock_conflict(self):
        create("table", "//tmp/t")
        tx = start_transaction()
        lock("//tmp/t", tx=tx)
        with raises_yt_error("Cannot take lock for attribute .* of node .* since this attribute is locked by concurrent transaction .*"):
            set("//tmp/t/@expiration_time", str(get_current_time()))
        unlock("//tmp/t", tx=tx)
        set("//tmp/t/@expiration_time", str(get_current_time()))
        time.sleep(1)
        assert not exists("//tmp/t")

    @authors("babenko")
    def test_expiration_time_wait_for_parent_locks_released(self):
        create("table", "//tmp/x/t", recursive=True)
        tx = start_transaction()
        lock("//tmp/x", tx=tx)
        set("//tmp/x/t/@expiration_time", str(get_current_time()))
        time.sleep(1)
        assert exists("//tmp/x/t")
        abort_transaction(tx)
        time.sleep(1)
        wait(lambda: not exists("//tmp/x/t"))

    @authors("babenko")
    def test_expiration_time_wait_for_locks_released_recursive(self):
        create("map_node", "//tmp/m")
        create("table", "//tmp/m/t")
        tx = start_transaction()
        lock("//tmp/m/t", tx=tx)
        set("//tmp/m/@expiration_time", str(get_current_time()))
        time.sleep(1)
        assert exists("//tmp/m")
        abort_transaction(tx)
        time.sleep(1)
        assert not exists("//tmp/m")

    @authors("babenko")
    def test_expiration_time_dont_wait_for_snapshot_locks(self):
        create("table", "//tmp/t")
        tx = start_transaction()
        lock("//tmp/t", tx=tx, mode="snapshot")
        set("//tmp/t/@expiration_time", str(get_current_time()))
        time.sleep(1)
        assert not exists("//tmp/t")

    @authors("babenko")
    def test_no_expiration_time_for_root(self):
        with raises_yt_error("Cannot set"):
            set("//@expiration_time", str(get_current_time()))

    @authors("koloshmet")
    @pytest.mark.parametrize("expire_on_timeout_first", [False, True])
    def test_expiration_user_root(self, expire_on_timeout_first):
        set("//sys/@config/cypress_manager/expiration_backoff_time", 1000)
        set("//sys/@config/cypress_manager/enable_authorized_expiration", True)

        time_delta = 2
        timeout = 2000

        expiration_time = {"expiration_time": str(get_current_time() + timedelta(seconds=time_delta))}
        expiration_timeout = {"expiration_timeout": timeout}

        create(
            "table",
            "//tmp/t",
            attributes=expiration_timeout if expire_on_timeout_first else expiration_time,
        )

        if expire_on_timeout_first:
            assert get("//tmp/t/@expiration_timeout_user") == "root"
        else:
            assert get("//tmp/t/@expiration_time_user") == "root"
        time.sleep(3)
        assert not exists("//tmp/t")

    @authors("koloshmet")
    @pytest.mark.parametrize("expire_on_timeout_first", [False, True])
    def test_expiration_users(self, expire_on_timeout_first):
        set("//sys/@config/cypress_manager/expiration_backoff_time", 1000)
        set("//sys/@config/cypress_manager/expiration_attempt_persist_period", 1000)
        set("//sys/@config/cypress_manager/enable_authorized_expiration", True)

        time_delta = 100 if expire_on_timeout_first else 5
        timeout = 5000 if expire_on_timeout_first else 2000

        create_user("u1")
        create_user("u2")
        create(
            "table",
            "//tmp/t",
            attributes={"expiration_time": str(get_current_time() + timedelta(seconds=time_delta))},
            authenticated_user="u1",
        )
        set("//tmp/t/@expiration_timeout", timeout, authenticated_user="u2")
        set("//tmp/t/@acl", [make_ace("deny", "u2", "remove")])
        assert get("//tmp/t/@expiration_time_user") == "u1"
        assert get("//tmp/t/@expiration_timeout_user") == "u2"
        if expire_on_timeout_first:
            with pytest.raises(WaitFailed):
                wait(lambda: not exists("//tmp/t"), timeout=20, sleep_backoff=5)
        else:
            wait(lambda: not exists("//tmp/t"), timeout=20, sleep_backoff=5)

    @authors("koloshmet")
    def test_expiration_user_set_yson(self):
        set("//sys/@config/cypress_manager/expiration_backoff_time", 1000)
        set("//sys/@config/cypress_manager/enable_authorized_expiration", True)

        create_user("u")

        time_delta = 10
        timeout = 10000

        expiration_time = {"expiration_time": str(get_current_time() + timedelta(seconds=time_delta))}
        expiration_timeout = {"expiration_timeout": timeout}

        create(
            "table",
            "//tmp/t1",
            attributes=expiration_timeout,
            authenticated_user="u",
        )
        create(
            "table",
            "//tmp/t2",
            attributes=expiration_time,
            authenticated_user="u",
        )

        set(
            "//tmp/t1/@",
            expiration_time,
            authenticated_user="u",
        )
        set(
            "//tmp/t2/@",
            expiration_timeout,
            authenticated_user="u",
        )

        assert exists("//tmp/t1/@expiration_time")
        assert exists("//tmp/t2/@expiration_timeout")

        set(
            "//tmp/t1/@",
            expiration_time,
        )
        set(
            "//tmp/t2/@",
            expiration_timeout,
        )

        assert exists("//tmp/t1/@expiration_time")
        assert exists("//tmp/t2/@expiration_timeout")

    @authors("koloshmet")
    def test_expiration_users_in_depth(self):
        set("//sys/@config/cypress_manager/expiration_backoff_time", 1000)
        set("//sys/@config/cypress_manager/expiration_attempt_persist_period", 1000)
        set("//sys/@config/cypress_manager/enable_authorized_expiration", True)

        timeout = 2500

        create_user("u1")
        create_user("u2")
        create(
            "map_node",
            "//tmp/dir",
            authenticated_user="u1",
        )
        create(
            "table",
            "//tmp/dir/t",
            authenticated_user="u1",
        )
        set("//tmp/dir/@expiration_timeout", timeout, authenticated_user="u2")
        set("//tmp/dir/t/@acl", [make_ace("deny", "u2", "remove")])

        with pytest.raises(WaitFailed):
            wait(lambda: not exists("//tmp/dir"), timeout=20, sleep_backoff=10)
        assert not exists("//tmp/dir/@expiration_timeout") == "u2"

    @authors("koloshmet")
    def test_expiration_users_allow(self):
        set("//sys/@config/cypress_manager/expiration_backoff_time", 1000)
        set("//sys/@config/cypress_manager/expiration_attempt_persist_period", 1000)
        set("//sys/@config/cypress_manager/enable_authorized_expiration", True)

        timeout = 2000

        create_user("u1")
        create_user("u2")
        create(
            "table",
            "//tmp/t",
            authenticated_user="u1",
        )
        set("//tmp/t/@expiration_timeout", timeout, authenticated_user="u2")
        set("//tmp/t/@acl", [make_ace("deny", "u2", "remove")])
        assert get("//tmp/t/@expiration_timeout_user") == "u2"

        time.sleep(5)
        set("//tmp/t/@acl", [make_ace("allow", "u2", "remove")])
        time.sleep(3)
        assert not exists("//tmp/t")

    @authors("koloshmet")
    @pytest.mark.parametrize("expire_on_timeout_first", [False, True])
    def test_drop_expiration_user(self, expire_on_timeout_first):
        set("//sys/@config/cypress_manager/expiration_backoff_time", 1000)
        set("//sys/@config/cypress_manager/expiration_attempt_persist_period", 1000)
        set("//sys/@config/cypress_manager/enable_authorized_expiration", True)

        time_delta = 2
        timeout = 2000

        create_user("u1")
        create_user("u2")

        create(
            "table",
            "//tmp/t",
            authenticated_user="u1",
        )
        if expire_on_timeout_first:
            set("//tmp/t/@expiration_timeout", timeout, authenticated_user="u2")
        else:
            set("//tmp/t/@expiration_time", str(get_current_time() + timedelta(seconds=time_delta)), authenticated_user="u2")

        set("//tmp/t/@acl", [make_ace("deny", "u2", "remove")])

        with pytest.raises(WaitFailed):
            wait(lambda: not exists("//tmp/t"), timeout=30, sleep_backoff=5)

        assert not exists("//tmp/t/@expiration_time")
        assert not exists("//tmp/t/@expiration_time_user")
        assert not exists("//tmp/t/@expiration_timeout")
        assert not exists("//tmp/t/@expiration_timeout_user")
        if expire_on_timeout_first:
            assert not exists("//tmp/t/@expiration_time_last_reset_time")
            assert exists("//tmp/t/@expiration_timeout_last_reset_time")
        else:
            assert exists("//tmp/t/@expiration_time_last_reset_time")
            assert not exists("//tmp/t/@expiration_timeout_last_reset_time")

    @authors("koloshmet")
    def test_drop_expiration_user_with_restarts(self):
        set("//sys/@config/cypress_manager/expiration_backoff_time", 200)
        set("//sys/@config/cypress_manager/expiration_attempt_persist_period", 100)
        set("//sys/@config/cypress_manager/expiration_attempt_limit", 1000)
        set("//sys/@config/cypress_manager/enable_authorized_expiration", True)

        create_user("u1")
        create_user("u2")

        create(
            "table",
            "//tmp/t",
            authenticated_user="u1",
        )
        # The expiration time is set slightly in the future so that the ACL
        # below is in place by the time the expiration tracker first tries to
        # remove the node.
        set(
            "//tmp/t/@expiration_time",
            str(get_current_time() + timedelta(seconds=2)),
            authenticated_user="u2")
        set("//tmp/t/@acl", [make_ace("deny", "u2", "remove")])

        # Accumulate enough failed attempts that any plausible value not coming
        # from the snapshot post-restart will be strictly smaller.
        threshold = 5
        wait(lambda: get("//tmp/t/@failed_expiration_attempts").get("u2", 0) >= threshold)
        before = get("//tmp/t/@failed_expiration_attempts")["u2"]

        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        # The counter cannot decrease across a restart unless persistence is
        # broken - extra attempts may fire post-restart, but the value must not
        # drop below what we persisted.
        wait(lambda: get("//tmp/t/@failed_expiration_attempts").get("u2", 0) >= before)
        assert exists("//tmp/t/@expiration_time")
        assert exists("//tmp/t/@expiration_time_user")

        # Lower the limit; the next attempt must trip it and drop the expiration.
        set("//sys/@config/cypress_manager/expiration_attempt_limit", before)
        wait(lambda: not exists("//tmp/t/@expiration_time"))
        assert not exists("//tmp/t/@expiration_time_user")
        assert exists("//tmp/t/@expiration_time_last_reset_time")

    @authors("koloshmet")
    @pytest.mark.parametrize("expire_on_timeout_first", [False, True])
    def test_drop_expiration_time_and_timeout_user(self, expire_on_timeout_first):
        set("//sys/@config/cypress_manager/expiration_backoff_time", 1000)
        set("//sys/@config/cypress_manager/expiration_attempt_persist_period", 1000)
        set("//sys/@config/cypress_manager/enable_authorized_expiration", True)

        create_user("u1")
        create_user("u2")
        create_user("u3")

        create(
            "table",
            "//tmp/t",
            authenticated_user="u1"
        )

        expiration_delay = timedelta(days=1)
        set("//tmp/t/@expiration_timeout", int(expiration_delay.total_seconds() * 1000), authenticated_user="u2")
        set("//tmp/t/@expiration_time", str(get_current_time() + expiration_delay), authenticated_user="u3")

        def trigger_expiration(kind):
            set("//tmp/t/@acl", [])
            tx = start_transaction()
            if kind == "time":
                set("//tmp/t/@expiration_time", str(get_current_time() - timedelta(seconds=1)), tx=tx, authenticated_user="u3")
            else:
                set("//tmp/t/@expiration_timeout", 1, tx=tx, authenticated_user="u2")
            set("//tmp/t/@acl", [make_ace("deny", ["u2", "u3"], "remove")])
            commit_transaction(tx)

        def get_expiration_attributes():
            return get("//tmp/t/@", attributes=[
                f"expiration_{kind}{suffix}"
                for kind in ("time", "timeout")
                for suffix in ("", "_user", "_last_reset_time")
            ], suppress_expiration_timeout_renewal=True)

        first, second = ("timeout", "time") if expire_on_timeout_first else ("time", "timeout")
        trigger_expiration(first)
        expected_attributes = {
            f"expiration_{first}_last_reset_time",
            f"expiration_{second}",
            f"expiration_{second}_user",
        }
        wait(lambda: get_expiration_attributes().keys() == expected_attributes)

        trigger_expiration(second)
        wait(lambda: get_expiration_attributes().keys() == {
            "expiration_time_last_reset_time",
            "expiration_timeout_last_reset_time",
        })
        assert exists("//tmp/t", suppress_expiration_timeout_renewal=True)

    @authors("koloshmet")
    def test_drop_expiration_remove_user(self):
        set("//sys/@config/cypress_manager/expiration_backoff_time", 1000)
        set("//sys/@config/cypress_manager/expiration_attempt_persist_period", 1000)
        set("//sys/@config/cypress_manager/enable_authorized_expiration", True)

        timeout = 2000

        create_user("u1")
        create_user("u2")
        create(
            "table",
            "//tmp/t",
            authenticated_user="u1",
        )
        start = time.time()
        set("//tmp/t/@expiration_timeout", timeout, authenticated_user="u2")
        set("//tmp/t/@acl", [make_ace("deny", "u2", "remove")])
        assert get("//tmp/t/@expiration_timeout_user") == "u2"

        remove_user("u2")

        assert time.time() > start + 2

        assert not exists("//tmp/t/@expiration_timeout_user")
        assert not exists("//tmp/t/@expiration_timeout")
        assert exists("//tmp/t/@expiration_timeout_last_reset_time")

    @authors("theevilbird")
    def test_expiration_arming_time(self):
        create("table", "//tmp/t1")
        assert not exists("//tmp/t1/@expiration_time_arming_time")
        assert not exists("//tmp/t1/@expiration_timeout_arming_time")

        current_time1 = get_current_time()
        set("//tmp/t1/@expiration_time", str(get_current_time() + timedelta(seconds=20)))
        assert current_time1 < parse_yt_time(get("//tmp/t1/@expiration_time_arming_time")) < current_time1 + timedelta(seconds=2)

        create("table", "//tmp/t2")
        current_time2 = get_current_time()
        set("//tmp/t2/@expiration_timeout", 20000)
        assert current_time2 < parse_yt_time(get("//tmp/t2/@expiration_timeout_arming_time")) < current_time2 + timedelta(seconds=2)

        current_time3 = get_current_time()
        create("table", "//tmp/t3", attributes={"expiration_time": str(get_current_time() + timedelta(seconds=20000))})
        assert current_time3 < parse_yt_time(get("//tmp/t3/@expiration_time_arming_time")) < current_time3 + timedelta(seconds=2)

        current_time4 = get_current_time()
        create("table", "//tmp/t4", attributes={"expiration_timeout": 20000})
        assert current_time4 < parse_yt_time(get("//tmp/t4/@expiration_timeout_arming_time")) < current_time4 + timedelta(seconds=2)

        time.sleep(3)
        current_time1_2 = get_current_time()
        set("//tmp/t1/@expiration_timeout", 10000)
        assert current_time1 < parse_yt_time(get("//tmp/t1/@expiration_time_arming_time")) < current_time1 + timedelta(seconds=2)
        assert current_time1_2 < parse_yt_time(get("//tmp/t1/@expiration_timeout_arming_time")) < current_time1_2 + timedelta(seconds=2)

        current_time2_2 = get_current_time()
        set("//tmp/t2/@expiration_time", str(get_current_time() + timedelta(seconds=10)))
        assert current_time2 < parse_yt_time(get("//tmp/t2/@expiration_timeout_arming_time")) < current_time2 + timedelta(seconds=2)
        assert current_time2_2 < parse_yt_time(get("//tmp/t2/@expiration_time_arming_time")) < current_time2_2 + timedelta(seconds=2)

    @authors("shakurov")
    @pytest.mark.parametrize("authorized", [False, True])
    def test_expiration_time_versioning1(self, authorized):
        auth_user1, auth_user2 = ("u1", "u2") if authorized else (None, None)
        if authorized:
            create_user(auth_user1)
            create_user(auth_user2)

        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_time": "2030-03-07T13:18:55.000000Z"},
            authenticated_user=auth_user1,
        )

        tx = start_transaction()

        set("//tmp/t1/@expiration_time", "2031-03-07T13:18:55.000000Z", tx=tx, authenticated_user=auth_user2)

        assert get("//tmp/t1/@expiration_time") == "2030-03-07T13:18:55.000000Z"
        assert get("//tmp/t1/@expiration_time", tx=tx) == "2031-03-07T13:18:55.000000Z"
        if authorized:
            assert get("//tmp/t1/@expiration_time_user") == auth_user1
            assert get("//tmp/t1/@expiration_time_user", tx=tx) == auth_user2

        commit_transaction(tx)

        assert get("//tmp/t1/@expiration_time") == "2031-03-07T13:18:55.000000Z"
        if authorized:
            assert get("//tmp/t1/@expiration_time_user") == auth_user2

    @authors("shakurov")
    @pytest.mark.parametrize("authorized", [False, True])
    def test_expiration_time_versioning2(self, authorized):
        auth_user = "u1" if authorized else None
        if authorized:
            create_user(auth_user)

        create("table", "//tmp/t1")

        tx = start_transaction()

        set("//tmp/t1/@expiration_time", "2030-03-07T13:18:55.000000Z", tx=tx, authenticated_user=auth_user)

        assert get("//tmp/t1/@expiration_time", tx=tx) == "2030-03-07T13:18:55.000000Z"
        if authorized:
            assert get("//tmp/t1/@expiration_time_user", tx=tx) == auth_user
        assert not exists("//tmp/t1/@expiration_time")

        commit_transaction(tx)

        assert get("//tmp/t1/@expiration_time") == "2030-03-07T13:18:55.000000Z"
        if authorized:
            assert get("//tmp/t1/@expiration_time_user") == auth_user

    @authors("shakurov")
    @pytest.mark.parametrize("authorized", [False, True])
    def test_expiration_time_versioning3(self, authorized):
        auth_user1, auth_user2 = ("u1", "u2") if authorized else (None, None)
        if authorized:
            create_user(auth_user1)
            create_user(auth_user2)

        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_time": "2030-03-07T13:18:55.000000Z"},
            authenticated_user=auth_user1,
        )

        tx = start_transaction()
        set("//tmp/t1/@expiration_time", "2031-03-07T13:18:55.000000Z", tx=tx, authenticated_user=auth_user2)

        assert get("//tmp/t1/@expiration_time") == "2030-03-07T13:18:55.000000Z"
        assert get("//tmp/t1/@expiration_time", tx=tx) == "2031-03-07T13:18:55.000000Z"
        if authorized:
            assert get("//tmp/t1/@expiration_time_user") == auth_user1
            assert get("//tmp/t1/@expiration_time_user", tx=tx) == auth_user2

        remove("//tmp/t1/@expiration_time", tx=tx)

        assert get("//tmp/t1/@expiration_time") == "2030-03-07T13:18:55.000000Z"
        assert not exists("//tmp/t1/@expiration_time", tx=tx)
        if authorized:
            assert get("//tmp/t1/@expiration_time_user") == auth_user1
            assert not exists("//tmp/t1/@expiration_time_user", tx=tx)

        commit_transaction(tx)

        assert not exists("//tmp/t1/@expiration_time")
        if authorized:
            assert not exists("//tmp/t1/@expiration_time_user")

    @authors("shakurov")
    def test_expiration_time_versioning4(self):
        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_time": "2030-03-07T13:18:55.000000Z"},
        )

        tx1 = start_transaction()
        set("//tmp/t1/@expiration_time", "2031-03-07T13:18:55.000000Z", tx=tx1)

        assert get("//tmp/t1/@expiration_time") == "2030-03-07T13:18:55.000000Z"
        assert get("//tmp/t1/@expiration_time", tx=tx1) == "2031-03-07T13:18:55.000000Z"

        remove("//tmp/t1/@expiration_time", tx=tx1)

        tx2 = start_transaction(tx=tx1)
        set("//tmp/t1/@expiration_time", "2032-03-07T13:18:55.000000Z", tx=tx2)

        assert get("//tmp/t1/@expiration_time") == "2030-03-07T13:18:55.000000Z"
        assert not exists("//tmp/t1/@expiration_time", tx=tx1)
        assert get("//tmp/t1/@expiration_time", tx=tx2) == "2032-03-07T13:18:55.000000Z"

        remove("//tmp/t1/@expiration_time", tx=tx2)

        assert get("//tmp/t1/@expiration_time") == "2030-03-07T13:18:55.000000Z"
        assert not exists("//tmp/t1/@expiration_time", tx=tx1)
        assert not exists("//tmp/t1/@expiration_time", tx=tx2)

        commit_transaction(tx2)
        commit_transaction(tx1)

        assert not exists("//tmp/t1/@expiration_time")

    @authors("shakurov")
    def test_expiration_time_versioning5(self):
        tx = start_transaction()
        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_time": str(get_current_time())},
            tx=tx,
        )
        time.sleep(1)
        assert exists("//tmp/t1", tx=tx)
        commit_transaction(tx)
        time.sleep(1)
        assert not exists("//tmp/t1")

    @authors("h0pless")
    @with_additional_threads
    def test_expiration_time_lag_profiling(self):
        # Portals and scions make this test uselessly complicated.
        if self.ENABLE_TMP_PORTAL or self.ENABLE_TMP_ROOTSTOCK:
            pytest.skip()

        set("//sys/@config/cypress_manager/max_expired_nodes_removals_per_commit", 1)
        set("//sys/@config/cypress_manager/expiration_backoff_time", 0)
        tx = start_transaction()
        create(
            "table",
            "//tmp/table",
            attributes={"expiration_time": str(get_current_time() + timedelta(seconds=3.0))},
        )
        lock("//tmp/table", tx=tx, mode="exclusive")

        create(
            "table",
            "//tmp/other_table",
            attributes={"expiration_time": str(get_current_time() + timedelta(seconds=3.0))},
        )
        lock("//tmp/other_table", tx=tx, mode="exclusive")

        leader_address = get_active_primary_master_leader_address(self)
        leader_profiler = profiler_factory().at_primary_master(leader_address)
        gauge = leader_profiler.gauge("expiration_tracker/expiration_time_lag")

        def wait_for_counter_to_change():
            wait(lambda: gauge.get() > 0, ignore_exceptions=True)
        checker = self.spawn_additional_thread(name="wait for profiling counter to change",
                                               target=wait_for_counter_to_change)

        # Both tables should exceed it's expiration time by now, and only 1 table processed at a time,
        # the other one should be lagging behind.
        time.sleep(5)
        assert exists("//tmp/table")
        assert exists("//tmp/other_table")

        checker.join()

    @authors("babenko")
    def test_copy_preserve_expiration_time(self):
        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_time": str(get_current_time() + timedelta(days=1))},
        )
        copy("//tmp/t1", "//tmp/t2", preserve_expiration_time=True)
        assert get("//tmp/t2/@expiration_time") == get("//tmp/t1/@expiration_time")

    @authors("koloshmet")
    def test_copy_preserve_expiration_time_authorized(self):
        auth_user1, auth_user2 = ("u1", "u2")
        create_user(auth_user1)
        create_user(auth_user2)

        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_time": str(get_current_time() + timedelta(days=1))},
            authenticated_user=auth_user1,
        )
        copy("//tmp/t1", "//tmp/t2", preserve_expiration_time=True, authenticated_user=auth_user2)
        assert get("//tmp/t2/@expiration_time") == get("//tmp/t1/@expiration_time")
        assert get("//tmp/t2/@expiration_time_user") == auth_user2

    @authors("babenko")
    def test_copy_dont_preserve_expiration_time(self):
        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_time": str(get_current_time() + timedelta(days=1))},
        )
        copy("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t2/@", attributes=["expiration_time", "expiration_time_user"]) == {}

    @authors("koloshmet")
    def test_copy_dont_preserve_expiration_time_authorized(self):
        auth_user1, auth_user2 = ("u1", "u2")
        create_user(auth_user1)
        create_user(auth_user2)

        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_time": str(get_current_time() + timedelta(days=1))},
            authenticated_user=auth_user1,
        )
        copy("//tmp/t1", "//tmp/t2", authenticated_user=auth_user2)
        assert get("//tmp/t2/@", attributes=["expiration_time", "expiration_time_user"]) == {}

    @authors("koloshmet")
    def test_copy_preserve_expiration_timeout(self):
        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_timeout": 24 * 60 * 60 * 1000},
        )
        copy("//tmp/t1", "//tmp/t2", preserve_expiration_timeout=True)
        assert get("//tmp/t2/@expiration_timeout") == get("//tmp/t1/@expiration_timeout")

    @authors("koloshmet")
    def test_copy_preserve_expiration_timeout_authorized(self):
        auth_user1, auth_user2 = ("u1", "u2")
        create_user(auth_user1)
        create_user(auth_user2)

        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_timeout": 24 * 60 * 60 * 1000},
            authenticated_user=auth_user1,
        )
        copy("//tmp/t1", "//tmp/t2", preserve_expiration_timeout=True, authenticated_user=auth_user2)
        assert get("//tmp/t2/@expiration_timeout") == get("//tmp/t1/@expiration_timeout")
        assert get("//tmp/t2/@expiration_timeout_user") == auth_user2

    @authors("koloshmet")
    def test_copy_dont_preserve_expiration_timeout(self):
        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_timeout": 24 * 60 * 60 * 1000},
        )
        copy("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t2/@", attributes=["expiration_timeout", "expiration_timeout_user"]) == {}

    @authors("koloshmet")
    def test_copy_dont_preserve_expiration_timeout_authorized(self):
        auth_user1, auth_user2 = ("u1", "u2")
        create_user(auth_user1)
        create_user(auth_user2)

        create(
            "table",
            "//tmp/t1",
            attributes={"expiration_timeout": 24 * 60 * 60 * 1000},
            authenticated_user=auth_user1,
        )
        copy("//tmp/t1", "//tmp/t2", authenticated_user=auth_user2)
        assert get("//tmp/t2/@", attributes=["expiration_timeout", "expiration_timeout_user"]) == {}

    @authors("babenko")
    def test_copy_preserve_expiration_time_in_tx1(self):
        create("table", "//tmp/t1")
        guard_tx = start_transaction()
        lock("//tmp/t1", mode="shared", attribute_key="expiration_guard", tx=guard_tx)
        set("//tmp/t1/@expiration_time", str(get_current_time() - timedelta(seconds=1)))
        tx = start_transaction()
        copy("//tmp/t1", "//tmp/t2", preserve_expiration_time=True, tx=tx)
        assert get("//tmp/t2/@expiration_time", tx=tx) == get("//tmp/t1/@expiration_time")
        abort_transaction(guard_tx)
        wait(lambda: not exists("//tmp/t1"))
        assert exists("//tmp/t2", tx=tx)
        commit_transaction(tx)
        wait(lambda: not exists("//tmp/t2"))

    @authors("babenko")
    def test_copy_preserve_expiration_time_in_tx2(self):
        create("table", "//tmp/t1")
        tx = start_transaction()
        set(
            "//tmp/t1/@expiration_time",
            str(get_current_time() - timedelta(seconds=1)),
            tx=tx,
        )
        copy("//tmp/t1", "//tmp/t2", preserve_expiration_time=True, tx=tx)
        assert exists("//tmp/t1/@expiration_time", tx=tx)
        assert exists("//tmp/t2/@expiration_time", tx=tx)
        assert get("//tmp/t1/@expiration_time", tx=tx) == get("//tmp/t2/@expiration_time", tx=tx)
        assert exists("//tmp/t1")
        assert exists("//tmp/t1", tx=tx)
        assert exists("//tmp/t2", tx=tx)
        commit_transaction(tx)
        wait(lambda: not exists("//tmp/t1") and not exists("//tmp/t2"))

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_timeout1(self):
        create("table", "//tmp/t", attributes={"expiration_timeout": 1000})
        # Accessing a node may affect its lifetime. Hence no waiting here.
        time.sleep(2.0)
        assert not exists("//tmp/t")

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_timeout2(self):
        set("//sys/@config/cypress_manager/expiration_check_period", 200)
        set("//sys/@config/cypress_manager/statistics_flush_period", 200)

        create("table", "//tmp/t", attributes={"expiration_timeout": 2000})
        time.sleep(1.0)
        set("//tmp/t/@expiration_timeout", 1000, suppress_expiration_timeout_renewal=True)
        time.sleep(0.6)
        assert not exists("//tmp/t")

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_timeout3(self):
        create("table", "//tmp/t1", attributes={"expiration_timeout": 2000})
        create("table", "//tmp/t2", attributes={"expiration_timeout": 2000})
        time.sleep(0.5)
        set("//tmp/t2/@some_attr", "some_value")
        wait(
            lambda: not exists("//tmp/t1", suppress_expiration_timeout_renewal=True)
            and exists("//tmp/t2", suppress_expiration_timeout_renewal=True)
        )
        wait(lambda: not exists("//tmp/t2", suppress_expiration_timeout_renewal=True))

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_timeout4(self):
        create("table", "//tmp/t1", attributes={"expiration_timeout": 4000})
        for i in range(10):
            # NB: Asking if whether the node exists prolongs its life.
            assert exists("//tmp/t1")
            time.sleep(1.0)

        time.sleep(3.5)
        assert not exists("//tmp/t1")

    @authors("kvk1920", "shakurov")
    def test_expiration_timeout5(self):
        tx = start_transaction()

        create("table", "//tmp/t")
        set("//tmp/t/@expiration_timeout", 1000)

        lock("//tmp/t", tx=tx, mode="snapshot")

        time.sleep(2.0)
        assert exists("//tmp/t")

        abort_transaction(tx)

        time.sleep(2.0)
        assert not exists("//tmp/t")

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_timeout6(self):
        tx = start_transaction()

        create("table", "//tmp/t")
        lock("//tmp/t", tx=tx, mode="snapshot")

        set("//tmp/t/@expiration_timeout", 1000)

        time.sleep(2.0)
        assert exists("//tmp/t")

        abort_transaction(tx)

        time.sleep(2.0)
        assert not exists("//tmp/t")

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_timeout7(self):
        create("table", "//tmp/t", attributes={"expiration_timeout": 1000})
        set("//tmp/t/@expiration_timeout", 3000)

        time.sleep(2.0)
        assert exists("//tmp/t")

        remove("//tmp/t/@expiration_timeout")

        time.sleep(2.0)
        assert exists("//tmp/t")

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_timeout8(self):
        create("table", "//tmp/t")

        tx = start_transaction(timeout=60000)
        set("//tmp/t/@expiration_timeout", 1000, tx=tx)
        assert get("//tmp/t/@expiration_timeout", tx=tx) == 1000

        # Uncommitted expiration timeout has no effect.
        time.sleep(2.0)
        assert exists("//tmp/t")

        commit_transaction(tx)

        assert get("//tmp/t/@expiration_timeout") == 1000

        time.sleep(2.0)
        assert not exists("//tmp/t")

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_timeout_zero(self):
        # Very small - including zero timeouts - should be handled normally.
        create("table", "//tmp/t1", attributes={"expiration_timeout": 0})
        create("table", "//tmp/t2", attributes={"expiration_timeout": 10})
        create("table", "//tmp/t3")
        set("//tmp/t3/@expiration_timeout", 0)
        create("table", "//tmp/t4")
        set("//tmp/t4/@expiration_timeout", 10)
        # Accessing a node may affect its lifetime. Hence no waiting here.
        time.sleep(2.0)
        assert not exists("//tmp/t1")
        assert not exists("//tmp/t2")
        assert not exists("//tmp/t3")
        assert not exists("//tmp/t4")

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_time_and_timeout1(self):
        create(
            "table",
            "//tmp/t1",
            attributes={
                "expiration_timeout": 2000,
                "expiration_time": str(get_current_time() + timedelta(milliseconds=500)),
            },
        )
        time.sleep(1.0)
        assert not exists("//tmp/t1")

        create(
            "table",
            "//tmp/t2",
            attributes={
                "expiration_timeout": 500,
                "expiration_time": str(get_current_time() + timedelta(seconds=2)),
            },
        )
        time.sleep(1.0)
        assert not exists("//tmp/t2")

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_time_and_timeout2(self):
        create(
            "table",
            "//tmp/t1",
            attributes={
                "expiration_timeout": 400,
                "expiration_time": str(get_current_time() + timedelta(milliseconds=1500)),
            },
        )
        remove("//tmp/t1/@expiration_timeout")
        time.sleep(0.6)
        assert exists("//tmp/t1")
        time.sleep(2)
        assert not exists("//tmp/t1")

        create(
            "table",
            "//tmp/t2",
            attributes={
                "expiration_timeout": 1500,
                "expiration_time": str(get_current_time() + timedelta(milliseconds=400)),
            },
        )
        remove("//tmp/t2/@expiration_time")
        time.sleep(0.6)
        assert exists("//tmp/t2", suppress_expiration_timeout_renewal=True)
        time.sleep(1.5)
        assert not exists("//tmp/t2")

    @authors("danilalexeev")
    def test_effective_expiration_time_and_timeout(self):
        assert get("//tmp/@effective_expiration") == {"time": yson.YsonEntity(), "timeout": yson.YsonEntity()}

        create("map_node", "//tmp/m1", attributes={"expiration_time": "2044-01-01"})
        create("table", "//tmp/m1/t1")
        assert get("//tmp/m1/t1/@effective_expiration/time") == {"value": "2044-01-01T00:00:00.000000Z", "path": "//tmp/m1"}

        create("map_node", "//tmp/m2", attributes={"expiration_time": "2030-01-01"})
        create("map_node", "//tmp/m2/m2")
        create("table", "//tmp/m2/m2/t2", attributes={"expiration_time": "2044-01-01"})
        assert get("//tmp/m2/m2/t2/@effective_expiration/time") == {"value": "2030-01-01T00:00:00.000000Z", "path": "//tmp/m2"}

        create("map_node", "//tmp/m3", attributes={"expiration_timeout": 10000})
        create("table", "//tmp/m3/t3", attributes={"expiration_timeout": 20000})
        assert get("//tmp/m3/t3/@effective_expiration/timeout") == {"value": 10000, "path": "//tmp/m3"}

        create("map_node", "//tmp/m4")
        create("table", "//tmp/m4/t4", attributes={"expiration_timeout": 20000})
        assert get("//tmp/m4/t4/@effective_expiration/timeout") == {"value": 20000, "path": "//tmp/m4/t4"}

    @authors("h0pless")
    def test_effective_expiration_time_transaction(self):
        create("table", "//tmp/table")
        tx = start_transaction()
        set("//tmp/table/@expiration_timeout", 20000, tx=tx)

        child_tx = start_transaction(tx=tx)
        assert get("//tmp/table/@effective_expiration", tx=child_tx)["timeout"] == {"value": 20000, "path": "//tmp/table"}

    @authors("danilalexeev")
    def test_base_and_effective_attributes(self):
        create_user("u")
        expected_acl = [make_ace("allow", "u", "write")]

        set("//tmp/dir", b"{foo={bar={}};baz={}}", is_raw=True)
        set("//tmp/dir/foo/@", {
            "acl": expected_acl,
            "inherit_acl": False})
        set("//tmp/dir/foo/@expiration_time", "2076-12-31T23:59:59.000000Z")
        set("//tmp/dir/foo/bar/@expiration_timeout", 10**6)

        ATTRIBUTE_LIST = [
            "effective_acl", "acl", "inherit_acl",
            "effective_expiration", "expiration_time", "expiration_timeout",
        ]

        tt = get("//tmp/dir", attributes=ATTRIBUTE_LIST)
        assert sorted(tt["baz"].attributes.keys()) == ["acl", "effective_acl", "effective_expiration", "inherit_acl"]
        assert tt["baz"].attributes["effective_expiration"] == {"time": yson.YsonEntity(), "timeout": yson.YsonEntity()}
        assert tt["foo"].attributes["acl"] == tt["foo"].attributes["effective_acl"]
        assert tt["foo"]["bar"].attributes["effective_expiration"] == {
            "time": {"value": "2076-12-31T23:59:59.000000Z", "path": "//tmp/dir/foo"},
            "timeout": {"value": 10**6, "path": "//tmp/dir/foo/bar"}}
        assert tt["foo"]["bar"].attributes["effective_acl"] == expected_acl

        assert_items_equal(
            get("//tmp/dir", attributes={"paths": ["/effective_expiration/time"]}).attributes,
            yson.to_yson_type({"effective_expiration": {"time": yson.YsonEntity()}}))

        assert_items_equal(
            get("//tmp/dir", attributes={"keys": ["effective_expiration"], "paths": ["/effective_expiration/time"]}).attributes,
            yson.to_yson_type({"effective_expiration": {"time": yson.YsonEntity(), "timeout": yson.YsonEntity()}}))

    @authors("babenko")
    @pytest.mark.parametrize("preserve", [False, True])
    def test_preserve_creation_time(self, preserve):
        create("table", "//tmp/t1")

        creation_time = get("//tmp/t1/@creation_time")
        copy("//tmp/t1", "//tmp/t2", preserve_creation_time=preserve)
        assert preserve == (creation_time == get("//tmp/t2/@creation_time"))

        creation_time = get("//tmp/t1/@creation_time")
        move("//tmp/t2", "//tmp/t1", preserve_creation_time=preserve, force=True)
        assert preserve == (creation_time == get("//tmp/t1/@creation_time"))

    @authors("babenko")
    @pytest.mark.parametrize("preserve", [False, True])
    def test_preserve_modification_time(self, preserve):
        create("table", "//tmp/t1")

        modification_time = get("//tmp/t1/@modification_time")
        copy("//tmp/t1", "//tmp/t2", preserve_modification_time=preserve)
        assert preserve == (modification_time == get("//tmp/t2/@modification_time"))

        modification_time = get("//tmp/t1/@modification_time")
        move("//tmp/t2", "//tmp/t1", preserve_modification_time=preserve, force=True)
        assert preserve == (modification_time == get("//tmp/t1/@modification_time"))

    @authors("babenko")
    def test_ignore_ampersand_for_map(self):
        set("//tmp/map", {})
        set("//tmp/map&/a", "b")
        assert get("//tmp/map&/a") == "b"
        assert get("//tmp/map&/@type") == "map_node"

    @authors("babenko", "ignat")
    def test_ignore_ampersand_for_virtual_map(self):
        assert get("//sys/chunks&/@type") == "chunk_map"

    @authors("ignat")
    def test_ignore_ampersand_in_exists(self):
        assert not exists("//tmp/missing")
        assert not exists("//tmp/missing&")
        assert exists("//tmp")
        assert exists("//tmp&")

    @authors("babenko")
    def test_batch_empty(self):
        assert execute_batch([]) == []

    @authors("babenko")
    def test_batch_error(self):
        results = execute_batch(
            [
                make_batch_request("get", path="//nonexisting1"),
                make_batch_request("get", path="//nonexisting2"),
            ]
        )
        assert len(results) == 2
        with raises_yt_error("Error resolving path"):
            get_batch_output(results[0])
        with raises_yt_error("Error resolving path"):
            get_batch_output(results[1])

    @authors("babenko")
    def test_batch_success(self):
        set_results = execute_batch(
            [
                make_batch_request("set", path="//tmp/a", input="a"),
                make_batch_request("set", path="//tmp/b", input="b"),
            ]
        )
        assert len(set_results) == 2
        assert not get_batch_output(set_results[0])
        assert not get_batch_output(set_results[1])

        get_results = execute_batch(
            [
                make_batch_request("get", return_only_value=True, path="//tmp/a"),
                make_batch_request("get", return_only_value=True, path="//tmp/b"),
            ]
        )
        assert len(get_results) == 2
        assert get_batch_output(get_results[0]) == "a"
        assert get_batch_output(get_results[1]) == "b"

    @authors("babenko")
    def test_batch_with_concurrency_failure(self):
        with raises_yt_error("Validation failed at .*"):
            execute_batch([], concurrency=-1)

    @authors("babenko")
    def test_batch_with_concurrency_success(self):
        for i in range(10):
            set("//tmp/{0}".format(i), i)
        get_results = execute_batch(
            [make_batch_request("get", return_only_value=True, path="//tmp/{0}".format(i)) for i in range(10)],
            concurrency=2,
        )
        assert len(get_results) == 10
        for i in range(10):
            assert get_batch_output(get_results[i]) == i

    @authors("babenko", "shakurov")
    def test_recursive_resource_usage_map(self):
        create("map_node", "//tmp/m")
        for i in range(10):
            set("//tmp/m/" + str(i), i)
        assert get("//tmp/m/@recursive_resource_usage/node_count") == 11
        tx = start_transaction()
        assert get("//tmp/m/@recursive_resource_usage/node_count", tx=tx) == 11

    @authors("aleksandra-zh")
    def test_master_memory_resource_usage(self):
        create("map_node", "//tmp/m")
        for i in range(10):
            set("//tmp/m/" + str(i), i)

        wait(lambda: get("//tmp/m/@resource_usage/master_memory") > 0)
        wait(lambda: get("//tmp/m/@recursive_resource_usage/master_memory") > 0)

    @authors("ignat")
    def test_prerequisite_transactions(self):
        with raises_yt_error("Unknown transaction cell tag"):
            set("//tmp/test_node", {}, prerequisite_transaction_ids=["a-b-c-d"])

        tx = start_transaction()
        set("//tmp/test_node", {}, prerequisite_transaction_ids=[tx])
        remove("//tmp/test_node", prerequisite_transaction_ids=[tx])

    @authors("ignat", "cherepashka")
    def test_write_with_prerequisite_revisions(self):
        set("//tmp/test_node/inner_node", "value", recursive=True)
        revision = get("//tmp/test_node/inner_node/@revision")

        with raises_yt_error("Prerequisite check failed: node .* revision mismatch"):
            set(
                "//tmp/test_node/inner_node",
                "another value 1",
                prerequisite_revisions=[
                    {
                        "path": "//tmp/test_node/inner_node",
                        "revision": revision + 1,
                    }
                ],
            )

        with raises_yt_error("Prerequisite check failed: failed to resolve path"):
            copy(
                "//tmp/test_node/inner_node",
                "//tmp/unexisting_node",
                prerequisite_revisions=[
                    {
                        "path": "//tmp/unexisting_node",
                        "revision": 0,
                    }
                ],
            )

        set(
            "//tmp/test_node/inner_node",
            "another value 3",
            prerequisite_revisions=[
                {
                    "path": "//tmp/test_node/inner_node",
                    "revision": revision,
                }
            ],
        )

        assert get("//tmp/test_node/inner_node") == "another value 3"
        assert revision < get("//tmp/test_node/inner_node/@revision")

    @authors("cherepashka")
    def test_read_with_prerequisite_revisions(self):
        set("//tmp/test_node/inner_node", "value", recursive=True)
        revision = get("//tmp/test_node/inner_node/@revision")

        assert get(
            "//tmp/test_node/inner_node",
            prerequisite_revisions=[
                {
                    "path": "//tmp/test_node/inner_node",
                    "revision": revision,
                }
            ]) == "value"

        set("//tmp/test_node/inner_node", "another value 3")

        with raises_yt_error("Prerequisite check failed: node .* revision mismatch"):
            get(
                "//tmp/test_node/inner_node",
                prerequisite_revisions=[
                    {
                        "path": "//tmp/test_node/inner_node",
                        "revision": revision,
                    }
                ],
            )

    @authors("cherepashka")
    def test_prerequisite_revision_validation_on_removal(self):
        create("table", "//tmp/t")
        target_revision = get("//tmp/t/@revision")

        with raises_yt_error(f"revision mismatch: expected {target_revision + 1:x}, found {target_revision:x}"):
            remove("//tmp/t", prerequisite_revisions=[{"path": "//tmp/t&", "revision": target_revision + 1}])

        remove("//tmp/t", prerequisite_revisions=[{"path": "//tmp/t&", "revision": target_revision}])

    @authors("koloshmet")
    def test_attribute_with_prerequisite_revisions(self):
        create("string_node", "//tmp/test_node")
        set("//tmp/test_node/@test_attribute", "value", recursive=True)
        revision = get("//tmp/test_node/@revision")

        assert get(
            "//tmp/test_node/@test_attribute",
            prerequisite_revisions=[{"path": "//tmp/test_node", "revision": revision}]
        ) == "value"

        set(
            "//tmp/test_node/@test_attribute",
            "another value 3",
            prerequisite_revisions=[{"path": "//tmp/test_node", "revision": revision}]
        )

        with raises_yt_error("Prerequisite check failed: node .* revision mismatch"):
            get(
                "//tmp/test_node/@test_attribute",
                prerequisite_revisions=[{"path": "//tmp/test_node", "revision": revision}]
            )

        with raises_yt_error("Prerequisite check failed: node .* revision mismatch"):
            remove(
                "//tmp/test_node/@test_attribute",
                prerequisite_revisions=[{"path": "//tmp/test_node", "revision": revision}]
            )

        revision = get("//tmp/test_node/@revision")
        remove(
            "//tmp/test_node/@test_attribute",
            prerequisite_revisions=[{"path": "//tmp/test_node", "revision": revision}]
        )

        with raises_yt_error("Prerequisite check failed: node .* revision mismatch"):
            set(
                "//tmp/test_node/@test_attribute",
                "one more value",
                prerequisite_revisions=[{"path": "//tmp/test_node", "revision": revision}]
            )

        revision = get("//tmp/test_node/@revision")
        assert not exists(
            "//tmp/test_node/@test_attribute",
            prerequisite_revisions=[{"path": "//tmp/test_node", "revision": revision}]
        )

    @authors("kvk1920", "cherepashka")
    def test_prerequisite_revision_validation_on_link_removal(self):
        create("string_node", "//tmp/s")
        target_revision = get("//tmp/s/@revision")

        link("//tmp/s", "//tmp/l")
        link_revision = get("//tmp/l&/@revision")

        with raises_yt_error(f"revision mismatch: expected {target_revision:x}, found {link_revision:x}"):
            remove("//tmp/l", prerequisite_revisions=[{"path": "//tmp/l", "revision": target_revision}])

        remove("//tmp/l", prerequisite_revisions=[{"path": "//tmp/l", "revision": link_revision}])

        link("//tmp/s", "//tmp/l")
        link_revision = get("//tmp/l&/@revision")
        remove("//tmp/l&", prerequisite_revisions=[{"path": "//tmp/l&", "revision": link_revision}])

        link("//tmp/s", "//tmp/l")
        link_revision = get("//tmp/l&/@revision")
        remove("//tmp/l&", prerequisite_revisions=[{"path": "//tmp/l", "revision": link_revision}])

        link("//tmp/s", "//tmp/l")
        link_revision = get("//tmp/l&/@revision")
        remove("//tmp/l", prerequisite_revisions=[{"path": "//tmp/l&", "revision": link_revision}])

    @authors("babenko")
    # COMPAT(babenko): YT-11903
    def test_move_preserves_creation_time_by_default1(self):
        create("table", "//tmp/t1")
        creation_time = get("//tmp/t1/@creation_time")
        move("//tmp/t1", "//tmp/t2")
        assert creation_time == get("//tmp/t2/@creation_time")

    @authors("babenko")
    # COMPAT(babenko): YT-11903
    def test_move_preserves_creation_time_by_default2(self):
        set("//tmp/t1", {"x": "y"})
        creation_time1 = get("//tmp/t1/@creation_time")
        creation_time2 = get("//tmp/t1/x/@creation_time")
        move("//tmp/t1", "//tmp/t2")
        assert creation_time1 == get("//tmp/t2/@creation_time")
        assert creation_time2 == get("//tmp/t2/x/@creation_time")

    @authors("kvk1920", "ignat")
    def test_document(self):
        create("document", "//tmp/d1")

        set("//tmp/d1", {})
        assert get("//tmp/d1") == {}
        assert get("//tmp/d1/@type") == "document"

        set("//tmp/d1/value", 10)
        assert get("//tmp/d1/value") == 10

        with raises_yt_error("Root node has no child with key .*"):
            set("//tmp/d1/some/path", "hello")

        set("//tmp/d1/some/path", "hello", recursive=True)
        assert get("//tmp/d1") == {"value": 10, "some": {"path": "hello"}}
        assert get("//tmp/d1/some") == {"path": "hello"}

        copy("//tmp/d1", "//tmp/d2")
        assert get("//tmp/d1") == get("//tmp/d2")

        remove("//tmp/d1/some")
        assert get("//tmp/d1") == {"value": 10}

        set("//tmp/d1", 123)
        assert get("//tmp/d1") == 123

        remove("//tmp/d1")
        gc_collect()
        assert not exists("//tmp/d1")

    @authors("evanevannnn")
    @pytest.mark.parametrize("path_suffix", ["", "/key"])
    def test_document_fragment_size_limit(self, path_suffix):
        config_path = "//sys/@config/cypress_manager"
        create("document", "//tmp/doc")
        set("//tmp/doc", {})
        path = "//tmp/doc" + path_suffix
        value = "x" * 128
        limit = len(yson.dumps(value, yson_format="binary"))
        assert len(yson.dumps(value + "x", yson_format="binary")) == limit + 1

        set(config_path + "/max_document_fragment_size", limit)
        set(path, value)
        assert get(path) == value
        document = get("//tmp/doc")

        with raises_yt_error(code=yt_error_codes.MaxDocumentFragmentSizeViolation):
            set(path, value + "x")

        assert get("//tmp/doc") == document

        set("//tmp/doc", {})
        set("//tmp/doc/first", value)
        set("//tmp/doc/second", value)

        document = {"first": value, "second": value}
        assert get("//tmp/doc") == document
        assert len(yson.dumps(document, yson_format="binary")) > limit

    @authors("evanevannnn")
    @pytest.mark.parametrize("path_suffix", ["", "/key"])
    def test_document_fragment_size_limit_disabled(self, path_suffix):
        config_path = "//sys/@config/cypress_manager"
        initial_limit = get(config_path + "/max_document_fragment_size", default=None)
        assert initial_limit is None or isinstance(initial_limit, yson.YsonEntity)
        create("document", "//tmp/doc")
        set("//tmp/doc", {})
        path = "//tmp/doc" + path_suffix
        value = "x" * 2048
        limit = len(yson.dumps(value, yson_format="binary")) - 1

        set(path, value)
        assert get(path) == value

        set(config_path + "/max_document_fragment_size", limit)
        with raises_yt_error(code=yt_error_codes.MaxDocumentFragmentSizeViolation):
            set(path, value + "x")

        remove(config_path + "/max_document_fragment_size")
        set(path, value + "x")
        assert get(path) == value + "x"

    @authors("kvk1920", "shakurov")
    def test_setting_document_node_increases_revision_yt_7829(self):
        create("document", "//tmp/d1")
        revision1 = get("//tmp/d1/@revision")

        set("//tmp/d1", {"a": {"b": ["c", "d", "e"]}})
        revision2 = get("//tmp/d1/@revision")
        assert revision2 > revision1

        set("//tmp/d1/@value", {"f": {"g": ["h"], "i": "j"}})
        revision3 = get("//tmp/d1/@revision")
        assert revision3 > revision2

        set("//tmp/d1/f/g", ["k", "l", "m"])
        revision4 = get("//tmp/d1/@revision")
        assert revision4 > revision3

        set("//tmp/d1/@value/f/g", ["n", "o", "p"])
        revision5 = get("//tmp/d1/@revision")
        assert revision5 > revision4

        remove("//tmp/d1/f/g")
        revision6 = get("//tmp/d1/@revision")
        assert revision6 > revision5

        remove("//tmp/d1/@value/f/i")
        revision7 = get("//tmp/d1/@revision")
        assert revision7 > revision6

        with raises_yt_error("Node .* has no child with key .*"):
            remove("//tmp/d1/f/i")
        revision8 = get("//tmp/d1/@revision")
        assert revision8 == revision7

        with raises_yt_error("Node .* has no child with key .*"):
            remove("//tmp/d1/@value/f/i")
        revision9 = get("//tmp/d1/@revision")
        assert revision9 == revision7

        with raises_yt_error("Node .* has no child with key .*"):
            set("//tmp/d1/f/g/h", ["q", "r", "s"])
        revision10 = get("//tmp/d1/@revision")
        assert revision10 == revision7

        with raises_yt_error("Node .* has no child with key .*"):
            set("//tmp/d1/@value/f/g/h", ["q", "r", "s"])
        revision11 = get("//tmp/d1/@revision")
        assert revision11 == revision7

    @authors("babenko")
    def test_node_path_map(self):
        set("//tmp/a", 123)
        assert get("//tmp/a/@path") == "//tmp/a"

    @authors("babenko")
    def test_node_path_map_in_tx(self):
        tx = start_transaction()
        set("//tmp/a", 123, tx=tx)
        assert get("//tmp/a/@path", tx=tx) == "//tmp/a"

    @authors("babenko")
    def test_broken_node_path(self):
        set("//tmp/a", 123)
        tx = start_transaction()
        node_id = get("//tmp/a/@id")
        lock("//tmp/a", tx=tx, mode="snapshot")
        remove("//tmp/a")
        path = get(f"#{node_id}/@path", tx=tx)
        # TODO(babenko): Cypress currently returns #-paths; see YT-26041.
        assert path == f"#{node_id}" or path == "//tmp/a"

    @authors("ignat")
    def test_node_path_with_slash(self):
        set("//tmp/dir", {"my\\t": {}}, force=True)
        assert ls("//tmp/dir") == ["my\\t"]
        # It is double quoted since ypath syntax additionally quote backslash.
        assert get("//tmp/dir/my\\\\t") == {}
        assert get("//tmp/dir/my\\\\t/@path") == "//tmp/dir/my\\\\t"

        set("//tmp/dir", {"my\t": {}}, force=True)
        assert ls("//tmp/dir") == ["my\t"]
        # Non-ascii symbols are expressed in hex format in ypath.
        assert get("//tmp/dir/my\\x09") == {}
        assert get("//tmp/dir/my\\x09/@path") == "//tmp/dir/my\\x09"

    @authors("babenko")
    def test_broken_node_path2(self):
        set("//tmp/a", 123)
        tx = start_transaction()
        node_id = get("//tmp/a/@id")
        remove("//tmp/a", tx=tx)
        assert get("#{}/@path".format(node_id), tx=tx) == "#{}".format(node_id)

    @authors("kvk1920", "shakurov")
    def test_inheritable_attributes1(self):
        # parent inheritance
        create("map_node", "//tmp/dir1")
        set("//tmp/dir1/@compression_codec", "zstd_1")
        create("table", "//tmp/dir1/t1")
        assert get("//tmp/dir1/t1/@compression_codec") == "zstd_1"

        # explicit attribute precedence
        create("table", "//tmp/dir1/t2", attributes={"compression_codec": "zstd_17"})
        assert get("//tmp/dir1/t2/@compression_codec") == "zstd_17"

        # Composite nodes don't inherit...
        create("map_node", "//tmp/dir1/dir2")
        assert not exists("//tmp/dir1/dir2/@compression_codec")

        # ...and neither do other types of nodes.
        create("document", "//tmp/dir1/doc")
        assert not exists("//tmp/dir1/doc/@compression_codec")

        # ancestor inheritance
        create("table", "//tmp/dir1/dir2/t1")
        assert get("//tmp/dir1/dir2/t1/@compression_codec") == "zstd_1"

        # parent inheritance
        set("//tmp/dir1/dir2/@compression_codec", "zlib_6")
        create("table", "//tmp/dir1/dir2/t2")
        assert get("//tmp/dir1/dir2/t2/@compression_codec") == "zlib_6"

        # recreated inherit from ancestors
        create("table", "//tmp/dir1/t2", force=True)
        assert get("//tmp/dir1/t2/@compression_codec") == "zstd_1"

    @authors("kvk1920", "shakurov")
    def test_inheritable_attributes2(self):
        assert exists("//sys/media/hdd")

        create_tablet_cell_bundle("b")

        create("map_node", "//tmp/dir1")
        create("map_node", "//tmp/dir1/dir2")

        # inherited from parent
        set("//tmp/dir1/@compression_codec", "zlib_9")
        set("//tmp/dir1/@replication_factor", 5)
        set("//tmp/dir1/@commit_ordering", "strong")

        # inherited from grandparent
        set("//tmp/dir1/dir2/@erasure_codec", "reed_solomon_6_3")
        set("//tmp/dir1/dir2/@vital", False)
        set("//tmp/dir1/dir2/@in_memory_mode", "uncompressed")

        # overridden explicitly
        primary_medium = "hdd"
        tablet_cell_bundle = "b"
        optimize_for = "scan"

        # left default: "media", "atomicity"

        create(
            "table",
            "//tmp/dir1/dir2/t1",
            attributes={
                "primary_medium": primary_medium,
                "tablet_cell_bundle": tablet_cell_bundle,
                "optimize_for": optimize_for,
            },
        )
        assert get("//tmp/dir1/dir2/t1/@compression_codec") == "zlib_9"
        assert get("//tmp/dir1/dir2/t1/@replication_factor") == 5
        assert get("//tmp/dir1/dir2/t1/@commit_ordering") == "strong"
        assert get("//tmp/dir1/dir2/t1/@erasure_codec") == "reed_solomon_6_3"
        assert not get("//tmp/dir1/dir2/t1/@vital")
        assert get("//tmp/dir1/dir2/t1/@in_memory_mode") == "uncompressed"
        assert get("//tmp/dir1/dir2/t1/@primary_medium") == "hdd"
        assert get("//tmp/dir1/dir2/t1/@tablet_cell_bundle") == "b"
        assert get("//tmp/dir1/dir2/t1/@optimize_for") == "scan"
        assert get("//tmp/dir1/dir2/t1/@media") == {"hdd": {"replication_factor": 5, "data_parts_only": False}}
        assert get("//tmp/dir1/dir2/t1/@atomicity") == "full"

    @authors("koloshmet")
    def test_inheritable_attributes3(self):
        create("map_node", "//tmp/dir1")
        set("//tmp/dir1/@chunk_merger_mode", "deep")

        create("table", "//tmp/dir1/t1", attributes={"chunk_merger_mode": "shallow"})
        assert get("//tmp/dir1/t1/@chunk_merger_mode") == "shallow"

        create("table", "//tmp/dir1/t2")
        assert get("//tmp/dir1/t2/@chunk_merger_mode") == "deep"

        create("map_node", "//tmp/dir1/dir2")
        set("//tmp/dir1/dir2/@chunk_merger_mode", "shallow")

        copy("//tmp/dir1/t1", "//tmp/dir1/dir2/t1")
        assert get("//tmp/dir1/dir2/t1/@chunk_merger_mode") == "shallow"

        create("table", "//tmp/t4")
        copy("//tmp/t4", "//tmp/dir1/t1", force=True)
        assert get("//tmp/dir1/t1/@chunk_merger_mode") == "deep"

    @authors("kvk1920")
    def test_effective_inheritable_attributes_bundle(self):
        create_tablet_cell_bundle("b1")
        create_tablet_cell_bundle("b2")

        create("table", "//tmp/a/b/t1", recursive=True, attributes={"tablet_cell_bundle": "b1"})

        set("//tmp/a/@tablet_cell_bundle", "b2")

        create("table", "//tmp/a/b/t2", attributes={"tablet_cell_bundle": "b1"})

        assert get("//tmp/a/b/t1/@tablet_cell_bundle") == "b1"
        assert get("//tmp/a/b/t2/@tablet_cell_bundle") == "b1"

    @authors("kvk1920", "h0pless")
    def test_effective_inheritable_attributes_attribute(self):
        create("map_node", "//tmp/grandparent")
        set("//tmp/grandparent/@compression_codec", "zlib_9")
        set("//tmp/grandparent/@chunk_merger_mode", "auto")

        create("map_node", "//tmp/grandparent/parent")
        set("//tmp/grandparent/parent/@compression_codec", "zlib_9")

        child_path = "//tmp/grandparent/parent/child"
        create("map_node", child_path)

        assert get(f"{child_path}/@effective_inheritable_attributes") == {"chunk_merger_mode": "auto", "compression_codec": "zlib_9"}

        set(f"{child_path}/@chunk_merger_mode", "deep")
        assert get(f"{child_path}/@effective_inheritable_attributes") == {"chunk_merger_mode": "deep", "compression_codec": "zlib_9"}

        tx = start_transaction(timeout=60000)
        remove("//tmp/grandparent/parent/@compression_codec", tx=tx)
        set(f"{child_path}/@chunk_merger_mode", "shallow", tx=tx)
        assert get(f"{child_path}/@effective_inheritable_attributes", tx=tx) == {"chunk_merger_mode": "shallow", "compression_codec": "zlib_9"}

        create("table", f"{child_path}/table")
        with raises_yt_error("Attribute .* is not found"):
            get(f"{child_path}/table/@effective_inheritable_attributes")

    @authors("kvk1920")
    @pytest.mark.parametrize("inherit_from", ["source", "destination"])
    def test_inheritable_attributes_during_copy(self, inherit_from):
        create("table", "//tmp/source/dir/table", recursive=True, attributes={
            "chunk_merger_mode": "shallow",
            "compression_codec": "zlib_9",
        })
        set("//tmp/source/dir/@compression_codec", "zlib_8")

        create("map_node", "//tmp/destination", attributes={"chunk_merger_mode": "deep", "compression_codec": "zlib_7"})

        match inherit_from:
            case "source":
                set("//tmp/source/dir/@chunk_merger_mode", "auto")
                expected_chunk_merger_mode = "auto"
            case "destination":
                expected_chunk_merger_mode = "deep"

        copy("//tmp/source/dir", "//tmp/destination/dir")

        if inherit_from == "source" and not self.ENABLE_TMP_ROOTSTOCK:
            # NB: in Cypress -> Cypress copy chunk merger mode is always
            # inherited from destination.
            # COMPAT(h0pless): fix Cypress behavior.
            expected_chunk_merger_mode = "deep"
        assert get("//tmp/destination", attributes=["chunk_merger_mode", "compression_codec"]) == yson.loads(f"""
            <chunk_merger_mode = "deep"; compression_codec = "zlib_7"> {{
                dir = <{'chunk_merger_mode = "auto"; ' if inherit_from == 'source' else ''}compression_codec = "zlib_8"> {{
                    table = <chunk_merger_mode = "{expected_chunk_merger_mode}"; compression_codec = "zlib_9"> #
                }}
            }}
            """.encode())

    @authors("kvk1920")
    def test_inheritable_attributes_during_copy_from_dst(self):
        create("table", "//tmp/source/dir/table", recursive=True, attributes={
            "chunk_merger_mode": "shallow",
            "compression_codec": "zlib_9",
        })
        set("//tmp/source/dir/@", {
            "chunk_merger_mode": "auto",
            "compression_codec": "zlib_8",
        })
        create("map_node", "//tmp/destination", attributes={"chunk_merger_mode": "deep", "compression_codec": "zlib_7"})

    @authors("kvk1920", "shakurov")
    def test_inheritable_attributes_with_transactions(self):
        create("map_node", "//tmp/dir1")

        tx = start_transaction(timeout=60000)

        set("//tmp/dir1/@compression_codec", "zlib_9", tx=tx)
        assert not exists("//tmp/dir1/@compression_codec")

        create("table", "//tmp/dir1/t1", tx=tx)
        assert get("//tmp/dir1/t1/@compression_codec", tx=tx) == "zlib_9"

        create("table", "//tmp/dir1/t2")
        assert get("//tmp/dir1/t2/@compression_codec") == "lz4"

        with raises_yt_error("Cannot take lock for attribute .* of node .* since this attribute is locked by concurrent transaction .*"):
            set("//tmp/dir1/@compression_codec", "snappy")

        set("//tmp/dir1/@erasure_codec", "reed_solomon_6_3")
        assert not exists("//tmp/dir1/t4/@erasure_codec", tx=tx)

        commit_transaction(tx)

        assert get("//tmp/dir1/@compression_codec") == "zlib_9"
        assert get("//tmp/dir1/@erasure_codec") == "reed_solomon_6_3"

    @authors("kvk1920", "shakurov")
    def test_inheritable_attributes_with_nested_transactions(self):
        tx1 = start_transaction(timeout=60000)
        tx2 = start_transaction(tx=tx1, timeout=60000)
        tx3 = start_transaction(tx=tx2, timeout=60000)

        def prepare_dir(dir_base_name, tx):
            dir_name = "//tmp/" + dir_base_name
            create("map_node", dir_name)
            set(dir_name + "/@compression_codec", "zlib_9", tx=tx)
            with raises_yt_error("Cannot parse"):
                set(dir_name + "/@erasure_codec", None, tx=tx)
            remove(dir_name + "/@erasure_codec", tx=tx)

        # Non-transactional changes.
        prepare_dir("dir1", "0-0-0-0")
        assert get("//tmp/dir1/@compression_codec", tx=tx3) == "zlib_9"
        assert not exists("//tmp/dir1/@erasure_codec", tx=tx3)

        # Ancestor transaction changes.
        prepare_dir("dir2", tx1)
        assert get("//tmp/dir2/@compression_codec", tx=tx3) == "zlib_9"
        assert not exists("//tmp/dir2/@erasure_codec", tx=tx3)

        # Parent transaction changes.
        prepare_dir("dir3", tx2)
        assert get("//tmp/dir3/@compression_codec", tx=tx3) == "zlib_9"
        assert not exists("//tmp/dir3/@erasure_codec", tx=tx3)

        # Immediate transaction changes.
        prepare_dir("dir4", tx3)
        assert get("//tmp/dir4/@compression_codec", tx=tx3) == "zlib_9"
        assert not exists("//tmp/dir4/@erasure_codec", tx=tx3)

    @authors("kvk1920", "shakurov")
    @pytest.mark.parametrize("use_transferable_attributes", [False, True])
    def test_inheritable_attributes_media_validation(self, use_transferable_attributes):
        medium_ids = {
            m: get(f"//sys/media/{m}/@id")
            for m in ("default", "ssd")
        }

        def medium(unstable_medium):
            return ("#" + medium_ids[unstable_medium]) if use_transferable_attributes else unstable_medium

        def to_transferable(unstable_media):
            return {
                "#" + medium_ids[medium_name]: policy
                for medium_name, policy in unstable_media.items()
            }

        def media(unstable_media):
            return to_transferable(unstable_media) if use_transferable_attributes else unstable_media

        create("map_node", "//tmp/dir1")
        assert not exists("//tmp/dir1/@media")
        assert not exists("//tmp/dir1/@transferable_media")

        # media - primary_medium - replication_factor
        with raises_yt_error("At least one medium should store replicas"):
            set(
                "//tmp/dir1/@media",
                media({"default": {"replication_factor": 0, "data_parts_only": False}}),
            )
        with raises_yt_error("At least one medium should store replicas"):
            set(
                "//tmp/dir1/@media",
                media({"default": {"replication_factor": 5, "data_parts_only": True}}),
            )
        with raises_yt_error("Builtin attribute .* cannot be set"):
            set(
                "//tmp/dir1/@transferable_media",
                media({"default": {"replication_factor": 5, "data_parts_only": False}}),
            )
        set(
            "//tmp/dir1/@media",
            media({"default": {"replication_factor": 5, "data_parts_only": False}}),
        )
        assert get("//tmp/dir1/@media") == {"default": {"replication_factor": 5, "data_parts_only": False}}
        assert get("//tmp/dir1/@transferable_media") == to_transferable({"default": {"replication_factor": 5, "data_parts_only": False}})

        with raises_yt_error("Builtin attribute .* cannot be set"):
            set("//tmp/dir1/@primary_medium_id", medium("default"))

        set("//tmp/dir1/@primary_medium", medium("default"))
        assert get("//tmp/dir1/@primary_medium") == "default"
        assert get("//tmp/dir1/@primary_medium_id") == medium_ids["default"]

        remove("//tmp/dir1/@primary_medium")
        # Setting previously not set primary_medium assigns defaults.
        set("//tmp/dir1/@primary_medium", medium("ssd"))
        assert get("//tmp/dir1/@primary_medium") == "ssd"
        assert get("//tmp/dir1/@primary_medium_id") == medium_ids["ssd"]
        assert get("//tmp/dir1/@media") == {
            "default": {"replication_factor": 5, "data_parts_only": False},
            "ssd": {"replication_factor": 3, "data_parts_only": False},
        }
        assert get("//tmp/dir1/@transferable_media") == to_transferable({
            "default": {"replication_factor": 5, "data_parts_only": False},
            "ssd": {"replication_factor": 3, "data_parts_only": False},
        })

        # Setting previously set primary_medium either simply sets it...
        set("//tmp/dir1/@primary_medium", medium("default"))
        assert get("//tmp/dir1/@primary_medium") == "default"
        assert get("//tmp/dir1/@primary_medium_id") == medium_ids["default"]
        assert get("//tmp/dir1/@media") == {
            "default": {"replication_factor": 5, "data_parts_only": False},
            "ssd": {"replication_factor": 3, "data_parts_only": False},
        }
        assert get("//tmp/dir1/@transferable_media") == to_transferable({
            "default": {"replication_factor": 5, "data_parts_only": False},
            "ssd": {"replication_factor": 3, "data_parts_only": False},
        })
        # ...or is regarded as a move if the new primary_medium is not configured.
        remove("//tmp/dir1/@media/ssd")
        set("//tmp/dir1/@primary_medium", medium("ssd"))
        assert get("//tmp/dir1/@media") == {"ssd": {"replication_factor": 5, "data_parts_only": False}}
        assert get("//tmp/dir1/@transferable_media") == to_transferable(
            {"ssd": {"replication_factor": 5, "data_parts_only": False}})

        with raises_yt_error("Attributes \"media\" and \"replication_factor\" have contradicting values"):
            set("//tmp/dir1/@replication_factor", 3)
        assert not exists("//tmp/dir1/@replication_factor")
        set("//tmp/dir1/@replication_factor", 5)
        assert get("//tmp/dir1/@replication_factor") == 5

        # media - replication_factor - primary_medium
        create("map_node", "//tmp/dir2")
        set(
            "//tmp/dir2/@media",
            media({
                "default": {"replication_factor": 3, "data_parts_only": False},
                "ssd": {"replication_factor": 5, "data_parts_only": False},
            }),
        )
        assert get("//tmp/dir2/@media") == {
            "default": {"replication_factor": 3, "data_parts_only": False},
            "ssd": {"replication_factor": 5, "data_parts_only": False},
        }
        set("//tmp/dir2/@replication_factor", 5)
        assert get("//tmp/dir2/@replication_factor") == 5
        with raises_yt_error("Attributes \"media\" and \"replication_factor\" have contradicting values"):
            set("//tmp/dir2/@primary_medium", "default")
        set("//tmp/dir2/@primary_medium", "ssd")
        assert get("//tmp/dir2/@primary_medium") == "ssd"

        # primary_medium - media - replication_factor
        create("map_node", "//tmp/dir3")
        with raises_yt_error("No such medium .*"):
            set("//tmp/dir3/@primary_medium", "non_existent")
        set("//tmp/dir3/@primary_medium", "ssd")
        assert get("//tmp/dir3/@primary_medium") == "ssd"
        with raises_yt_error("At least one medium should store replicas"):
            set(
                "//tmp/dir3/@media",
                media({
                    "default": {"replication_factor": 3, "data_parts_only": True},
                    "ssd": {"replication_factor": 3, "data_parts_only": True},
                }),
            )
        set(
            "//tmp/dir3/@media",
            media({
                "default": {"replication_factor": 5, "data_parts_only": True},
                "ssd": {"replication_factor": 3, "data_parts_only": False},
            }),
        )
        assert get("//tmp/dir3/@media") == {
            "default": {"replication_factor": 5, "data_parts_only": True},
            "ssd": {"replication_factor": 3, "data_parts_only": False},
        }
        assert get("//tmp/dir3/@transferable_media") == to_transferable({
            "default": {"replication_factor": 5, "data_parts_only": True},
            "ssd": {"replication_factor": 3, "data_parts_only": False},
        })
        with raises_yt_error("Attributes \"media\" and \"replication_factor\" have contradicting values"):
            set("//tmp/dir3/@replication_factor", 5)
        set("//tmp/dir3/@replication_factor", 3)
        assert get("//tmp/dir3/@replication_factor") == 3

        # primary_medium - replication_factor - media
        # and
        # replication_factor - primary_medium - media
        # are pretty much the same
        create("map_node", "//tmp/dir4")
        set("//tmp/dir4/@primary_medium", "ssd")
        with raises_yt_error("Replication factor .* is out of range"):
            set("//tmp/dir4/@replication_factor", 0)
        set("//tmp/dir4/@replication_factor", 3)
        with raises_yt_error("Attributes \"media\" and \"replication_factor\" have contradicting values"):
            set(
                "//tmp/dir4/@media",
                media({"default": {"replication_factor": 3, "data_parts_only": False}}),
            )
        with raises_yt_error("Attributes \"media\" and \"replication_factor\" have contradicting values"):
            set(
                "//tmp/dir4/@media",
                media({
                    "default": {"replication_factor": 3, "data_parts_only": False},
                    "ssd": {"replication_factor": 2, "data_parts_only": False},
                }),
            )
        set(
            "//tmp/dir4/@media",
            media({
                "default": {"replication_factor": 3, "data_parts_only": False},
                "ssd": {"replication_factor": 3, "data_parts_only": False},
            }),
        )

        # replication_factor - media - primary_medium
        create("map_node", "//tmp/dir5")
        set("//tmp/dir5/@replication_factor", 3)
        set(
            "//tmp/dir5/@media",
            media({
                "default": {"replication_factor": 2, "data_parts_only": False},
                "ssd": {"replication_factor": 4, "data_parts_only": False},
            }),
        )
        with raises_yt_error("Attributes \"media\" and \"replication_factor\" have contradicting values"):
            set("//tmp/dir5/@primary_medium", medium("default"))
        with raises_yt_error("Attributes \"media\" and \"replication_factor\" have contradicting values"):
            set("//tmp/dir5/@primary_medium", medium("ssd"))
        set(
            "//tmp/dir5/@media",
            media({
                "default": {"replication_factor": 2, "data_parts_only": False},
                "ssd": {"replication_factor": 3, "data_parts_only": False},
            }),
        )
        set("//tmp/dir5/@primary_medium", medium("ssd"))

    @authors("kvk1920")
    @pytest.mark.parametrize("cell_kind", ("tablet", "chaos"))
    def test_inheritable_attributes_cell_bundle_id(self, cell_kind):
        with raises_yt_error("Invalid object name: starts with #"):
            if cell_kind == "tablet":
                create_tablet_cell_bundle("#someInvalidName")
            else:
                create_chaos_cell_bundle("#someInvalidName", self.get_cluster_names())

        ids = {}
        for b in ("b1", "b2"):
            if cell_kind == "tablet":
                create_tablet_cell_bundle(b)
            else:
                create_chaos_cell_bundle(b, self.get_cluster_names())
            ids[b] = get(f"//sys/{cell_kind}_cell_bundles/{b}/@id")

        b1_id = ids["b1"]
        b2_id = ids["b2"]

        set(
            "//tmp/dir1",
            f"<{cell_kind}_cell_bundle=\"b1\"; {cell_kind}_cell_bundle=\"#{b1_id}\">{{"
            f"dir2=<{cell_kind}_cell_bundle=\"#{b2_id}\">{{"
            f"dir3=<{cell_kind}_cell_bundle=\"b1\">{{}}"
            "}}".encode(),
            is_raw=True)

        for b in ("b1", "b2"):
            if cell_kind == "tablet":
                remove_tablet_cell_bundle(b)
            else:
                for area in get(f"//sys/chaos_cell_bundles/{b}/@areas").values():
                    remove("#" + area["id"])
                remove(f"//sys/{cell_kind}_cell_bundles/{b}")

        assert get("//tmp/dir1/@", attributes=[f"{cell_kind}_cell_bundle", f"{cell_kind}_cell_bundle_id"]) == {
            f"{cell_kind}_cell_bundle": "b1",
            f"{cell_kind}_cell_bundle_id": b1_id,
        }
        assert get("//tmp/dir1/dir2/@", attributes=[f"{cell_kind}_cell_bundle", f"{cell_kind}_cell_bundle_id"]) == {
            f"{cell_kind}_cell_bundle": "b2",
            f"{cell_kind}_cell_bundle_id": b2_id,
        }
        assert get("//tmp/dir1/dir2/dir3/@", attributes=[f"{cell_kind}_cell_bundle", f"{cell_kind}_cell_bundle_id"]) == {
            f"{cell_kind}_cell_bundle": "b1",
            f"{cell_kind}_cell_bundle_id": b1_id,
        }

        remove("//tmp/dir1", recursive=True)
        wait(lambda: not exists(f"//sys/{cell_kind}_cell_bundles/b1"))
        wait(lambda: not exists(f"//sys/{cell_kind}_cell_bundles/b2"))

    @authors("kvk1920", "shakurov")
    @pytest.mark.parametrize("use_transferable_attributes", (False, True))
    def test_inheritable_attributes_tablet_cell_bundle(self, use_transferable_attributes):
        bundle_ids = {
            "non_existent": "19702-cb903-3ff02c2-8499651f",  # Some bundle from one of our clusters.
        }

        def bundle(name):
            return f"#{bundle_ids[name]}" if use_transferable_attributes else name

        create("map_node", "//tmp/dir1")
        create("map_node", "//tmp/dir2")
        create("map_node", "//tmp/dir3")

        with raises_yt_error("No such tablet cell bundle .*"):
            set("//tmp/dir1/@tablet_cell_bundle", bundle("non_existent"))

        create_tablet_cell_bundle("b1")
        bundle_ids["b1"] = get("//sys/tablet_cell_bundles/b1/@id")

        set("//tmp/dir1/@tablet_cell_bundle", bundle("b1"))
        assert get("//tmp/dir1/@tablet_cell_bundle") == "b1"
        assert get("//tmp/dir1/@tablet_cell_bundle_id") == bundle_ids["b1"]

        set("//tmp/dir2/@tablet_cell_bundle", bundle("b1"))
        assert get("//tmp/dir2/@tablet_cell_bundle") == "b1"
        assert get("//tmp/dir2/@tablet_cell_bundle_id") == bundle_ids["b1"]

        set("//tmp/dir3/@tablet_cell_bundle", bundle("b1"))
        assert get("//tmp/dir3/@tablet_cell_bundle") == "b1"
        assert get("//tmp/dir3/@tablet_cell_bundle_id") == bundle_ids["b1"]

        create_tablet_cell_bundle("b2")
        bundle_ids["b2"] = get("//sys/tablet_cell_bundles/b2/@id")

        tx = start_transaction()
        copy("//tmp/dir3", "//tmp/dir3_copy", tx=tx)

        assert get("//tmp/dir3_copy/@tablet_cell_bundle", tx=tx) == "b1"
        assert get("//tmp/dir3_copy/@tablet_cell_bundle_id", tx=tx) == bundle_ids["b1"]

        with raises_yt_error("Operation cannot be performed in transaction"):
            set("//tmp/dir3_copy/@tablet_cell_bundle", bundle("b2"), tx=tx)
        with raises_yt_error("Operation cannot be performed in transaction"):
            remove("//tmp/dir3_copy/@tablet_cell_bundle", tx=tx)

        set("//tmp/dir1/@tablet_cell_bundle", bundle("b2"))

        remove("//tmp/dir2/@tablet_cell_bundle")

        abort_transaction(tx)

        move("//tmp/dir3", "//tmp/dir3_move")

        tx = start_transaction()
        move("//tmp/dir3_move", "//tmp/dir3", tx=tx)

        abort_transaction(tx)

        remove("//tmp/dir3_move")

        remove_tablet_cell_bundle("b1")
        wait(lambda: not exists("//sys/tablet_cell_bundles/b1"))

        remove_tablet_cell_bundle("b2")
        wait(lambda: get("//sys/tablet_cell_bundles/b2/@life_stage") in ["removal_started", "removal_pre_committed"])

        remove("//tmp/dir1")
        wait(lambda: not exists("//sys/tablet_cell_bundles/b1"))

    @authors("kvk1920", "shakurov")
    def test_inheritable_attributes_no_extraneous_inheritance(self):
        create("map_node", "//tmp/dir1")

        # Most inheritable attributes are inheritable by all chunk owners.
        # These, however, are only inheritable by tables (values don't matter):
        attrs = (
            ("commit_ordering", "strong"),
            ("in_memory_mode", "uncompressed"),
            ("optimize_for", "scan"),
            ("tablet_cell_bundle", "b"),
        )
        create_tablet_cell_bundle("b")
        for attr_name, attr_val in attrs:
            set("//tmp/dir1/@" + attr_name, attr_val)

        # Inheritable by all.
        set("//tmp/dir1/@compression_codec", "zlib_9")

        create("table", "//tmp/dir1/t1")
        create("file", "//tmp/dir1/f1")
        create("journal", "//tmp/dir1/j1")

        for node in ("t1", "f1"):
            assert get("//tmp/dir1/{0}/@compression_codec".format(node)) == "zlib_9"

        for attr_name, attr_val in attrs:
            assert get("//tmp/dir1/t1/@" + attr_name) == attr_val
            assert not exists("//tmp/dir1/f1/@" + attr_name)
            assert not exists("//tmp/dir1/j1/@" + attr_name)

    @authors("kvk1920", "shakurov")
    def test_inheritable_attributes_yt_14207(self):
        create_domestic_medium("m1")
        create("map_node", "//tmp/d1", attributes={"primary_medium": "m1"})
        create("map_node", "//tmp/d1/d2/d3", recursive=True, attributes={"primary_medium": "default"})

        tx = start_transaction()

        create("table", "//tmp/d1/d2/d3/t1", tx=tx)
        create("table", "//tmp/d1/d2/d3/t2", tx=tx)

        assert get("//tmp/d1/d2/d3/t1/@primary_medium", tx=tx) == "default"
        assert get("//tmp/d1/d2/d3/t2/@primary_medium", tx=tx) == "default"

    @authors("savrus")
    def test_create_invalid_type(self):
        with raises_yt_error("Error parsing .* value"):
            create("some_invalid_type", "//tmp/s")
        with raises_yt_error(".* of type .* cannot be created explicitly"):
            create("sorted_dynamic_tablet_store", "//tmp/s")

    @authors("shakurov")
    def test_attribute_content_revision(self):
        create("map_node", "//tmp/test_node")
        revision = get("//tmp/test_node/@revision")
        attribute_revision = get("//tmp/test_node/@attribute_revision")
        content_revision = get("//tmp/test_node/@content_revision")

        assert revision == attribute_revision
        assert revision == content_revision

        set("//tmp/test_node/foo", 100, suppress_modification_tracking=True)
        content_revision = get("//tmp/test_node/@content_revision")
        assert revision == content_revision

        set("//tmp/test_node", {}, force=True, suppress_modification_tracking=True)
        content_revision = get("//tmp/test_node/@content_revision")
        assert revision == content_revision

        set("//tmp/test_node/bar", 100)
        content_revision = get("//tmp/test_node/@content_revision")
        assert revision < content_revision

        set("//tmp/test_node/@user_attribute1", "value1")
        revision = get("//tmp/test_node/@revision")
        attribute_revision = get("//tmp/test_node/@attribute_revision")
        content_revision = get("//tmp/test_node/@content_revision")

        assert revision == attribute_revision
        assert revision > content_revision

    @authors("babenko")
    def test_user_attribute_removal1_yt_10192(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        create("map_node", "//tmp/test_node")
        set("//tmp/test_node/@user_attribute", "some_string", tx=tx1)

        remove("//tmp/test_node/@user_attribute", tx=tx2)

        assert not exists("//tmp/test_node/@user_attribute", tx=tx2)
        assert exists("//tmp/test_node/@user_attribute", tx=tx1)

    @authors("babenko")
    def test_user_attribute_removal2_yt_10192(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        create("map_node", "//tmp/test_node")
        set("//tmp/test_node/@user_attribute", "some_string1", tx=tx1)
        set("//tmp/test_node/@user_attribute", "some_string2", tx=tx2)
        remove("//tmp/test_node/@user_attribute", tx=tx2)
        assert not exists("//tmp/test_node/@user_attribute", tx=tx2)

        copy("//tmp/test_node", "//tmp/copy0")
        assert not exists("//tmp/copy0/@user_attribute")

        copy("//tmp/test_node", "//tmp/copy1", tx=tx1)
        assert get("//tmp/copy1/@user_attribute", tx=tx1) == "some_string1"

        copy("//tmp/test_node", "//tmp/copy2", tx=tx2)
        assert not exists("//tmp/copy0/@user_attribute", tx=tx2)

    @authors("babenko")
    def test_user_attribute_removal3_yt_10192(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)
        tx3 = start_transaction(tx=tx2)

        create("map_node", "//tmp/test_node")
        set("//tmp/test_node/@user_attribute", "some_string1", tx=tx1)
        remove("//tmp/test_node/@user_attribute", tx=tx2)
        with raises_yt_error("Attribute .* is not found"):
            remove("//tmp/test_node/@user_attribute", tx=tx3)
        assert not exists("//tmp/test_node/@user_attribute", tx=tx3)

        copy("//tmp/test_node", "//tmp/copy0")
        assert not exists("//tmp/copy0/@user_attribute")

        copy("//tmp/test_node", "//tmp/copy1", tx=tx1)
        assert get("//tmp/copy1/@user_attribute", tx=tx1) == "some_string1"

        copy("//tmp/test_node", "//tmp/copy2", tx=tx2)
        assert not exists("//tmp/copy0/@user_attribute", tx=tx2)

        copy("//tmp/test_node", "//tmp/copy3", tx=tx3)
        assert not exists("//tmp/copy0/@user_attribute", tx=tx3)

    @authors("babenko")
    def test_user_attribute_removal4_yt_10192(self):
        tx1 = start_transaction()

        create("map_node", "//tmp/test_node")
        set("//tmp/test_node/@user_attribute", "some_string1", tx=tx1)
        remove("//tmp/test_node/@user_attribute", tx=tx1)
        assert not exists("//tmp/test_node/@user_attribute", tx=tx1)

        copy("//tmp/test_node", "//tmp/copy0")
        assert not exists("//tmp/copy0/@user_attribute")

        copy("//tmp/test_node", "//tmp/copy2", tx=tx1)
        assert not exists("//tmp/copy0/@user_attribute", tx=tx1)

    # The four tests below are the same as the four above except the
    # latter are for attributes and the former are for map children.
    # The only difference is that map node children cannot be directly
    # created via the 'set' method.

    @authors("shakurov")
    def test_map_child_removal1_yt_10192(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        create("map_node", "//tmp/test_node")
        create("table", "//tmp/test_node/child", tx=tx1)

        remove("//tmp/test_node/child", tx=tx2)

        assert not exists("//tmp/test_node/child", tx=tx2)
        assert exists("//tmp/test_node/child", tx=tx1)

    @authors("shakurov")
    def test_map_child_removal2_yt_10192(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        create("map_node", "//tmp/test_node")

        create("table", "//tmp/test_node/child", tx=tx1)
        # NB: This isn't exactly equivalent to
        # test_user_attribute_removal2_yt_10192, but since one can't
        # directly create a map node's child via 'set', this is the
        # closest we can get.
        set("//tmp/test_node", {"child": "some_string"}, tx=tx2, force=True)
        remove("//tmp/test_node/child", tx=tx2)
        assert not exists("//tmp/test_node/child", tx=tx2)

        copy("//tmp/test_node", "//tmp/copy0")
        assert not exists("//tmp/copy0/child")

        copy("//tmp/test_node", "//tmp/copy1", tx=tx1)
        assert exists("//tmp/copy1/child", tx=tx1)

        copy("//tmp/test_node", "//tmp/copy2", tx=tx2)
        assert not exists("//tmp/copy0/child", tx=tx2)

    @authors("shakurov")
    def test_map_child_removal3_yt_10192(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)
        tx3 = start_transaction(tx=tx2)

        create("map_node", "//tmp/test_node")
        create("table", "//tmp/test_node/child", tx=tx1)
        remove("//tmp/test_node/child", tx=tx2)
        with raises_yt_error("Node .* has no child with key .*"):
            remove("//tmp/test_node/child", tx=tx3)
        assert not exists("//tmp/test_node/child", tx=tx3)

        copy("//tmp/test_node", "//tmp/copy0")
        assert not exists("//tmp/copy0/child")

        copy("//tmp/test_node", "//tmp/copy1", tx=tx1)
        assert exists("//tmp/copy1/child", tx=tx1)

        copy("//tmp/test_node", "//tmp/copy2", tx=tx2)
        assert not exists("//tmp/copy0/child", tx=tx2)

        copy("//tmp/test_node", "//tmp/copy3", tx=tx3)
        assert not exists("//tmp/copy0/child", tx=tx3)

    @authors("shakurov")
    def test_map_child_removal4_yt_10192(self):
        tx1 = start_transaction()

        create("map_node", "//tmp/test_node")
        create("table", "//tmp/test_node/child", tx=tx1)
        remove("//tmp/test_node/child", tx=tx1)
        assert not exists("//tmp/test_node/child", tx=tx1)

        copy("//tmp/test_node", "//tmp/copy0")
        assert not exists("//tmp/copy0/child")

        copy("//tmp/test_node", "//tmp/copy2", tx=tx1)
        assert not exists("//tmp/copy0/child", tx=tx1)

    @authors("aleksandra-zh", "h0pless")
    def test_preserve_owner_under_tx_yt_15292(self):
        create_user("oliver")
        create_user("pavel")
        create_user("ivan")
        tx = start_transaction(authenticated_user="ivan")

        create("table", "//tmp/t", authenticated_user="oliver", tx=tx)
        copy("//tmp/t", "//tmp/t1", authenticated_user="pavel", tx=tx)
        copy("//tmp/t", "//tmp/t2", authenticated_user="pavel", tx=tx, preserve_owner=True)

        commit_transaction(tx)

        assert get("//tmp/t/@owner") == "oliver"
        assert get("//tmp/t1/@owner") == "pavel"
        assert get("//tmp/t2/@owner") == "oliver"

    @authors("shakurov")
    def test_builtin_versioned_attributes(self):
        create(
            "table",
            "//tmp/t1",
            attributes={
                "optimize_for": "lookup",
                "compression_codec": "zlib_6",
                "erasure_codec": "reed_solomon_6_3",
            },
        )

        assert get("//tmp/t1/@optimize_for") == "lookup"
        assert get("//tmp/t1/@compression_codec") == "zlib_6"
        assert get("//tmp/t1/@erasure_codec") == "reed_solomon_6_3"
        assert not get("//tmp/t1/@enable_striped_erasure")
        assert not get("//tmp/t1/@enable_skynet_sharing")
        assert get("//tmp/t1/@chunk_merger_mode") == "none"

        tx = start_transaction()

        set("//tmp/t1/@optimize_for", "scan", tx=tx)
        set("//tmp/t1/@compression_codec", "zlib_9", tx=tx)
        set("//tmp/t1/@erasure_codec", "lrc_12_2_2", tx=tx)
        set("//tmp/t1/@enable_striped_erasure", True, tx=tx)
        set("//tmp/t1/@enable_skynet_sharing", True, tx=tx)
        set("//tmp/t1/@chunk_merger_mode", "deep", tx=tx)

        assert get("//tmp/t1/@optimize_for") == "lookup"
        assert get("//tmp/t1/@compression_codec") == "zlib_6"
        assert get("//tmp/t1/@erasure_codec") == "reed_solomon_6_3"
        assert not get("//tmp/t1/@enable_striped_erasure")
        assert not get("//tmp/t1/@enable_skynet_sharing")
        assert get("//tmp/t1/@chunk_merger_mode") == "none"

        assert get("//tmp/t1/@optimize_for", tx=tx) == "scan"
        assert get("//tmp/t1/@compression_codec", tx=tx) == "zlib_9"
        assert get("//tmp/t1/@erasure_codec", tx=tx) == "lrc_12_2_2"
        assert get("//tmp/t1/@enable_striped_erasure", tx=tx)
        assert get("//tmp/t1/@enable_skynet_sharing", tx=tx)
        assert get("//tmp/t1/@chunk_merger_mode", tx=tx) == "deep"

        commit_transaction(tx)

        assert get("//tmp/t1/@optimize_for") == "scan"
        assert get("//tmp/t1/@compression_codec") == "zlib_9"
        assert get("//tmp/t1/@erasure_codec") == "lrc_12_2_2"
        assert get("//tmp/t1/@enable_striped_erasure")
        assert get("//tmp/t1/@enable_skynet_sharing")
        assert get("//tmp/t1/@chunk_merger_mode") == "deep"

    @authors("danilalexeev")
    def test_annotation_attribute(self):
        create("map_node", "//tmp/test_node")
        create("map_node", "//tmp/test_node/child")
        set("//tmp/test_node/@annotation", "test_node")
        assert get("//tmp/test_node/@annotation") == "test_node"
        assert get("//tmp/test_node/child/@annotation") == "test_node"
        assert get("//tmp/test_node/child/@annotation_path") == "//tmp/test_node"

        create("map_node", "//tmp/parent")
        create("map_node", "//tmp/parent/empty_node")
        set("//tmp/parent/@annotation", "tmp")

        assert get("//tmp/test_node/@annotation") == get("//tmp/test_node/child/@annotation") == "test_node"
        assert get("//tmp/parent/empty_node/@annotation") == "tmp"
        assert get("//tmp/parent/empty_node/@annotation_path") == "//tmp/parent"

        remove("//tmp/parent/@annotation")
        assert get("//tmp/parent/empty_node/@annotation") == yson.YsonEntity()

        set("//tmp/parent/@annotation", "test")
        set("//tmp/parent/@annotation", None)
        assert get("//tmp/parent/@annotation") == yson.YsonEntity()

    @authors("danilalexeev")
    def test_annotation_errors(self):
        create("map_node", "//tmp/test_node")
        assert get("//tmp/test_node/@annotation") == yson.YsonEntity()
        assert get("//tmp/test_node/@annotation_path") == yson.YsonEntity()
        with raises_yt_error("Annotation is too long"):
            set("//tmp/test_node/@annotation", "a" * 1025)
        with raises_yt_error("Only ASCII alphanumeric, white-space and punctuation characters are allowed in annotations"):
            set("//tmp/test_node/@annotation", chr(255))
        set("//tmp/test_node/@annotation", printable)

    @authors("danilalexeev")
    def test_annotation_transaction(self):
        create("map_node", "//tmp/test_node")
        create("map_node", "//tmp/test_node/child")

        def exists(path_to_attribute):
            return get(path_to_attribute) not in [None, ""]

        tx = start_transaction()
        set("//tmp/test_node/@annotation", "test", tx=tx)
        assert not exists("//tmp/test_node/@annotation")
        assert not exists("//tmp/test_node/child/@annotation")
        commit_transaction(tx)
        assert exists("//tmp/test_node/@annotation")
        assert exists("//tmp/test_node/child/@annotation")

        tx = start_transaction()
        remove("//tmp/test_node/@annotation", tx=tx)
        assert exists("//tmp/test_node/@annotation")
        assert exists("//tmp/test_node/child/@annotation")
        commit_transaction(tx)
        assert not exists("//tmp/test_node/@annotation")
        assert not exists("//tmp/test_node/child/@annotation")

    @authors("danilalexeev")
    @with_portals_dir
    def test_annotation_clone(self):
        create("map_node", "//tmp/test_node")
        create("map_node", "//tmp/test_node/child")
        set("//tmp/test_node/@annotation", "test")
        move("//tmp/test_node", "//portals/test")
        assert get("//portals/test/@annotation") == get("//portals/test/child/@annotation") == "test"

    @authors("theevilbird")
    def test_immediate_annotation_attribute(self):
        create("map_node", "//tmp/test_node")
        create("map_node", "//tmp/test_node/child")
        assert get("//tmp/test_node/@immediate_annotation") == yson.YsonEntity()
        assert get("//tmp/test_node/child/@immediate_annotation") == yson.YsonEntity()

        set("//tmp/test_node/@annotation", "test_node")
        assert get("//tmp/test_node/@immediate_annotation") == "test_node"
        assert get("//tmp/test_node/child/@immediate_annotation") == yson.YsonEntity()

        set("//tmp/test_node/child/@annotation", "child_node")
        assert get("//tmp/test_node/@immediate_annotation") == "test_node"
        assert get("//tmp/test_node/child/@immediate_annotation") == "child_node"
        assert get("//tmp/test_node/child/@annotation") == "child_node"

        remove("//tmp/test_node/@annotation")
        assert get("//tmp/test_node/@immediate_annotation") == yson.YsonEntity()
        assert get("//tmp/test_node/child/@immediate_annotation") == "child_node"

        with raises_yt_error():
            set("//tmp/test_node/@immediate_annotation", "test")

    @authors("shakurov")
    def test_recursive_copy_sets_parent_on_branched_node(self):
        create_user("u")

        tx = start_transaction(authenticated_user="u")

        create("table", "//tmp/d1/d2/src/t", tx=tx, recursive=True, authenticated_user="u")
        copy(
            "//tmp/d1/d2/src",
            "//tmp/d1/d2/dst",
            tx=tx,
            recursive=True,
            authenticated_user="u",
        )

        tx2 = start_transaction(tx=tx, authenticated_user="u")
        # Must not throw.
        lock("//tmp/d1/d2/dst/t", tx=tx2, mode="snapshot", authenticated_user="u")

    @authors("avmatrosov")
    def test_preserve_owner(self):
        create("map_node", "//tmp/x")
        create_user("u1")
        create("table", "//tmp/x/1", authenticated_user="u1")

        copy("//tmp/x/1", "//tmp/x/2", preserve_owner=True)
        assert get("//tmp/x/1/@owner") == "u1"
        assert get("//tmp/x/2/@owner") == "u1"

        move("//tmp/x/1", "//tmp/x/3", preserve_owner=True)
        assert get("//tmp/x/3/@owner") == "u1"

    @authors("avmatrosov")
    def test_preserve_owner_transaction(self):
        create("map_node", "//tmp/x")
        create_user("u1")
        create("table", "//tmp/x/1", authenticated_user="u1")
        tx = start_transaction()

        copy("//tmp/x/1", "//tmp/x/2", tx=tx, preserve_owner=True)
        assert get("//tmp/x/2/@owner", tx=tx) == "u1"

        commit_transaction(tx)
        assert get("//tmp/x/2/@owner") == "u1"

    @authors("danilalexeev")
    def test_preserve_acl(self):
        create("table", "//tmp/t1")

        set("//tmp/t1/@inherit_acl", False)
        acl = [make_ace("deny", "guest", "write")]
        set("//tmp/t1/@acl", acl)
        copy("//tmp/t1", "//tmp/t2", preserve_acl=True)
        move("//tmp/t1", "//tmp/t3", preserve_acl=True)

        assert not get("//tmp/t2/@inherit_acl")
        assert not get("//tmp/t3/@inherit_acl")
        assert_items_equal(get("//tmp/t2/@acl"), acl)
        assert_items_equal(get("//tmp/t3/@acl"), acl)

    @authors("achains")
    def test_preserve_acl_transaction(self):
        create("table", "//tmp/t1")

        set("//tmp/t1/@inherit_acl", False)
        acl = [make_ace("deny", "guest", "write")]
        set("//tmp/t1/@acl", acl)

        tx = start_transaction()
        copy("//tmp/t1", "//tmp/t2", preserve_acl=True, tx=tx)
        move("//tmp/t1", "//tmp/t3", preserve_acl=True, tx=tx)

        assert not get("//tmp/t2/@inherit_acl", tx=tx)
        assert not get("//tmp/t3/@inherit_acl", tx=tx)
        assert_items_equal(get("//tmp/t2/@acl", tx=tx), acl)
        assert_items_equal(get("//tmp/t3/@acl", tx=tx), acl)

        commit_transaction(tx)

        assert not get("//tmp/t2/@inherit_acl")
        assert not get("//tmp/t3/@inherit_acl")
        assert_items_equal(get("//tmp/t2/@acl"), acl)
        assert_items_equal(get("//tmp/t3/@acl"), acl)

    @authors("danilalexeev")
    def test_preserve_acl_without_rights(self):
        create_user("u")
        create("table", "//tmp/t1", authenticated_user="u")
        create("map_node", "//tmp/test")

        set("//tmp/t1/@inherit_acl", False)
        acl = [make_ace("allow", "u", "read"), make_ace("allow", "u", "remove")]
        set("//tmp/t1/@acl", acl)

        access_denied = 'Access denied for user "u": "administer" permission for node //tmp/test is not allowed'
        with raises_yt_error(access_denied):
            copy("//tmp/t1", "//tmp/test/t2", preserve_acl=True, authenticated_user="u")
        with raises_yt_error(access_denied):
            move("//tmp/t1", "//tmp/test/t2", preserve_acl=True, authenticated_user="u")

        # COMPAT(koloshmet)
        set("//sys/@config/cypress_manager/enable_preserve_acl_during_move", True)
        move("//tmp/t1", "//tmp/test/t2", authenticated_user="u")

    @authors("avmatrosov")
    def test_lock_existing_create(self):
        tx = start_transaction()
        create("table", "//tmp/x")
        create("table", "//tmp/x", tx=tx, ignore_existing=True, lock_existing=True)
        assert len(get("//tmp/x/@locks")) == 1
        commit_transaction(tx)
        assert len(get("//tmp/x/@locks")) == 0

    @authors("avmatrosov")
    def test_lock_existing_copy(self):
        tx = start_transaction()
        create("table", "//tmp/x")
        create("table", "//tmp/m")
        copy("//tmp/m", "//tmp/x", tx=tx, ignore_existing=True, lock_existing=True)
        assert len(get("//tmp/x/@locks")) == 1
        commit_transaction(tx)
        assert len(get("//tmp/x/@locks")) == 0

    @authors("koloshmet")
    def test_lock_existing_create_without_ignore_existing_fail(self):
        create("table", "//tmp/x")
        with raises_yt_error("Cannot specify"):
            create("map_node", "//tmp/x", lock_existing=True)

    @authors("koloshmet")
    def test_lock_existing_move_errors(self):
        create("table", "//tmp/x")
        create("table", "//tmp/x1")
        with raises_yt_error(".* already exists"):
            move("//tmp/x", "//tmp/x1", ignore_existing=True, lock_existing=True)

    @authors("babenko", "kvk1920")
    def test_malformed_clone_src(self):
        create("map_node", "//tmp/m")
        create("table", "//tmp/m/t1")
        copy("//tmp/m&/t1", "//tmp/t2", force=True)
        copy("//tmp/m/t1&", "//tmp/t2", force=True)
        error = "has unexpected suffix"
        if self.ENABLE_TMP_ROOTSTOCK:
            error = 'Expected "literal" in YPath but found "slash" token "/"'
        with raises_yt_error(error):
            copy("//tmp/m//t1", "//tmp/t2", force=True)
        if self.ENABLE_TMP_ROOTSTOCK:
            error = 'Unexpected end-of-string in YPath'
        with raises_yt_error(error):
            copy("//tmp/m/t1/", "//tmp/t2", force=True)
        if self.ENABLE_TMP_ROOTSTOCK:
            error = '"Copy" method is not supported'
        with raises_yt_error(error):
            copy("//tmp/m/t1/@attr", "//tmp/t2", force=True)

    @authors("kvk1920")
    def test_multiset_attributes(self):
        multiset_attributes("//tmp/@", {"a": 1, "b": 2})
        assert get("//tmp/@a") == 1
        assert get("//tmp/@b") == 2
        multiset_attributes("//tmp/@", {"b": 3, "c": 4})
        assert get("//tmp/@a") == 1
        assert get("//tmp/@b") == 3
        assert get("//tmp/@c") == 4

        set("//tmp/@m", {})

        multiset_attributes("//tmp/@m", {"x": 5, "y": 6})
        assert get("//tmp/@m/x", 5)
        assert get("//tmp/@m/y", 6)

        multiset_attributes("//tmp/@", {"m/y": 7, "m/z": 8})
        assert get("//tmp/@m/x", 5)
        assert get("//tmp/@m/y", 7)
        assert get("//tmp/@m/y", 8)

    @authors("gritukan")
    def test_multiset_attributes_invalid(self):
        with raises_yt_error("Expected .* in YPath but found .*"):
            multiset_attributes("//tmp", {"a": 1})
        with raises_yt_error("Empty attribute names are not allowed"):
            multiset_attributes("//tmp/@", {"": 2})
        with raises_yt_error("Custom attribute .* is not found"):
            multiset_attributes("//tmp/@", {"a/b": 3})
        with raises_yt_error("Builtin attribute .* cannot be set"):
            multiset_attributes("//tmp/@", {"ref_counter": 5})
        with raises_yt_error("Node .* has no child with key .*"):
            multiset_attributes("//tmp/unexisting_node/@", {"m/y": 7, "m/z": 8})

    @authors("gritukan")
    def test_multiset_attributes_nonatomicity(self):
        # This test relies on subrequests execution in lexicographic sorted order.
        # It might be changed in the future.

        with raises_yt_error("Custom attribute .* is not found"):
            multiset_attributes("//tmp/@", {"a": 1, "b/x": 2, "c": 3})
        attributes = get("//tmp/@")
        assert attributes["a"] == 1
        assert "b" not in attributes
        assert "c" not in attributes

    @authors("gritukan")
    def test_multiset_attributes_tricky(self):
        # Result of these commands depends on order of subrequests execution.
        # We assume that it's undefined, so check that result is consistent
        # with some ordering of subrequests and that master doesn't crash.

        try:
            multiset_attributes("//tmp/@", {"a": {}, "a/b": 1})
            assert get("//tmp/@a") == {"b": 1}
        except YtError:
            assert "a" not in get("//tmp/@a")

        with raises_yt_error("Builtin attribute .* cannot be set"):
            multiset_attributes("//tmp/@", {"a": 1, "id": 2, "z": 3})

        attributes = get("//tmp/@")
        if "a" in attributes:
            assert attributes["a"] == 1
        if "c" in attributes:
            assert attributes["c"] == 3

        set("//tmp/@a", {})
        multiset_attributes("//tmp/@", {"a": {"b": 2}, "a/b": 3})
        assert get("//tmp/@a/b") == 2 or get("//tmp/@a/b") == 3

        multiset_attributes("//tmp/@", {"a": 5})
        assert get("//tmp/@a") == 4 or get("//tmp/@a") == 5

    @authors("danilalexeev")
    def test_multiset_attributes_permissions(self):
        create_user("u1")
        create_user("u2")
        create("document", "//tmp/doc", authenticated_user="u1")
        set("//tmp/doc/@acl", [make_ace("deny", "u2", "write")])

        multiset_attributes("//tmp/doc/@", {"a": 1}, authenticated_user="u1")
        assert get("//tmp/doc/@a") == 1

        with raises_yt_error("Access denied"):
            multiset_attributes("//tmp/doc/@", {"a": 2}, authenticated_user="u2")
        assert get("//tmp/doc/@a") == 1

        multiset_attributes("//tmp/doc/@", {"a": 3})
        assert get("//tmp/doc/@a") == 3

    @authors("kvk1920")
    def test_multiset_attributes_transaction(self):
        tx1 = start_transaction()
        tx2 = start_transaction()
        multiset_attributes("//tmp/@", {"a": 1}, tx=tx1)
        multiset_attributes("//tmp/@", {"b": 2}, tx=tx2)
        commit_transaction(tx1)
        commit_transaction(tx2)
        assert get("//tmp/@a") == 1
        assert get("//tmp/@b") == 2

        tx3 = start_transaction()
        tx4 = start_transaction()
        multiset_attributes("//tmp/@", {"a": 3}, tx=tx3)
        with raises_yt_error("Cannot take lock for attribute .* of node .* since this attribute is locked by concurrent transaction .*"):
            multiset_attributes("//tmp/@", {"a": 4}, tx=tx4)
        commit_transaction(tx3)
        assert get("//tmp/@a") == 3
        assert get("//tmp/@b") == 2

    # COMPAT(abogutskiy): alias should be removed after migration to forbidden_compression_codecs option
    @authors("ignat")
    def test_deprecated_compression_codec(self):
        create("table", "//tmp/t1")
        with raises_yt_error("Compression codec name .* is forbidden, use .* instead"):
            set("//tmp/t1/@compression_codec", "gzip_normal")
        remove("//tmp/t1")

        with raises_yt_error("Compression codec name .* is forbidden, use .* instead"):
            create("table", "//tmp/t1", attributes={"compression_codec": "gzip_normal"})

        set("//sys/@config/chunk_manager/deprecated_codec_ids", [])
        create("table", "//tmp/t1")
        remove("//tmp/t1")

        set("//sys/@config/chunk_manager/deprecated_codec_name_to_alias", {})
        create("table", "//tmp/t1", attributes={"compression_codec": "gzip_normal"})
        remove("//tmp/t1")

        create("table", "//tmp/t1")
        set("//tmp/t1/@compression_codec", "gzip_normal")
        remove("//tmp/t1")

    @authors("ignat")
    def test_forbidden_compression_codec(self):
        create("table", "//tmp/t1")
        with raises_yt_error("Compression codec name .* is forbidden, use .* instead"):
            set("//tmp/t1/@compression_codec", "gzip_normal")
        remove("//tmp/t1")
        with raises_yt_error("Compression codec name .* is forbidden, use .* instead"):
            create("table", "//tmp/t1", attributes={"compression_codec": "gzip_normal"})

        set("//sys/@config/chunk_manager/forbidden_compression_codec_ids", [])
        create("table", "//tmp/t1")
        remove("//tmp/t1")

        set("//sys/@config/chunk_manager/forbidden_compression_codec_name_to_alias", {})
        create("table", "//tmp/t1", attributes={"compression_codec": "gzip_normal"})
        remove("//tmp/t1")

        create("table", "//tmp/t1")
        set("//tmp/t1/@compression_codec", "gzip_normal")
        remove("//tmp/t1")

    @authors("abogutskiy")
    def test_forbidden_erasure_codecs(self):
        create("map_node", "//tmp/ec1", attributes={"erasure_codec": "reed_solomon_6_3"})

        set("//sys/@config/chunk_manager/forbidden_erasure_codecs", [1])  # forbid reed_solomon_6_3
        create("table", "//tmp/t1")
        with raises_yt_error("Erasure codec .* is forbidden"):
            set("//tmp/t1/@erasure_codec", "reed_solomon_6_3")
        set("//tmp/t1/@erasure_codec", "reed_solomon_3_3")
        remove("//tmp/t1")

        with raises_yt_error("Erasure codec .* is forbidden"):
            create("table", "//tmp/t1", attributes={"erasure_codec": "reed_solomon_6_3"})

        with raises_yt_error("Erasure codec .* is forbidden"):
            create("map_node", "//tmp/ec2", attributes={"erasure_codec": "reed_solomon_6_3"})

        create("table", "//tmp/t1", attributes={"erasure_codec": "reed_solomon_3_3"})
        remove("//tmp/t1")

        set("//sys/@config/chunk_manager/forbidden_erasure_codecs", [])
        create("table", "//tmp/t1", attributes={"erasure_codec": "reed_solomon_6_3"})
        remove("//tmp/t1")

        create("table", "//tmp/ec1/t1")
        remove("//tmp/ec1/t1")

        create("table", "//tmp/t1")
        set("//tmp/t1/@erasure_codec", "reed_solomon_6_3")
        remove("//tmp/t1")
        remove("//tmp/ec1")

    @authors("cookiedoth")
    @pytest.mark.parametrize(
        "create_object,object_map",
        [(create_account, "//sys/accounts"), (create_tablet_cell_bundle, "//sys/tablet_cell_bundles")])
    def test_abc(self, create_object, object_map):
        create_object("sample")
        with raises_yt_error("Missing required parameter"):
            set("{}/sample/@abc".format(object_map), {"id": 42})
        set("{}/sample/@abc".format(object_map), {"id": 42, "slug": "text"})
        with raises_yt_error("Missing required parameter"):
            remove("{}/sample/@abc/id".format(object_map))
        with raises_yt_error("Missing required parameter"):
            remove("{}/sample/@abc/slug".format(object_map))
        with raises_yt_error("Validation failed at .*"):
            set("{}/sample/@abc/id".format(object_map), -1)
        with raises_yt_error("Validation failed at .*"):
            set("{}/sample/@abc/id".format(object_map), 0)
        with raises_yt_error("Validation failed at .*"):
            set("{}/sample/@abc/name".format(object_map), "")
        set("{}/sample/@abc/name".format(object_map), "abacaba")
        remove("{}/sample/@abc/name".format(object_map))
        set("{}/sample/@abc/id".format(object_map), 43)
        remove("{}/sample/@abc".format(object_map))

    @authors("cookiedoth")
    @pytest.mark.parametrize(
        "create_object,object_map",
        [(create_account, "//sys/accounts"), (create_tablet_cell_bundle, "//sys/tablet_cell_bundles")])
    def test_abc_other_fields(self, create_object, object_map):
        create_object("sample")
        set("{}/sample/@abc".format(object_map), {"id": 42, "slug": "text"})
        set("{}/sample/@abc/foo".format(object_map), "bar")
        assert not exists("{}/sample/@abc/foo".format(object_map))

    @authors("cookiedoth")
    @pytest.mark.parametrize(
        "create_object,object_map",
        [(create_account, "//sys/accounts"), (create_tablet_cell_bundle, "//sys/tablet_cell_bundles")])
    def test_folder_id(self, create_object, object_map):
        create_object("sample")
        with raises_yt_error("Folder id .* is too long"):
            set("{}/sample/@folder_id".format(object_map), "abacaba" * 42)
        set("{}/sample/@folder_id".format(object_map), "b7189bb3-fcf3-46da-accf-52be0d4148f0")
        with raises_yt_error("Cannot parse"):
            set("{}/sample/@folder_id".format(object_map), 0)

    @authors("cookiedoth")
    @pytest.mark.parametrize(
        "create_object,object_map",
        [(create_account, "//sys/accounts"), (create_tablet_cell_bundle, "//sys/tablet_cell_bundles")])
    def test_abc_remove(self, create_object, object_map):
        create_object("sample")
        assert not exists("{}/sample/@abc".format(object_map))
        set("{}/sample/@abc".format(object_map), {"id": 42, "slug": "text"})
        assert exists("{}/sample/@abc".format(object_map))
        remove("{}/sample/@abc".format(object_map))
        assert not exists("{}/sample/@abc".format(object_map))

    @authors("cookiedoth")
    @pytest.mark.parametrize(
        "create_object,object_map",
        [(create_account, "//sys/accounts"), (create_tablet_cell_bundle, "//sys/tablet_cell_bundles")])
    def test_folder_id_remove(self, create_object, object_map):
        create_object("sample")
        assert not exists("{}/sample/@folder_id".format(object_map))
        set("{}/sample/@folder_id".format(object_map), "b7189bb3-fcf3-46da-accf-52be0d4148f0")
        assert exists("{}/sample/@folder_id".format(object_map))
        remove("{}/sample/@folder_id".format(object_map))
        assert not exists("{}/sample/@folder_id".format(object_map))

    @authors("cookiedoth")
    def test_force(self):
        create("map_node", "//tmp/a")
        with raises_yt_error("\"set\" command without \"force\" flag is forbidden"):
            set("//tmp/a", {"x": "y"})
        set("//tmp/a", {"x": "y"}, force=True)

    @authors("kvk1920")
    def test_cluster_connection_attribute(self):
        # Cluster connection is not reset between tests.
        initial_config = get("//sys/@cluster_connection")
        try:
            with raises_yt_error(".* cannot be parsed from not integer"):
                set("//sys/@cluster_connection", {"default_input_row_limit": "abacaba"})
            set("//sys/@cluster_connection", {"default_input_row_limit": 1024})
            assert {"default_input_row_limit": 1024} == get("//sys/@cluster_connection")
            set("//sys/@cluster_connection", yson.YsonEntity())
            assert isinstance(get("//sys/@cluster_connection"), yson.YsonEntity)
            remove("//sys/@cluster_connection")
            assert not exists("//sys/@cluster_connection")
        finally:
            set("//sys/@cluster_connection", initial_config)

    @authors("kvk1920")
    def test_cluster_name(self):
        with raises_yt_error("Cluster name is too long"):
            set("//sys/@cluster_name", "a" * 129)
        set("//sys/@cluster_name", "a" * 128)
        assert "a" * 128 == get("//sys/@cluster_name")
        with raises_yt_error("Only ASCII alphanumeric, white-space and punctuation characters are allowed in cluster names"):
            set("//sys/@cluster_name", "кириллица")
        remove("//sys/@cluster_name")
        assert not exists("//sys/@cluster_name")

    @authors("h0pless")
    def test_error_on_transaction_abort(self):
        set("//tmp/node", 42)

        tx = start_transaction()
        lock("//tmp/node", mode="snapshot", tx=tx)
        object_id = get("//tmp/node/@id")

        remove("//tmp/node")

        # Can't access node by path
        with raises_yt_error("Node .* has no child with key .*"):
            get("//tmp/node")

        # But it's possible using object_id
        if not self.ENABLE_TMP_ROOTSTOCK:
            assert get("#{}".format(object_id)) == 42
        assert get("#{}".format(object_id), tx=tx) == 42

        abort_transaction(tx)

        # Check that we always receive correct errors
        with raises_yt_error("No such transaction .*"):
            get("//tmp/node", tx=tx) == 42
        with raises_yt_error("No such object .*"):
            get(f"#{object_id}")
        with raises_yt_error("No such transaction .*"):
            get(f"#{object_id}", tx=tx)

    @authors("h0pless")
    def test_touch_time_without_expiration_timeout(self):
        path = "//tmp/node"
        create("map_node", path)

        with raises_yt_error("Attribute .* is not found"):
            get(f"{path}/@touch_time")

        tx = start_transaction()
        lock(path, tx=tx)
        with raises_yt_error("Attribute .* is not found"):
            get(f"{path}/@touch_time", tx=tx)

    @authors("kivedernikov")
    @pytest.mark.parametrize(
        "suppress_access_tracking",
        [True, False]
    )
    def test_touch_time(self, suppress_access_tracking):
        create("table", "//tmp/t", attributes={"expiration_timeout": 2000})
        time_0 = get("//tmp/t/@touch_time", suppress_access_tracking=suppress_access_tracking)

        wait(lambda: get("//tmp/t/@touch_time", suppress_access_tracking=suppress_access_tracking) > time_0)

    @authors("koloshmet")
    def test_touch_and_access_time_async(self):
        set("//sys/@config/cypress_manager/statistics_flush_period", 60000)
        create("table", "//tmp/t", attributes={"expiration_timeout": 30000})

        touch_time0 = get("//tmp/t/@touch_time")
        access_time0 = get("//tmp/t/@access_time")
        set("//tmp/t/@attr", "a")

        touch_time1 = get("//tmp/t/@touch_time")
        access_time1 = get("//tmp/t/@access_time")
        assert touch_time1 > touch_time0
        assert access_time1 > access_time0

    @authors("kvk1920")
    def test_yt23706(self):
        create("map_node", "//tmp/m")
        set("//tmp/m/@attr", {"a": {}})
        with raises_yt_error("Duplicate key"):
            set("//tmp/m/@attr/a", b"{b = c; b = c}", is_raw=True)
        # Shouldn't crash.
        get("//tmp")

    @authors("h0pless")
    def test_yt24775(self):
        create("map_node", "//tmp/map_node")
        set("//tmp/map_node/@compression_codec", "lz4")

        tx = start_transaction()
        set("//tmp/map_node/@compression_codec", "zstd_17", tx=tx)
        create("table", "//tmp/map_node/table", tx=tx)
        assert get("//tmp/map_node/table/@compression_codec", tx=tx) == "zstd_17"
        create("table", "//tmp/map_node/table", tx=tx, force=True)
        assert get("//tmp/map_node/table/@compression_codec", tx=tx) == "zstd_17"

    @authors("danilalexeev")
    def test_node_reachability_basic(self):
        assert get("//tmp/@reachable")

        set("//tmp/n", 1)
        assert get("//tmp/n/@reachable")

        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        map_id = create("map_node", "//tmp/m", tx=tx2)
        assert not get(f"#{map_id}/@reachable")
        assert not get(f"#{map_id}/@reachable", tx=tx1)
        assert get("//tmp/m/@reachable", tx=tx2)

        commit_transaction(tx2)
        assert not get(f"#{map_id}/@reachable")
        assert get("//tmp/m/@reachable", tx=tx1)

        commit_transaction(tx1)
        assert get(f"#{map_id}/@reachable")

    @authors("kvk1920")
    def test_access_uncommitted_node(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        m = create("map_node", "//tmp/m", tx=tx2)

        assert exists(f"#{m}", tx=tx2)
        assert exists(f"#{m}", tx=tx1)
        assert exists(f"#{m}")

        assert m == get(f"#{m}/@id", tx=tx2)
        assert m == get(f"#{m}/@id", tx=tx1)
        assert m == get(f"#{m}/@id")

        commit_transaction(tx2)

        with raises_yt_error(f"No such transaction {tx2}"):
            exists(f"#{m}", tx=tx2)
        assert exists(f"#{m}", tx=tx1)
        assert exists(f"#{m}")

        with raises_yt_error(f"No such transaction {tx2}"):
            get(f"#{m}/@id", tx=tx2)
        assert m == get(f"#{m}/@id", tx=tx1)
        assert m == get(f"#{m}/@id")

    @authors("danilalexeev")
    def test_nodes_do_not_leak_yt_24997(self):
        tx = start_transaction()
        table_id = create("map_node", "//tmp/t", tx=tx)
        abort_transaction(tx)
        gc_collect()
        assert not exists(f"#{table_id}")

    @authors("kvk1920")
    def test_document_lock_revision(self):
        create("document", "//tmp/doc")
        set("//tmp/doc", [1, 2, 3])
        revision = get("//tmp/doc/@revision")

        tx = start_transaction()
        assert lock("//tmp/doc", tx=tx)["revision"] == revision

    @authors("kvk1920")
    def test_create_with_ampersand(self):
        id1 = create("int64_node", "//tmp/i&")
        with raises_yt_error("Node .* already exists"):
            create("int64_node", "//tmp/i&")
        assert create("int64_node", "//tmp/i&", ignore_existing=True) == id1
        id2 = create("int64_node", "//tmp/i&", force=True)
        assert id1 != id2

    @authors("grphil")
    def test_backup_attributes(self):
        create_account("a1")
        create_account("a2")
        set("//sys/accounts/a1/@backup_config", {
            "backup_account": "a2",
            "backup_path": "//home/backup",
            "trim_path_prefix": "",
        })

        create("map_node", "//tmp/dir")
        create("table", "//tmp/dir/t", attributes={"account": "a1"})
        assert get("//tmp/dir/t/@table_backup_enabled")

        create("table", "//tmp/dir2/t", attributes={"account": "a2"}, recursive=True)
        assert not get("//tmp/dir2/t/@table_backup_enabled")

        remove("//sys/accounts/a1/@backup_config")
        assert not get("//tmp/dir/t/@table_backup_enabled")

    @authors("kvk1920")
    def test_lock_with_prerequisite_revision(self):
        create("map_node", "//tmp/m")
        tx = start_transaction()
        lock("//tmp/m", mode="exclusive", tx=tx, prerequisite_revisions=[{
            "path": "//tmp/m",
            "revision": get("//tmp/m/@revision"),
        }])

    @authors("h0pless")
    @pytest.mark.parametrize("detach_child", [True, False])
    def test_remove_snapshot_by_id(self, detach_child):
        table_id = create("table", "//tmp/table")
        tx = start_transaction()
        lock("//tmp/table", mode="snapshot", tx=tx)
        if detach_child:
            remove("//tmp/table")

        if self.ENABLE_TMP_ROOTSTOCK:
            expected_error = "Cannot remove snapshot-locked node .*"
        elif detach_child:
            expected_error = "Node is not a child"
        else:
            expected_error = "Cannot take .* lock for node .* since .* lock is already taken by same transaction .*"
        assert exists(f"#{table_id}", tx=tx)
        with raises_yt_error(expected_error):
            remove(f"#{table_id}", tx=tx)


##################################################################


class TestCypressMulticell(TestCypress):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    @authors("kvk1920")
    def test_invalid_external_cell_bias(self):
        with raises_yt_error("\"external_cell_bias\" must be in range"):
            create("table", "//tmp/t", attributes={"external_cell_bias": -1.0})
        with raises_yt_error("\"external_cell_bias\" must be in range"):
            create("table", "//tmp/t", attributes={"external_cell_bias": 100.0})

    @authors("shakurov")
    def test_multiset_attributes_external(self):
        set("//sys/accounts/tmp/@resource_limits/tablet_count", 10)
        schema = make_schema(
            [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ]
        )
        table_id = create_dynamic_table("//tmp/t", schema=schema, external_cell_tag=11)

        assert get("//tmp/t/@vital")
        assert get("//tmp/t/@enable_dynamic_store_read")

        multiset_attributes("//tmp/t/@", {"enable_dynamic_store_read": False, "vital": False})

        assert not get("//tmp/t/@vital")
        assert not get("//tmp/t/@enable_dynamic_store_read")

        assert not get(f"#{table_id}/@vital", driver=get_driver(1))
        # The attribute is external but let's check anyway.
        assert not get(f"#{table_id}/@enable_dynamic_store_read", driver=get_driver(1))

    @authors("babenko", "shakurov")
    def test_zero_external_cell_bias(self):
        # Unfortunately, it's difficult to actually check anything here.
        create("table", "//tmp/t", attributes={"external_cell_bias": 0.0})
        assert not exists("//tmp/t/@external_cell_bias")

    @authors("babenko", "shakurov")
    def test_nonzero_external_cell_bias(self):
        # Unfortunately, it's difficult to actually check anything here.
        create("table", "//tmp/t", attributes={"external_cell_bias": 3.0})
        assert not exists("//tmp/t/@external_cell_bias")

    @authors("shakurov")
    @pytest.mark.parametrize("use_offloading", [False, True])
    def test_virtual_map_read_authenticated_user_propagation(self, use_offloading):
        if use_offloading:
            set("//sys/@config/cypress_manager/virtual_map_read_offload_batch_size", 2)
        else:
            remove("//sys/@config/cypress_manager/virtual_map_read_offload_batch_size", force=True)

        create_user("u")
        set("//sys/users/u/@banned", True, driver=get_driver(1))
        set("//sys/users/u/@banned", True, driver=get_driver(2))

        create_tablet_cell_bundle("tcb")

        # Must not raise.
        assert "tcb" in ls("//sys/tablet_cell_bundles")

        with raises_yt_error("User .* is banned"):
            ls("//sys/tablet_cell_bundles", attributes=["tablet_actions"], authenticated_user="u")


##################################################################


class TestCypressPortal(TestCypressMulticell):
    ENABLE_MULTIDAEMON = True
    ENABLE_TMP_PORTAL = True
    NUM_SECONDARY_MASTER_CELLS = 3

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["cypress_node_host"]},
        "12": {"roles": ["chunk_host", "cypress_node_host"]},
        "13": {"roles": ["chunk_host"]},
    }

    @authors("kvk1920")
    def test_cross_cell_prerequisite_revision(self):
        tx = start_transaction()

        create("map_node", "//tmp/m")
        m_revision = get("//tmp/m/@revision")
        root_revision = get("//@revision")
        with raises_yt_error("Request is cross-cell"):
            exists("//tmp/m/@type", tx=tx, prerequisite_revisions=[{"path": "/", "revision": root_revision}])

        with raises_yt_error("Prerequisite check failed"):
            exists("//@type", tx=tx, prerequisite_revisions=[{"path": "//tmp/m", "revision": m_revision}])

    @authors("h0pless")
    @with_portals_dir
    def test_cyclic_link_through_portal(self):
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 12})

        create("map_node", "//portals/p/a/b/c", recursive=True)
        link("//portals/p/a/b/c", "//portals/p/a/l1")
        create("map_node", "//portals/p/r")
        link("//portals/p/r", "//portals/p/r/l2")
        with raises_yt_error("Failed to create link: link is cyclic"):
            link("//portals/p/a/l1", "//portals/p/a/b/c", force=True)
        with raises_yt_error("Failed to create link: link is cyclic"):
            link("//portals/p/r/l2", "//portals/p/r/l2", force=True)

    @authors("h0pless")
    @with_portals_dir
    def test_node_copy_rollback(self):
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 12})
        create("table", "//tmp/t", attributes={"external_cell_tag": 13})

        # This will provoke a rollback.
        set("//sys/@config/cypress_manager/max_locks_per_transaction_subtree", 0)
        with raises_yt_error("Cannot create \"shared\" lock for node"):
            copy("//tmp/t", "//portals/p/t")

        remove("//sys/@config/cypress_manager/max_locks_per_transaction_subtree")

    @authors("shakurov")
    @with_portals_dir
    def test_cross_shard_copy_inheritable_attributes(self):
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 12})

        create_tablet_cell_bundle("b")
        create("map_node", "//tmp/d", attributes={
            "compression_codec": "snappy",
            "tablet_cell_bundle": "b"
        })

        copy("//tmp/d", "//portals/p/d1")
        assert get("//portals/p/d1/@compression_codec") == "snappy"
        assert get("//portals/p/d1/@tablet_cell_bundle") == "b"

        tx = start_transaction()

        copy("//tmp/d", "//portals/p/d2", tx=tx)
        assert get("//portals/p/d2/@compression_codec", tx=tx) == "snappy"
        assert get("//portals/p/d2/@tablet_cell_bundle", tx=tx) == "b"

        commit_transaction(tx)

        assert get("//portals/p/d2/@compression_codec") == "snappy"
        assert get("//portals/p/d2/@tablet_cell_bundle") == "b"

    @authors("aleksandra-zh")
    @with_portals_dir
    def test_cross_shard_copy_builtin_attributes(self):
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 12})

        create(
            "table",
            "//tmp/t1",
            attributes={
                "optimize_for": "lookup",
                "compression_codec": "zlib_6",
                "erasure_codec": "reed_solomon_6_3",
                "enable_striped_erasure": True,
                "enable_skynet_sharing": True,
                "external_cell_tag": 13
            },
        )

        copy("//tmp/t1", "//portals/p/t1")

        assert get("//portals/p/t1/@optimize_for") == "lookup"
        assert get("//portals/p/t1/@compression_codec") == "zlib_6"
        assert get("//portals/p/t1/@erasure_codec") == "reed_solomon_6_3"
        assert get("//portals/p/t1/@enable_striped_erasure")
        assert get("//portals/p/t1/@enable_skynet_sharing")

        copy("//portals/p/t1", "//tmp/t2")

        assert get("//tmp/t2/@optimize_for") == "lookup"
        assert get("//tmp/t2/@compression_codec") == "zlib_6"
        assert get("//tmp/t2/@erasure_codec") == "reed_solomon_6_3"
        assert get("//tmp/t2/@enable_striped_erasure")
        assert get("//tmp/t2/@enable_skynet_sharing")

    @authors("shakurov")
    @with_portals_dir
    def test_cross_shard_copy_w_tx(self):
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 12})

        tx = start_transaction()
        create("table", "//portals/p/t1", tx=tx, attributes={"external_cell_tag": 13})
        # Must not crash.
        move("//portals/p/t1", "//tmp/t1_copy", tx=tx)

        create("table", "//tmp/t2", tx=tx, attributes={"external_cell_tag": 13})
        # Must not crash.
        move("//tmp/t2", "//portals/p/t2_copy", tx=tx)

    @authors("cherepashka")
    @with_portals_dir
    def test_access_time_in_shard_copy(self):
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 11})
        create("table", "//tmp/t1")
        creation_time = get("//tmp/t1/@access_time")
        copy("//tmp/t1", "//portals/p/t2")
        time.sleep(1)
        assert get("//tmp/t1/@access_time") > creation_time

    @authors("avmatrosov")
    @with_portals_dir
    def test_annotation_portal(self):
        set("//sys/@config/cypress_manager/graft_synchronization_period", 1000)
        set("//portals/@annotation", "test")

        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 12})
        create("map_node", "//portals/p/test")

        assert get("//portals/p/test/@annotation") == "test"

        set("//portals/@annotation", "")
        wait(lambda: get("//portals/p/test/@annotation") == "")

    @authors("avmatrosov")
    def test_annotation_attribute(self):
        pass

    @authors("avmatrosov")
    def test_annotation_errors(self):
        pass

    @authors("avmatrosov")
    @with_portals_dir
    def test_preserve_owner(self):
        create_user("u1")
        create("document", "//tmp/doc", authenticated_user="u1")
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 12})

        # test cross-cell copy
        copy("//tmp/doc", "//portals/p/doc", preserve_owner=True)
        assert get("//tmp/doc/@owner") == get("//portals/p/doc/@owner") == "u1"

    @authors("avmatrosov")
    @with_portals_dir
    def test_preserve_acl(self):
        create("document", "//tmp/t1")
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 12})

        set("//tmp/t1/@inherit_acl", False)
        acl = [make_ace("deny", "guest", "write")]
        set("//tmp/t1/@acl", acl)
        copy("//tmp/t1", "//portals/p/t2", preserve_acl=True)
        move("//tmp/t1", "//portals/p/t3", preserve_acl=True)

        assert not get("//portals/p/t2/@inherit_acl")
        assert not get("//portals/p/t3/@inherit_acl")
        assert_items_equal(get("//portals/p/t2/@acl"), acl)
        assert_items_equal(get("//portals/p/t3/@acl"), acl)

################################################################################


class TestCypressShardedTx(TestCypressPortal):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 4
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host"]},
        "12": {"roles": ["chunk_host", "cypress_node_host"]},
        "13": {"roles": ["transaction_coordinator", "chunk_host"]},
        "14": {"roles": ["transaction_coordinator"]},
    }


class TestCypressMirroredTx(TestCypressShardedTx):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    NUM_TEST_PARTITIONS = 9


##################################################################


class TestCypressRpcProxy(TestCypress):
    ENABLE_MULTIDAEMON = True
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True


class TestCypressMulticellRpcProxy(TestCypressMulticell, TestCypressRpcProxy):
    ENABLE_MULTIDAEMON = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


##################################################################


class TestCypressLeaderSwitch(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 3
    NUM_NODES = 0

    def _switch_leader(self):
        old_leader_rpc_address = get_active_primary_master_leader_address(self)
        new_leader_rpc_address = get_active_primary_master_follower_address(self)
        cell_id = get("//sys/@cell_id")
        self._do_switch_leader(cell_id, old_leader_rpc_address, new_leader_rpc_address)

    def _switch_leader_back_and_forth(self):
        old_leader_rpc_address = get_active_primary_master_leader_address(self)
        new_leader_rpc_address = get_active_primary_master_follower_address(self)
        cell_id = get("//sys/@cell_id")
        self._do_switch_leader(cell_id, old_leader_rpc_address, new_leader_rpc_address)
        self._do_switch_leader(cell_id, new_leader_rpc_address, old_leader_rpc_address)

    def _do_switch_leader(self, cell_id, old_leader_address, new_leader_address):
        # Currently, there's no way to force balancing channel and/or peer discovery
        # to refresh peers. Thus, attempting to switch leader again immediately after
        # having switched it once will result in a transient error.
        def switch_leader_with_retries():
            try:
                switch_leader(cell_id, new_leader_address)
            except YtError as error:
                if error.contains_text("Peer is not leading"):
                    return False
                else:
                    raise
            return True

        wait(lambda: switch_leader_with_retries())

        wait(lambda: is_active_primary_master_leader(new_leader_address))
        wait(lambda: is_active_primary_master_follower(old_leader_address))

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_timeout_leader_switch(self):
        create("table", "//tmp/t", attributes={"expiration_timeout": 2000})

        self._switch_leader()

        time.sleep(2.0)
        assert not exists("//tmp/t")

    @authors("shakurov")
    @flaky(max_runs=3)
    def test_expiration_time_and_timeout_leader_switch(self):
        set("//sys/@config/object_manager/enable_gc", False)
        expiration_time = str(get_current_time() + timedelta(milliseconds=5000))
        # The disappearance of this node is used as an indicator of the expiration time having been reached.
        create(
            "table",
            "//tmp/t0",
            attributes={
                "expiration_time": expiration_time,
            },
        )
        create(
            "table",
            "//tmp/t1",
            attributes={
                "expiration_timeout": 400,
                "expiration_time": expiration_time,
            },
        )
        time.sleep(0.6)
        # By now, the node should've been zombified (but not destroyed).
        assert not exists("//tmp/t1")

        self._switch_leader_back_and_forth()
        set("//sys/@config/object_manager/enable_gc", True)

        # Wait for the node to be destroyed.
        gc_collect()

        # More importantly, master should not crash when the expiration *time* is reached.
        wait(lambda: not exists("//tmp/t0"))

        time.sleep(1.0)


##################################################################

class TestCypressForbidSet(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 0

    @authors("shakurov")
    def test_map(self):
        create("map_node", "//tmp/d")
        with raises_yt_error("\"set\" command without \"force\" flag is forbidden"):
            set("//tmp/d", {})

    @authors("shakurov")
    def test_map_recursive(self):
        set("//tmp/d0", {})
        set("//tmp/d1", {"d2": {}})

    @authors("shakurov")
    def test_attrs(self):
        create("map_node", "//tmp/dir")
        set("//tmp/dir/@my_attr", 10)
        assert get("//tmp/dir/@my_attr") == 10

        set(
            "//tmp/dir/@acl/end",
            {"action": "allow", "subjects": ["root"], "permissions": ["write"]},
        )
        assert len(get("//tmp/dir/@acl")) == 1

    @authors("shakurov")
    def test_document(self):
        create("document", "//tmp/doc")
        set("//tmp/doc", {})
        set("//tmp/doc/value", 10)
        assert get("//tmp/doc/value") == 10

    @authors("shakurov")
    def test_scalars(self):
        set("//tmp/i0", 10)
        assert get("//tmp/i0") == 10
        create("int64_node", "//tmp/i1")
        set("//tmp/i1", 20)
        assert get("//tmp/i1") == 20

        create("document", "//tmp/doc")
        set("//tmp/doc", 10)
        assert get("//tmp/doc") == 10

    @authors("levysotsky")
    def test_force_set(self):
        create("int64_node", "//tmp/integer")
        set("//tmp/integer", 20, force=True)


##################################################################


class TestCypressApiVersion4(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 0

    @classmethod
    def setup_class(cls):
        super(TestCypressApiVersion4, cls).setup_class()
        config = deepcopy(cls.Env.configs["driver"])
        config["api_version"] = 4
        cls.driver = Driver(config)

    @classmethod
    def teardown_class(cls):
        cls.driver = None
        super(TestCypressApiVersion4, cls).teardown_class()

    def _execute(self, command, **kwargs):
        kwargs["driver"] = self.driver
        input_stream = BytesIO(kwargs.pop("input")) if "input" in kwargs else None
        return yson.loads(execute_command(command, kwargs, input_stream=input_stream))

    @authors("levysotsky")
    def test_create(self):
        assert "node_id" in self._execute("create", type="map_node", path="//tmp/dir")

    @authors("levysotsky")
    def test_set_and_get(self):
        assert self._execute("set", path="//tmp/a", input=b'{"b"= 3}') == {}
        assert self._execute("get", path="//tmp/a") == {"value": {"b": 3}}

    @authors("levysotsky")
    def test_list(self):
        self._execute("set", path="//tmp/map", input=b'{"a"= 1; "b"= 2; "c"= 3}')
        assert self._execute("list", path="//tmp/map") == {"value": ["a", "b", "c"]}

    @authors("levysotsky")
    def test_transaction(self):
        tx_result = self._execute("start_transaction")
        assert "transaction_id" in tx_result

    @authors("levysotsky", "shakurov")
    def test_lock_unlock(self):
        self._execute("set", path="//tmp/a", input=b'{"a"= 1}', force=True)
        result = self._execute("start_transaction")
        tx = result["transaction_id"]
        lock_result = self._execute("lock", path="//tmp/a", transaction_id=tx)
        assert "lock_id" in lock_result and "node_id" in lock_result
        assert len(get("//tmp/a/@locks")) == 1
        with raises_yt_error("Cannot take .* lock for node .* since .* lock is taken by concurrent transaction .*"):
            self._execute("set", path="//tmp/a", input=b'{"a"=2}', force=True)
        self._execute("unlock", path="//tmp/a", transaction_id=tx)
        assert len(get("//tmp/a/@locks")) == 0
        self._execute("set", path="//tmp/a", input=b'{"a"=3}', force=True)


##################################################################


class TestCypressNestingLevelLimit(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 0

    DEPTH_LIMIT = 80

    DELTA_DRIVER_CONFIG = {
        "cypress_write_yson_nesting_level_limit": DEPTH_LIMIT,
    }

    @staticmethod
    def _create_deep_object(depth):
        result = {}
        current = result
        for _ in range(depth):
            current["a"] = {}
            current = current["a"]
        return result

    def _wrap(f):
        @functools.wraps(f)
        def wrapped(self, *args, **kwargs):
            return f(*args, **kwargs)

        return wrapped

    set = _wrap(set)
    get = _wrap(get)
    create = _wrap(create)
    multiset_attributes = _wrap(multiset_attributes)

    @authors("levysotsky")
    def test_set(self):
        create("map_node", "//tmp/node")
        good_depth = self.DEPTH_LIMIT - 2
        good_obj = self._create_deep_object(good_depth)
        self.set("//tmp/node/@attr1", good_obj)

        bad_obj = self._create_deep_object(self.DEPTH_LIMIT + 1)
        with raises_yt_error("Depth limit exceeded"):
            self.set("//tmp/node/@attr2", bad_obj)

        extra_depth = 10
        for i in range(extra_depth):
            self.set("//tmp/node/@attr3" + "/a" * i, {})
        # Deep attributes can exist and be read.
        self.set("//tmp/node/@attr3" + "/a" * extra_depth, good_obj)
        assert self.get("//tmp/node/@attr3") == self._create_deep_object(good_depth + extra_depth)

    @authors("levysotsky")
    def test_create(self):
        good_depth = self.DEPTH_LIMIT - 2
        good_obj = self._create_deep_object(good_depth)
        self.create("map_node", "//tmp/node1", attributes={"attr1": good_obj})

        bad_obj = self._create_deep_object(self.DEPTH_LIMIT + 1)
        with raises_yt_error("Depth limit exceeded"):
            self.create("map_node", "//tmp/node2", attributes={"attr2": bad_obj})

    @authors("levysotsky")
    def test_multiset_attributes(self):
        create("map_node", "//tmp/node")
        good_depth = self.DEPTH_LIMIT - 2
        good_obj = self._create_deep_object(good_depth)
        self.multiset_attributes("//tmp/node/@", {"attr1": good_obj})

        bad_obj = self._create_deep_object(self.DEPTH_LIMIT + 1)
        with raises_yt_error("Depth limit exceeded"):
            self.set("//tmp/node/@", {"attr2": bad_obj})


##################################################################


class TestCypressNestingLevelLimitRpcProxy(TestCypressNestingLevelLimit):
    ENABLE_MULTIDAEMON = True
    ENABLE_RPC_PROXY = True
    ENABLE_HTTP_PROXY = True
    DRIVER_BACKEND = "rpc"

    DELTA_RPC_PROXY_CONFIG = {
        "cluster_connection": {
            "cypress_write_yson_nesting_level_limit": TestCypressNestingLevelLimit.DEPTH_LIMIT,
        }
    }


##################################################################


class TestCypressNestingLevelLimitHttpProxy(TestCypressNestingLevelLimit):
    ENABLE_MULTIDAEMON = True
    ENABLE_HTTP_PROXY = True
    NUM_HTTP_PROXIES = 1

    DELTA_HTTP_PROXY_CONFIG = {
        "cluster_connection": {
            "cypress_write_yson_nesting_level_limit": TestCypressNestingLevelLimit.DEPTH_LIMIT,
        }
    }

    def _get_proxy_address(self):
        return "http://" + self.Env.get_proxy_address()

    def _execute_command(self, method, command_name, params, input_stream=None):
        headers = {
            "X-YT-Parameters": yson.dumps(params),
            "X-YT-Header-Format": "<format=text>yson",
            "X-YT-Input-Format": "<format=text>yson",
            "X-YT-Output-Format": "<format=text>yson",
        }
        rsp = requests.request(
            method,
            "{}/api/v4/{}".format(self._get_proxy_address(), command_name),
            headers=headers,
            data=input_stream,
        )
        if "X-YT-Error" in rsp.headers:
            assert "X-YT-Framing" not in rsp.headers
            raise YtResponseError(json.loads(rsp.headers.get("X-YT-Error")))
        rsp.raise_for_status()
        return yson.loads(rsp.content)

    def set(self, path, value, **kwargs):
        kwargs["path"] = path
        value = yson.dumps(value)
        self._execute_command("PUT", "set", kwargs, input_stream=BytesIO(value))

    def get(self, path, **kwargs):
        kwargs["path"] = path
        return self._execute_command("GET", "get", kwargs)["value"]

    def create(self, object_type, path, **kwargs):
        kwargs["type"] = object_type
        kwargs["path"] = path
        self._execute_command("POST", "create", kwargs)

    def multiset_attributes(self, path, subrequests, **kwargs):
        subrequests = yson.dumps(subrequests)
        kwargs["path"] = path
        self._execute_command("PUT", "multiset_attributes", kwargs, input_stream=BytesIO(subrequests))


class TestBuiltinAttributesRevision(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    USE_DYNAMIC_TABLES = True

    @authors("kvk1920")
    def test_changing_builtin_attribute_increases_revision_yt_16764(self):
        set("//sys/accounts/tmp/@resource_limits/tablet_count", 1)
        sync_create_cells(1)
        create_user("u")
        create("table", "//tmp/t", attributes={"dynamic": True, "schema": [
            {"name": "ShardId", "type": "uint64", "sort_order": "ascending"},
            {"name": "Offset", "type": "uint64"},
        ]})
        sync_mount_table("//tmp/t")

        attributes = {
            "treat_as_queue_consumer": True,
            "queue_agent_stage": "testing",
            "owner": "u",
            "vital_queue_consumer": True,
            "acl": [make_ace("deny", "guest", "write")]
        }

        for attr, value in attributes.items():
            old_revision = get("//tmp/t/@attribute_revision")
            set(f"//tmp/t/@{attr}", value)
            assert get(f"//tmp/t/@{attr}") == value
            assert get("//tmp/t/@attribute_revision") > old_revision


##################################################################


class TestAccessControlObjects(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 1

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
    }

    @authors("shakurov")
    def test_access_control_object_creation(self):
        # Namespace is required.
        with raises_yt_error("Attribute .* is not found"):
            execute_command("create", {
                "type": "access_control_object",
                "attributes": {
                    "name": "garfield"
                }
            })

        with raises_yt_error("Access control object namespace \"bears\" not found"):
            create_access_control_object("garfield", "bears")

        create_access_control_object_namespace("cats")
        assert exists("//sys/access_control_object_namespaces/cats")
        assert exists("//sys/access_control_object_namespaces/cats/@name")

        create_access_control_object("garfield", "cats")
        assert exists("//sys/access_control_object_namespaces/cats/garfield")
        assert get("//sys/access_control_object_namespaces/cats/garfield/@name") == "garfield"
        assert get("//sys/access_control_object_namespaces/cats/garfield/@namespace") == "cats"
        assert exists("//sys/access_control_object_namespaces/cats/garfield/principal")
        assert exists("//sys/access_control_object_namespaces/cats/garfield/principal/@acl")
        assert exists("//sys/access_control_object_namespaces/cats/garfield/principal/@owner")

        # @namespace is read-only.
        create_access_control_object_namespace("dogs")
        with raises_yt_error("Builtin attribute .* cannot be set"):
            set("//sys/access_control_object_namespaces/cats/garfield/@namespace", "dogs")

        create_access_control_object("tom", "cats")
        assert sorted(ls("//sys/access_control_object_namespaces/cats")) == ["garfield", "tom"]

    @authors("shakurov", "ni-stoiko")
    def test_access_control_object_removal(self):
        create_access_control_object_namespace("cats")
        create_access_control_object_namespace("dogs")
        create_access_control_object("tom", "cats")
        create_access_control_object("garfield", "cats")
        create_access_control_object("snoopy", "dogs")
        create_access_control_object("spike", "dogs")

        with raises_yt_error("Cannot remove non-empty composite node"):
            remove("//sys/access_control_object_namespaces/cats", recursive=False)

        remove("//sys/access_control_object_namespaces/cats/tom")
        assert ls("//sys/access_control_object_namespaces/cats") == ["garfield"]

        remove("//sys/access_control_object_namespaces/cats/garfield")
        assert ls("//sys/access_control_object_namespaces/cats") == []

        remove("//sys/access_control_object_namespaces/cats")
        assert "cats" not in ls("//sys/access_control_object_namespaces")
        assert "dogs" in ls("//sys/access_control_object_namespaces")

        remove("//sys/access_control_object_namespaces/dogs", force=True)
        assert "dogs" not in ls("//sys/access_control_object_namespaces")

    @authors("shakurov")
    def test_access_control_object_permissions(self):
        create_user("dog")
        create_user("cat")
        create_user("rat")

        create_access_control_object_namespace(
            "animal_shelters",
            attributes={"acl": [
                make_ace("allow", "dog", "read"),
                make_ace("allow", "cat", "read"),
                make_ace("deny", "rat", "read")
            ]})

        create_access_control_object(
            "dogs_house",
            "animal_shelters",
            attributes={
                "acl": [
                    make_ace("allow", "dog", "write"),
                    make_ace("deny", "cat", "read"),
                ]
            })

        get("//sys/access_control_object_namespaces/animal_shelters/@acl")
        get("//sys/access_control_object_namespaces/animal_shelters/dogs_house/@acl")
        get("//sys/access_control_object_namespaces/animal_shelters/dogs_house/@effective_acl")

        assert check_permission("dog", "read", "//sys/access_control_object_namespaces/animal_shelters/dogs_house")["action"] == "allow"
        assert check_permission("dog", "write", "//sys/access_control_object_namespaces/animal_shelters/dogs_house")["action"] == "allow"
        assert check_permission("cat", "read", "//sys/access_control_object_namespaces/animal_shelters/dogs_house")["action"] == "deny"

        assert check_permission("rat", "read", "//sys/access_control_object_namespaces/animal_shelters/dogs_house")["action"] == "deny"
        set("//sys/access_control_object_namespaces/animal_shelters/@acl/2", make_ace("allow", "rat", "read"))
        assert check_permission("rat", "read", "//sys/access_control_object_namespaces/animal_shelters/dogs_house")["action"] == "allow"

        assert not get("//sys/access_control_object_namespaces/animal_shelters/dogs_house/principal/@inherit_acl")
        with raises_yt_error("Builtin attribute .* cannot be set"):
            set("//sys/access_control_object_namespaces/animal_shelters/dogs_house/principal/@inherit_acl", True)

        # Principal ACL inherits nothing, so this should still be denied.
        assert check_permission("rat", "read", "//sys/access_control_object_namespaces/animal_shelters/dogs_house/principal")["action"] == "deny"

        set("//sys/access_control_object_namespaces/animal_shelters/dogs_house/@acl/end", make_ace("allow", "rat", "read"))

        assert check_permission("rat", "read", "//sys/access_control_object_namespaces/animal_shelters/dogs_house/principal")["action"] == "deny"

        set("//sys/access_control_object_namespaces/animal_shelters/dogs_house/principal/@acl/end", make_ace("allow", "rat", "read"))
        assert check_permission("rat", "read", "//sys/access_control_object_namespaces/animal_shelters/dogs_house/principal")["action"] == "allow"
        assert get("//sys/access_control_object_namespaces/animal_shelters/dogs_house/principal/@acl") == \
            get("//sys/access_control_object_namespaces/animal_shelters/dogs_house/principal/@effective_acl")

    @authors("cherepashka")
    def test_full_read_check_permission(self):
        create_user("dog")
        schema = [{"name": "x", "type": "int64"}, {"name": "y", "type": "int64"}]
        create("table", "//tmp/t", attributes={"schema": schema})
        with raises_yt_error("Cannot specify columns for \"full_read\" permission check"):
            check_permission("dog", "full_read", "//tmp/t", columns=["x"])

    @authors("shakurov")
    def test_access_control_object_replication(self):
        create_access_control_object_namespace("cats")
        create_access_control_object("tom", "cats")
        create_user("tom")

        acl = [make_ace("allow", "tom", "read")]

        set("//sys/access_control_object_namespaces/cats/tom/principal/@acl", acl)
        assert get("//sys/access_control_object_namespaces/cats/tom/@principal_acl") == acl
        assert get("//sys/access_control_object_namespaces/cats/tom/@principal_acl", driver=get_driver(1)) == acl
        assert get("//sys/access_control_object_namespaces/cats/tom/principal/@acl", driver=get_driver(1)) == acl

        assert get("//sys/access_control_object_namespaces/cats/tom/@principal_owner", driver=get_driver(1)) == "root"
        assert get("//sys/access_control_object_namespaces/cats/tom/principal/@owner", driver=get_driver(1)) == "root"

        set("//sys/access_control_object_namespaces/cats/tom/principal/@owner", "tom")
        assert get("//sys/access_control_object_namespaces/cats/tom/@principal_owner") == "tom"
        assert get("//sys/access_control_object_namespaces/cats/tom/@principal_owner", driver=get_driver(1)) == "tom"
        assert get("//sys/access_control_object_namespaces/cats/tom/principal/@owner", driver=get_driver(1)) == "tom"

        remove("//sys/access_control_object_namespaces/cats/tom/principal/@owner")
        assert not exists("//sys/access_control_object_namespaces/cats/tom/@principal_owner")
        assert not exists("//sys/access_control_object_namespaces/cats/tom/@principal_owner", driver=get_driver(1))
        assert not exists("//sys/access_control_object_namespaces/cats/tom/principal/@owner", driver=get_driver(1))

        remove("//sys/access_control_object_namespaces/cats/tom")
        assert not exists("//sys/access_control_object_namespaces/cats/tom")
        assert not exists("//sys/access_control_object_namespaces/cats/tom", driver=get_driver(1))

        remove("//sys/access_control_object_namespaces/cats")
        assert not exists("//sys/access_control_object_namespaces/cats")
        assert not exists("//sys/access_control_object_namespaces/cats", driver=get_driver(1))

    @authors("shakurov")
    def test_access_control_object_remove(self):
        create_access_control_object_namespace("cats")
        create_access_control_object("tom", "cats")
        create_access_control_object("garfield", "cats")

        # Should not crash.
        remove("//sys/access_control_object_namespaces/cats/tom/*")

        remove("//sys/access_control_object_namespaces/cats/*")
        assert not exists("//sys/access_control_object_namespaces/cats/tom")
        assert not exists("//sys/access_control_object_namespaces/cats/garfield")

    @authors("shakurov")
    def test_access_control_object_replace_not_supported(self):
        create_access_control_object_namespace("cats")

        with raises_yt_error(".* already exists"):
            create_access_control_object_namespace("cats")

        with raises_yt_error(".* already exists"):
            create_access_control_object_namespace("cats", force=True)

        create_access_control_object("tom", "cats")

        with raises_yt_error(".* already exists"):
            create_access_control_object("tom", "cats")

        with raises_yt_error(".* already exists"):
            create_access_control_object("tom", "cats")


################################################################################


class TestCypressSequoia(TestCypressMulticell):
    ENABLE_MULTIDAEMON = True
    NUM_NODES = 5
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    NUM_TEST_PARTITIONS = 12
    NUM_SECONDARY_MASTER_CELLS = 3
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["sequoia_node_host"]},
        # Master cell with tag 11 is reserved for portals.
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["sequoia_node_host"]},
        "13": {"roles": ["chunk_host"]},
    }

    @authors("h0pless")
    def test_copy_table_snapshot_permissions(self):
        create_user("snapshot_lover")
        create("map_node", "//tmp/map_node", attributes={
            "inherit_acl": False,
            "acl": [make_ace("allow", "snapshot_lover", ["read", "write", "modify_children"])],
        })
        src_path = "//tmp/map_node/original"
        original_node_id = create("table", src_path)

        tx = start_transaction(authenticated_user="snapshot_lover")
        lock(src_path, tx=tx, mode="snapshot", authenticated_user="snapshot_lover")
        # Should not throw.
        copy(
            f"#{original_node_id}",
            "//tmp/map_node/before_replacement",
            tx=tx,
            authenticated_user="snapshot_lover",
        )

        create("table", src_path, force=True)
        # Should not throw.
        copy(
            f"#{original_node_id}",
            "//tmp/map_node/after_replacement",
            tx=tx,
            authenticated_user="snapshot_lover",
        )

    @authors("theevilbird")
    def test_unstaged_nodes_nested_tx(self):
        create_account("sparrow")
        create("map_node", "//tmp/d", attributes={"account": "sparrow"})
        wait(lambda: get("//sys/accounts/sparrow/@resource_usage/node_count") == 1)

        tx1 = start_transaction()
        tx2 = start_transaction()
        tx3 = start_transaction(tx=tx2)

        lock("//tmp/d", tx=tx1, mode="exclusive")

        with raises_yt_error(f"Cannot take lock for child \"t\" of node //tmp/d since this child is locked by concurrent transaction {tx1}"):
            create("table", "//tmp/d/t", tx=tx3)

        gc_collect()

        # node_count is 2 because exclusive lock branches node.
        wait(lambda: get("//sys/accounts/sparrow/@resource_usage/node_count") == 2)

        for tx in [tx2, tx3]:
            locked_node_ids = get(f"#{tx}/@locked_node_ids")
            for cell, ids in locked_node_ids.items():
                assert len(ids) == 0

            branched_node_ids = get(f"#{tx}/@branched_node_ids")
            for cell, ids in branched_node_ids.items():
                assert len(ids) == 0

    @authors("kvk1920")
    def test_cross_cell_revision(self):
        last_revision = 0
        for i in range(20):
            node_id = create("document", f"//tmp/doc{i}", attributes={"value": {}})
            new_revision = get(f"#{node_id}/@revision")
            assert last_revision < new_revision
            last_revision = new_revision

        for i in range(20):
            set(f"//tmp/doc{i}/value", 123)
            new_revision = get(f"//tmp/doc{i}/@revision")
            assert last_revision < new_revision
            last_revision = new_revision
