from yt_env_setup import (
    YTEnvSetup, with_additional_threads, Restarter, MASTERS_SERVICE, is_asan_build)

from yt_commands import (
    authors, create, ls, get, remove, raises_yt_error,
    exists, set, copy, move, gc_collect, write_table, read_table, create_user, get_driver,
    start_transaction, abort_transaction, commit_transaction, wait, lock,
    execute_batch, make_batch_request, get_batch_output, print_debug, make_ace,
    create_cypress_proxy_bypass_driver, create_tablet_cell_bundle, remove_tablet_cell_bundle,
)

from yt_sequoia_helpers import (
    select_rows_from_ground, select_paths_from_ground,
    lookup_cypress_transaction, select_cypress_transaction_replicas,
    select_cypress_transaction_descendants, clear_table_in_ground,
    select_cypress_transaction_prerequisites, lookup_rows_in_ground,
    mangle_sequoia_path, demangle_sequoia_path, insert_rows_to_ground,
)

from yt_driver_bindings import Driver

import yt_error_codes

from yt.sequoia_tools import DESCRIPTORS

from yt_helpers import profiler_factory

from yt.common import YT_DATETIME_FORMAT_STRING

import yt.yson as yson

import pytest
from flaky import flaky

import builtins
from collections import namedtuple
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import itertools
from random import randint
from time import sleep

# COMPAT(ngc224): drop after opensource tests migration to python >= 3.12
try:
    from typing import override
except ImportError:
    def override(function):
        return function

##################################################################


class TestSequoiaEnvSetup(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    NUM_MASTERS = 1
    NUM_CLOCKS = 1
    NUM_NODES = 3
    NUM_SECONDARY_MASTER_CELLS = 1
    NUM_REMOTE_CLUSTERS = 2
    USE_SEQUOIA_REMOTE_0 = False

    @authors("h0pless")
    def test1(self):
        sleep(10)  # Just don't crash...
        assert True

    @authors("h0pless")
    def test2(self):
        sleep(10)  # Just don't crash... (again)
        assert True


##################################################################


class TestSequoiaInternals(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    VALIDATE_SEQUOIA_TREE_CONSISTENCY = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    NUM_CYPRESS_PROXIES = 2

    NUM_SECONDARY_MASTER_CELLS = 3
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["sequoia_node_host"]},
        # Master cell with tag 11 is reserved for portals.
        "11": {"roles": ["cypress_node_host"]},
        "12": {"roles": ["sequoia_node_host"]},
        "13": {"roles": ["chunk_host"]},
    }

    DELTA_CYPRESS_PROXY_CONFIG = {
        "user_directory_synchronizer": {
            "sync_period": 100,
            "sync_period_splay": 100,
        },
        "testing": {
            "enable_ground_update_queues_sync": False,
            "enable_user_directory_per_request_sync": False,
        },
        "select_subtree_rows_limit": 10**6,
    }

    def _set_cypress_proxy_config(self, value, *, path=None):
        proxies_path = "//sys/cypress_proxies"
        config_path = f"{proxies_path}/@config"
        set(f"{config_path}/{path}" if path else config_path, value)

        proxies = ls(proxies_path)
        assert len(proxies) == self.NUM_CYPRESS_PROXIES
        self._wait_for_dynamic_config(proxies_path, get(config_path), proxies)

    @authors("kvk1920")
    def test_map_node_set_doesnt_cause_detach(self):
        set("//tmp/m1/m2/m3", {"abcde": 4}, recursive=True, force=True)
        assert get("//tmp/m1") == {"m2": {"m3": {"abcde": 4}}}
        m2_id = get("//tmp/m1/m2/@id")
        set("//tmp/m1/m2", {}, force=True)
        assert get("//tmp/m1") == {"m2": {}}
        assert get("//tmp/m1/m2/@id") == m2_id
        # Should not crash.
        remove("//tmp/m1/m2")

    @authors("babenko")
    def test_unsupported_node_creation(self):
        with raises_yt_error("Sequoia chunk owners cannot be non-external"):
            create("table", "//tmp/t", attributes={"external": False})

        for path in ["//tmp/p", "//tmp/nested/p"]:
            with raises_yt_error("Creation of \"plugin\" is not supported in Sequoia"):
                create("plugin", path, attributes={"plugin_type": "test_plugin"}, recursive=True)

        assert not exists("//tmp/t")
        assert select_paths_from_ground() == ["//tmp"]

    @authors("h0pless")
    def test_create_table(self):
        create("table", "//tmp/some_dir/table", recursive=True)
        assert select_paths_from_ground() == [
            "//tmp",
            "//tmp/some_dir",
            "//tmp/some_dir/table",
        ]

        assert get("//tmp") == {"some_dir": {"table": yson.YsonEntity()}}
        write_table("//tmp/some_dir/table", [{"x": "hello"}])

        # We should not read anything from table with get.
        assert get("//tmp") == {"some_dir": {"table": yson.YsonEntity()}}
        assert read_table("//tmp/some_dir/table") == [{"x": "hello"}]

    @authors("h0pless")
    def test_get(self):
        create("map_node", "//tmp/test_node")
        assert get("//tmp") == {"test_node": {}}
        assert get("//tmp") == get("#{}".format(get("//tmp/@id")))
        assert get("//tmp/test_node") == {}
        create("int64_node", "//tmp/test_node/test_int")
        set("//tmp/test_node/test_int", 1337)
        assert get("//tmp/test_node") == {"test_int": 1337}
        assert get("//tmp/test_node/test_int") == 1337

    @authors("h0pless")
    def test_get_recursive(self):
        # These paths should be seen in get result.
        create("string_node", "//tmp/more/nodes/to", recursive=True)
        create("int64_node", "//tmp/more/stuff/to/break", recursive=True)
        create("map_node", "//tmp/more/memes", recursive=True)
        set("//tmp/more/nodes/to", "test")
        set("//tmp/more/stuff/to/break", 1337)

        # These ones should be not.
        create("map_node", "//tmp/less/gameplay/less", recursive=True)
        create("map_node", "//tmp/w/please", recursive=True)

        # All nodes should be printed.
        assert get("//tmp/more") == {"memes": {}, "nodes": {"to": "test"}, "stuff": {"to": {"break": 1337}}}

    @authors("h0pless")
    def test_get_recursive_attributes(self):
        root = "//tmp/root"
        root_id = create("map_node", f"{root}")
        level_1_id = create("map_node", f"{root}/level_1")
        level_2_id = create("map_node", f"{root}/level_1/level_2")
        set(f"{root}/level_1/level_2/@magic_word", "abracadabra")

        # First off, check that root node cannot appear opaque.
        expected_string = f'<"id"="{root_id}";>{{"level_1"=<"id"="{level_1_id}";>#;}}'
        for limit in range(3):
            self._set_cypress_proxy_config(limit, path="default_get_response_size_limit")
            assert get(root, attributes=["id", "magic_word"]) == yson.loads(expected_string.encode())

        expected_string = f'<"id"="{root_id}";>{{"level_1"=<"id"="{level_1_id}";>{{"level_2"=<"id"="{level_2_id}";"magic_word"="abracadabra";>{{}};}};}}'
        self._set_cypress_proxy_config(3, path="default_get_response_size_limit")
        assert get(root, attributes=["id", "magic_word"]) == yson.loads(expected_string.encode())

    @authors("danilalexeev")
    def test_get_recursive_attributes2(self):
        id = create("document", "//tmp/d")
        tt = get("//tmp", attributes=["id"])
        assert tt["d"].attributes["id"] == id
        rsp = get(f"#{id}/@", attributes=["id", "effective_acl", "recursive_resource_usage"])
        assert rsp["id"] == id
        assert rsp["effective_acl"]
        assert rsp["recursive_resource_usage"]["node_count"] == 1

    @authors("danilalexeev")
    def test_get_recursive_limits(self):
        root = "//tmp/root"
        tree = {
            "level_1_string": "level_1_value",
            "level_1_map_0": {
                "level_2_string": "level_2_value",
                "level_2_map": {
                    "level_3_string": "level_3_value",
                    "level_3_map": {},
                },
            },
            "level_1_map_1": {},
        }
        set(root, tree, recursive=True, force=True)

        # limit=1: root children always shown.
        expected_result = {
            "level_1_map_0": yson.YsonEntity(),
            "level_1_map_1": {},
            "level_1_string": "level_1_value"
        }
        self._set_cypress_proxy_config(1, path="default_get_response_size_limit")
        assert get(root) == expected_result

        # For limits 2-5: level_1_map_0 is still opaque.
        for limit in range(2, 6):
            self._set_cypress_proxy_config(limit, path="default_get_response_size_limit")
            assert get(root) == expected_result

        # limit=6: level_1_map_0's children now fit.
        expected_result = {
            "level_1_map_0": {"level_2_map": yson.YsonEntity(), "level_2_string": "level_2_value"},
            "level_1_map_1": {},
            "level_1_string": "level_1_value"
        }
        self._set_cypress_proxy_config(6, path="default_get_response_size_limit")
        assert get(root) == expected_result

        # Full tree.
        expected_result = {
            "level_1_map_0": {
                "level_2_map": {"level_3_map": {}, "level_3_string": "level_3_value"},
                "level_2_string": "level_2_value"
            },
            "level_1_map_1": {},
            "level_1_string": "level_1_value"
        }
        self._set_cypress_proxy_config(100, path="default_get_response_size_limit")
        assert get(root) == expected_result

    @authors("h0pless")
    def test_get_opaques(self):
        self._set_cypress_proxy_config(1, path="default_get_response_size_limit")

        root = "//tmp/root"
        create("map_node", root)
        set(f"{root}/@opaque", True)

        create("map_node", f"{root}/child_1")
        set(f"{root}/child_1/@opaque", False)
        create("map_node", f"{root}/child_2")
        set(f"{root}/child_2/@opaque", False)

        create("map_node", f"{root}/child_1/grandchild_1")
        set(f"{root}/child_1/grandchild_1/@opaque", True)

        expected_string = '<"opaque"=%false;>{"child_1"=<"opaque"=%true;>#;"child_2"=<"opaque"=%false;>{};}'
        assert get(root, attributes=["opaque"]) == yson.loads(expected_string.encode())

        root_id = get(f"{root}/@id")
        child_1_id = get(f"{root}/child_1/@id")
        child_2_id = get(f"{root}/child_2/@id")

        expected_string = \
            f'<"id"="{root_id}";"opaque"=%false;>' \
            f'{{"child_1"=<"id"="{child_1_id}";"opaque"=%true;>#;"child_2"=<"id"="{child_2_id}";"opaque"=%false;>{{}};}}'
        assert get(root, attributes=["opaque", "id"]) == yson.loads(expected_string.encode())

        self._set_cypress_proxy_config(100, path="default_get_response_size_limit")

        expected_string = '<"opaque"=%false;>{"child_1"=<"opaque"=%false;>{"grandchild_1"=<"opaque"=%false;>{}};"child_2"=<"opaque"=%false;>{};}'
        assert get(root, attributes=["opaque"]) == yson.loads(expected_string.encode())

        set(f"{root}/scalar", 42)
        set(f"{root}/scalar/@opaque", True)
        create("table", f"{root}/table", attributes={"opaque": True})

        children = get(root, attributes=["opaque"])
        assert not children["scalar"].attributes["opaque"]
        assert not children["table"].attributes["opaque"]

    @authors("kvk1920", "cherepashka")
    def test_create_and_remove(self):
        create("map_node", "//tmp/some_node")
        remove("//tmp/some_node")
        with raises_yt_error("Node .* has no child with key .*"):
            get("//tmp/some_node")
        assert ls("//tmp") == []

    @authors("cherepashka")
    def test_recursive_remove(self):
        create("map_node", "//tmp/m1")
        create("map_node", "//tmp/m1/m2")
        create("map_node", "//tmp/m1/m2/m3")
        create("int64_node", "//tmp/m1/m2/m3/i")

        remove("//tmp/m1")
        assert ls("//tmp") == []

    @authors("danilalexeev")
    def test_list(self):
        assert ls("//tmp") == []

        create("map_node", "//tmp/m1")
        create("map_node", "//tmp/m2")
        assert ls("//tmp") == ["m1", "m2"]
        assert ls("//tmp") == ls("#{}".format(get("//tmp/@id")))

        create("map_node", "//tmp/m2/m3")
        create("int64_node", "//tmp/m1/i")
        assert ls("//tmp/m2") == ["m3"]
        assert ls("//tmp") == ["m1", "m2"]
        assert ls("//tmp/m1") == ["i"]

    @authors("h0pless")
    @pytest.mark.parametrize("result_type", ["map_node", "int64_node"])
    def test_create_force(self, result_type):
        create("map_node", "//tmp/node/and/other/nodes/to/remove", recursive=True)
        create(result_type, "//tmp/node", force=True)

    @authors("h0pless")
    @pytest.mark.parametrize("copy_mode", ["copy", "move"])
    def test_copy_simple(self, copy_mode):
        create("string_node", "//tmp/strings/s1", recursive=True)
        create("string_node", "//tmp/strings/s2")

        COMMON_ROWS = [
            "//tmp",
            "//tmp/other",
            "//tmp/other/s1",
            "//tmp/other/s2",
        ]

        if copy_mode == "copy":
            copy("//tmp/strings", "//tmp/other")
            assert select_paths_from_ground() == COMMON_ROWS + [
                "//tmp/strings",
                "//tmp/strings/s1",
                "//tmp/strings/s2",
            ]

            # Let's do it twice for good measure.
            copy("//tmp/strings", "//tmp/other_other")
            assert select_paths_from_ground() == COMMON_ROWS + [
                "//tmp/other_other",
                "//tmp/other_other/s1",
                "//tmp/other_other/s2",
                "//tmp/strings",
                "//tmp/strings/s1",
                "//tmp/strings/s2",
            ]
        else:
            move("//tmp/strings", "//tmp/other")
            assert select_paths_from_ground() == COMMON_ROWS

    @authors("h0pless")
    @pytest.mark.parametrize("copy_mode", ["copy", "move"])
    def test_copy_recursive(self, copy_mode):
        create("map_node", "//tmp/src/a/b", recursive=True)
        create("map_node", "//tmp/src/a/c")
        create("map_node", "//tmp/src/d")

        COMMON_ROWS = [
            "//tmp",
            "//tmp/d",
            "//tmp/d/s",
            "//tmp/d/s/t",
            "//tmp/d/s/t/a",
            "//tmp/d/s/t/a/b",
            "//tmp/d/s/t/a/c",
            "//tmp/d/s/t/d",
        ]

        if copy_mode == "copy":
            copy("//tmp/src", "//tmp/d/s/t", recursive=True)
            assert select_paths_from_ground() == COMMON_ROWS + [
                "//tmp/src",
                "//tmp/src/a",
                "//tmp/src/a/b",
                "//tmp/src/a/c",
                "//tmp/src/d",
            ]
        else:
            move("//tmp/src", "//tmp/d/s/t", recursive=True)
            assert select_paths_from_ground() == COMMON_ROWS

    @authors("h0pless")
    @pytest.mark.parametrize("copy_mode", ["copy", "move"])
    @pytest.mark.parametrize("is_excessive", [True, False])
    def test_copy_force(self, copy_mode, is_excessive):
        create("map_node", "//tmp/src/a/b", recursive=True)
        create("map_node", "//tmp/src/a/c")
        create("map_node", "//tmp/src/d")

        COMMON_ROWS = [
            "//tmp",
            "//tmp/dst",
            "//tmp/dst/a",
            "//tmp/dst/a/b",
            "//tmp/dst/a/c",
            "//tmp/dst/d",
        ]

        if not is_excessive:
            create("map_node", "//tmp/dst/some/unimportant/stuff/to/overwrite", recursive=True)

        if copy_mode == "copy":
            copy("//tmp/src", "//tmp/dst", force=True)
            assert select_paths_from_ground() == COMMON_ROWS + [
                "//tmp/src",
                "//tmp/src/a",
                "//tmp/src/a/b",
                "//tmp/src/a/c",
                "//tmp/src/d",
            ]
        else:
            move("//tmp/src", "//tmp/dst", force=True)
            assert select_paths_from_ground() == COMMON_ROWS

    @authors("h0pless")
    @pytest.mark.parametrize("copy_mode", ["copy", "move"])
    def test_copy_force_overlapping(self, copy_mode):
        create("map_node", "//tmp/dst/src/a/b", recursive=True)
        create("map_node", "//tmp/dst/src/a/c")
        create("map_node", "//tmp/dst/src/d")

        if copy_mode == "copy":
            copy("//tmp/dst/src", "//tmp/dst", force=True)
        else:
            move("//tmp/dst/src", "//tmp/dst", force=True)

        assert select_paths_from_ground() == [
            "//tmp",
            "//tmp/dst",
            "//tmp/dst/a",
            "//tmp/dst/a/b",
            "//tmp/dst/a/c",
            "//tmp/dst/d",
        ]

    @authors("aleksandra-zh")
    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_force_move_from_descendant_with_snapshot_lock(self, finish_tx):
        create("map_node", "//tmp/d/a", recursive=True)
        source_id = create("table", "//tmp/d/a/c")
        content = [{"x": 42}]
        write_table("//tmp/d/a/c", content)
        create("map_node", "//tmp/d/a-b")

        tx = start_transaction()
        lock("//tmp/d/a/c", mode="snapshot", tx=tx)

        move("//tmp/d/a/c", "//tmp/d", force=True)

        assert read_table("//tmp/d") == content
        assert read_table(f"#{source_id}", tx=tx) == content
        assert select_paths_from_ground() == ["//tmp", "//tmp/d"]

        finish_tx(tx)

        assert read_table("//tmp/d") == content

    @authors("aleksandra-zh")
    def test_force_move_from_similar_path(self):
        create("map_node", "//tmp/d/z", recursive=True)
        source_path = "//tmp/d-x"
        create("table", source_path)
        content = [{"x": 42}]
        write_table(source_path, content)

        move(source_path, "//tmp/d", force=True)

        assert not exists(source_path)
        assert read_table("//tmp/d") == content
        assert select_paths_from_ground() == ["//tmp", "//tmp/d"]

    @authors("kvk1920")
    @pytest.mark.parametrize("copy_mode", ["copy", "move"])
    def test_copy_force_overlapping_2(self, copy_mode):
        create("map_node", "//tmp/src/dst/a/b", recursive=True)
        create("map_node", "//tmp/src/dst/a/c")
        create("map_node", "//tmp/src/dst/d")

        action = copy if copy_mode == "copy" else move

        with raises_yt_error("Cannot copy or move a node to its descendant"):
            action("//tmp/src", "//tmp/src/dst", force=True)
        with raises_yt_error("Cannot copy or move a node to itself"):
            action("//tmp/src", "//tmp/src/nonexistent", force=True)

    @authors("h0pless")
    def test_copy_ignore_existing(self):
        create("map_node", "//tmp/src/a/b", recursive=True)
        create("map_node", "//tmp/src/a/c")
        create("map_node", "//tmp/src/d")
        create("map_node", "//tmp/dst")

        original_select_result = select_rows_from_ground(f"* from [{DESCRIPTORS.path_to_node_id.get_default_path()}]")

        copy("//tmp/src", "//tmp/dst", ignore_existing=True)
        assert original_select_result == select_rows_from_ground(f"* from [{DESCRIPTORS.path_to_node_id.get_default_path()}]")

    @authors("danilalexeev")
    def test_create_recursive_fail(self):
        create("map_node", "//tmp/some_node")
        with raises_yt_error("Node .* has no child with key .*"):
            create("map_node", "//tmp/a/b")

    @authors("danilalexeev")
    def test_create_recursive_success(self):
        create("map_node", "//tmp/a/b", recursive=True)
        assert ls("//tmp/a") == ["b"]
        child_id = create("map_node", "//tmp/a/b/c/d/e/f/g/h/i", recursive=True)
        assert ls("//tmp/a/b/c/d/e/f/g/h") == ["i"]
        assert get("//tmp/a/b/c/d/e/f/g/h/@children") == {"i": child_id}
        root_id = get("//tmp/a/b/c/@id")
        assert get("//tmp/a/b/@children") == {"c": root_id}

    @authors("cherepashka", "danilalexeev")
    def test_create_and_set_scalars(self):
        create("int64_node", "//tmp/i")
        set("//tmp/i", 0xbebe)
        assert get("//tmp/i") == 0xbebe
        create("uint64_node", "//tmp/ui")
        set("//tmp/ui", 0xbebebe)
        assert get("//tmp/ui") == 0xbebebe
        set("//tmp/s", "str")
        assert get("//tmp/s") == "str"
        set("//tmp/d", 0.5)
        assert get("//tmp/d") == 0.5
        set("//tmp/b", False)
        assert not get("//tmp/b")
        with raises_yt_error("List nodes cannot be created inside Sequoia"):
            set("//tmp/l", [])

    @authors("danilalexeev")
    def test_set_map(self):
        subtree = {"hello": "world", "m": {"n": 0, "s": "string", "m": {}}, "d": 0.5}
        set("//tmp/m", subtree)
        assert get("//tmp/m/hello") == "world"
        assert sorted(ls("//tmp/m/m")) == ["m", "n", "s"]
        set("//tmp/a/b/c", subtree, recursive=True)
        assert sorted(ls("//tmp/a/b/c")) == ["d", "hello", "m"]
        assert get("//tmp/a/b/c/m/s") == "string"

    @authors("danilalexeev")
    def test_set_map_force(self):
        create("map_node", "//tmp/m/m", recursive=True)
        node_id = get("//tmp/m/@id")
        with raises_yt_error("\"set\" command without \"force\" flag is forbidden"):
            set("//tmp/m", {"a": 0})
        set("//tmp/m", {"a": 0}, force=True)
        assert ls("//tmp/m") == ["a"]
        assert exists(f"#{node_id}")
        assert get("//tmp/m/@id") == node_id

        set(f"#{node_id}/m", {"b": 0}, force=True)
        assert get(f"#{node_id}/m") == {"b": 0}

    @authors("danilalexeev")
    def test_object_id_lookup_across_cells(self):
        node_ids = {}
        for index in itertools.count():
            path = f"//tmp/{index}"
            node_id = create("map_node", path)
            node_ids[get(f"{path}/@native_cell_tag")] = node_id
            if len(node_ids) == 2:
                break

        primary_cell_tag = self.master_cell_tag_from_cell_index(0)
        for cell_tag, node_id in node_ids.items():
            assert get(f"#{node_id}/@id") == node_id

            # A leading '&' keeps the lookup on the primary cell.
            error = "Request involves Sequoia shard" if cell_tag == primary_cell_tag else f"No such object {node_id}"
            with raises_yt_error(error):
                get(f"&#{node_id}/@id")

    @authors("danilalexeev")
    def test_escaped_symbols(self):
        with raises_yt_error("Unexpected token .*"):
            create("map_node", "//tmp/special@&*[{symbols")
        path = r"//tmp/special\\\/\@\&\*\[\{symbols"
        create("map_node", path + "/m", recursive=True)
        assert r"special\/@&*[{symbols" in ls("//tmp")
        assert "m" in ls(path)
        child_id = create("map_node", r"//tmp/m\@1")
        assert get(r"//tmp/m\@1/@id") == child_id

    @authors("kvk1920")
    def test_sequoia_map_node_explicit_creation_is_forbidden(self):
        with raises_yt_error(".* is internal type and should not be used directly; use .* instead"):
            create("sequoia_map_node", "//tmp/m")

    @authors("danilalexeev")
    def test_mixed_read_write_batch(self):
        self._set_cypress_proxy_config({
            "object_service": {
                "alert_on_mixed_read_write_batch": True,
            }
        })

        results = execute_batch(
            [
                make_batch_request("set", path="//tmp/b", input="b"),
                make_batch_request("get", return_only_value=True, path="//tmp/a"),
            ]
        )
        # Do not crash.

        assert len(results) == 2
        assert not get_batch_output(results[0])
        with raises_yt_error():
            get_batch_output(results[1])

    @authors("h0pless")
    @pytest.mark.skip("TODO(h0pless): YT-28786")
    @flaky(max_runs=3)
    @with_additional_threads
    def test_request_throttling(self):
        username = "JohnathanPicklehands"
        create_user(username)
        create("table", "//tmp/t")
        set(f"//sys/users/{username}/@request_limits/read_request_rate/clusterwide", 100)

        self._set_cypress_proxy_config({
            "object_service": {
                "enable_per_user_request_weight_throttling": True,
                "distributed_throttler": {
                    "member_client": {
                        "attribute_update_period": 300,
                        "heartbeat_period": 50,
                    },
                    "limit_update_period": 100,
                    "leader_update_period": 1500,
                },
            }
        })

        REQUEST_COUNT = 10

        def measure_read_time():
            start_time = datetime.now()
            for _ in range(REQUEST_COUNT):
                get("//tmp/t/@id", authenticated_user=username)
            return (datetime.now() - start_time).total_seconds()

        # Register user at both proxies.
        measure_read_time()
        sleep(1)

        set(f"//sys/users/{username}/@request_limits/read_request_rate/clusterwide", 1)
        sleep(1)

        cypress_proxy_address = ls("//sys/cypress_proxies")[0]
        profiler = profiler_factory().at_cypress_proxy(cypress_proxy_address)
        value_counter = profiler.counter("cypress_proxy/distributed_throttler/usage",
                                         tags={"throttler_id": f"{username}_read_weight_throttler"})

        def wait_for_counter_to_change():
            wait(lambda: value_counter.get() > 0, ignore_exceptions=True)

        checker = self.submit_additional_task(wait_for_counter_to_change)

        # Last request empties the throttler, but we don't wait for it to be replenished.
        expected_time = REQUEST_COUNT - 1

        # Since requests are very quick and throttlers take time to synchronize,
        # add the multiplier to the expected time.
        assert measure_read_time() > expected_time * 0.9

        checker.result()

        set(f"//sys/users/{username}/@request_limits/read_request_rate/clusterwide", 100)
        sleep(1)

        max_expected_time = 2 if not is_asan_build() else 5
        assert measure_read_time() < max_expected_time

    def lookup_acls(self, node_id):
        return lookup_rows_in_ground(DESCRIPTORS.acls.get_default_path(), [{"node_id": node_id}])

    @authors("danilalexeev")
    def test_acl_simple(self):
        create_user("u")

        expected_acl = [make_ace("allow", "u", "write")]
        node_id = create("table", "//tmp/t", attributes={
            "inherit_acl": False,
            "acl": expected_acl,
        })

        wait(lambda: len(self.lookup_acls(node_id)) == 1)
        rows = self.lookup_acls(node_id)
        assert len(rows) == 1

        row = rows[0]
        assert not row["inherit"]
        assert row["acl"] == expected_acl

        set("//tmp/t/@inherit_acl", True)
        wait(lambda: self.lookup_acls(node_id)[0]["inherit"])

        set("//tmp/t/@acl/end", make_ace("deny", "everyone", "read"))
        wait(lambda: len(self.lookup_acls(node_id)[0]["acl"]) == 2)

        remove("//tmp/t")
        wait(lambda: len(self.lookup_acls(node_id)) == 0)

    @authors("grphil")
    def test_attributes(self):
        create("table", "//tmp/a/b/c", recursive=True)
        write_table("//tmp/a/b/c", [{"x": "hello"}])
        create("table", "//tmp/a/b/d")
        write_table("//tmp/a/b/d", [{"x": "hello2"}])
        annotation = "test"
        set("//tmp/a/@annotation", annotation)
        for i in range(5):
            set(f"//tmp/a/{i}", i)

        def test_attributes_list(path):
            attributes_list = ls(path + "/@")

            assert "id" in attributes_list
            assert "creation_time" in attributes_list
            assert "resource_usage" in attributes_list
            assert "recursive_resource_usage" in attributes_list

            attributes_get = get(path + "/@")
            assert "resource_usage" in attributes_get
            assert "recursive_resource_usage" in attributes_get
            assert type(attributes_get["resource_usage"]) is yson.YsonMap
            assert type(attributes_get["recursive_resource_usage"]) is yson.YsonEntity

            recursive_resource_usage = get(path + "/@", attributes=["recursive_resource_usage"])["recursive_resource_usage"]
            resource_usage = get(path + "/@", attributes=["resource_usage"])["resource_usage"]
            assert recursive_resource_usage["node_count"] >= resource_usage["node_count"]

            both_usages = get(path + "/@", attributes=["resource_usage", "recursive_resource_usage"])
            assert both_usages["resource_usage"]["node_count"] == resource_usage["node_count"]
            assert both_usages["recursive_resource_usage"]["node_count"] == recursive_resource_usage["node_count"]

            multiple_attributes = get(path + "/@", attributes=["resource_usage", "recursive_resource_usage", "id", "creation_time", "annotation"])
            assert multiple_attributes["resource_usage"]["node_count"] == resource_usage["node_count"]
            assert multiple_attributes["recursive_resource_usage"]["node_count"] == recursive_resource_usage["node_count"]
            assert type(multiple_attributes["annotation"]) is not yson.YsonEntity

        test_attributes_list("//tmp/a")
        test_attributes_list("//tmp/a/b")
        test_attributes_list("//tmp/a/b/c")
        test_attributes_list("//tmp/a/1")

        def test_attribute_access(path):
            resource_usage = get(f"{path}/@resource_usage")
            recursive_resource_usage = get(f"{path}/@recursive_resource_usage")
            assert recursive_resource_usage["node_count"] >= resource_usage["node_count"]
            assert get(f"{path}/@resource_usage/node_count") == resource_usage["node_count"]
            assert get(f"{path}/@recursive_resource_usage/node_count") == recursive_resource_usage["node_count"]

        test_attribute_access("//tmp/a")
        test_attribute_access("//tmp/a/b")
        test_attribute_access("//tmp/a/b/c")
        test_attribute_access("//tmp/a/1")

        get_result = get("//tmp/a", attributes=["recursive_resource_usage", "creation_time", "resource_usage", "annotation"])
        a_attr = get_result.attributes
        b_attr = get_result["b"].attributes
        c_attr = get_result["b"]["c"].attributes
        d_attr = get_result["b"]["d"].attributes
        assert a_attr["recursive_resource_usage"]["node_count"] == 9
        assert b_attr["recursive_resource_usage"]["node_count"] == 3
        assert c_attr["recursive_resource_usage"]["node_count"] == 1
        assert d_attr["recursive_resource_usage"]["node_count"] == 1

        assert a_attr["resource_usage"]["node_count"] == 1

        assert a_attr["recursive_resource_usage"]["disk_space"] == c_attr["resource_usage"]["disk_space"] + d_attr["resource_usage"]["disk_space"]

        assert type(a_attr["annotation"]) is not yson.YsonEntity
        assert type(b_attr["annotation"]) is not yson.YsonEntity

        list_result = ls("//tmp/a", attributes=["recursive_resource_usage", "creation_time", "resource_usage"])
        for child in list_result:
            if str(child) == "b":
                assert child.attributes["recursive_resource_usage"]["node_count"] == 3
                assert child.attributes["resource_usage"]["node_count"] == 1

        assert "node_count" in ls("//tmp/a/@recursive_resource_usage")
        assert exists("//tmp/a/@recursive_resource_usage/node_count")
        assert not exists("//tmp/a/@recursive_resource_usage/non_existing")

        c_attr = get("//tmp/a/b/c", attributes=["recursive_resource_usage", "annotation"]).attributes
        assert c_attr["recursive_resource_usage"]["node_count"] == 1
        assert c_attr["annotation"] == annotation

    @authors("danilalexeev")
    def test_list_recursive_resource_usage_with_limit(self):
        set("//tmp/m", {
            "a": {"x": 1},
            "b": {"nested": {"y": 2}},
            "c": {"nested": {"z": 3, "w": 4}},
        })
        expected_node_counts = {"a": 2, "b": 3, "c": 4}

        for max_size in (0, 1, 2, 3):
            items = ls("//tmp/m", attributes=["resource_usage", "recursive_resource_usage"], max_size=max_size)
            assert [str(item) for item in items] == ["a", "b", "c"][:max_size]
            assert items.attributes.get("incomplete", False) == (max_size < 3)
            for item in items:
                assert item.attributes["resource_usage"]["node_count"] == 1
                assert item.attributes["recursive_resource_usage"]["node_count"] == expected_node_counts[str(item)]

    @authors("danilalexeev")
    def test_recursive_attributes_heavy(self):
        self._set_cypress_proxy_config(100, path="select_subtree_rows_limit")
        self._set_cypress_proxy_config(50, path="vectorized_subbatch_size_overrides/descendants")
        MAP_SIZE = 123
        yson = {f"{i:03}": 42 for i in range(MAP_SIZE)}
        set("//tmp", {chr(ord('a') + i): yson for i in range(10)}, force=True)
        items = ls("//tmp", attributes=["recursive_resource_usage"])
        for item in items:
            node_count = item.attributes["recursive_resource_usage"]["node_count"]
            assert node_count == MAP_SIZE + 1, f"incomplete result for key {item}"

    @authors("danilalexeev")
    def test_resolve_rootstock_from_object_id(self):
        node_id = get("//@id")
        # Should not throw.
        get(f"#{node_id}/tmp")

    @authors("danilalexeev")
    def test_local_transaction_lookup(self):
        tx = start_transaction(replicate_to_master_cell_tags=[10, 11])
        try:
            for driver in (get_driver(), get_driver(1)):
                assert get(f"&#{tx}/@id", driver=driver) == tx
        finally:
            abort_transaction(tx)

    @authors("kvk1920")
    def test_sequoia_barrier_delay(self):
        set("//sys/@config/transaction_manager/testing/prepared_transactions_barrier_delay", 2000)

        start = datetime.now()
        get("//@owner")
        finish = datetime.now()
        assert finish - start >= timedelta(seconds=2)
        # Remove this option or teardown will take forever.
        remove("//sys/@config/transaction_manager/testing/prepared_transactions_barrier_delay")

    @authors("kvk1920")
    def test_sequoia_tx_start_failure(self):
        set("//sys/@config/sequoia_manager/testing/sequoia_transaction_start_failure_probability", 0.4)
        try:
            for i in range(3):
                create("int64_node", f"//tmp/i64-{i}")
        finally:
            set("//sys/@config/sequoia_manager/testing/sequoia_transaction_start_failure_probability", 0.0)

    @authors("shakurov")
    def test_transaction_commit_failure_error_stripping_in_sequoia_session(self):
        create_tablet_cell_bundle("b")
        create("map_node", "//tmp/p1")
        create("map_node", "//tmp/p2")

        create("table", "//tmp/p1/t", attributes={"tablet_cell_bundle": "b"})

        remove_tablet_cell_bundle("b")
        wait(lambda: get("//sys/tablet_cell_bundles/b/@life_stage") in ["removal_started", "removal_pre_committed"])

        with raises_yt_error("Tablet cell bundle .* cannot be used") as err:
            copy("//tmp/p1/t", "//tmp/p2/t")
        assert len(err) == 1
        assert err[0].message.find("Received response with error") != -1
        err = err[0]
        assert len(err.inner_errors) == 1
        # Not using contains_code here - we're checking the outermost error.
        assert err.inner_errors[0]["code"] == yt_error_codes.InactiveObjectLifeStage

    @authors("kvk1920")
    def test_ground_connection_synchronization(self):
        sequoia_connection_reconfiguration_time_paths = [
            f"//sys/cypress_proxies/{cp}/orchid/sequoia_connection_reconfiguration_time"
            for cp in ls("//sys/cypress_proxies")
        ]

        driver = None
        if self.DELTA_CYPRESS_PROXY_DYNAMIC_CONFIG.get("object_service", {}).get("allow_bypass_master_resolve", False):
            driver = create_cypress_proxy_bypass_driver(self.Env.configs["driver"])

        now = datetime.now(timezone.utc).strftime(YT_DATETIME_FORMAT_STRING)

        clusters = get("//sys/clusters")
        remove("//sys/clusters/primary_ground")

        for p in sequoia_connection_reconfiguration_time_paths:
            wait(lambda: get(p, driver=driver) > now)

        with raises_yt_error() as error:
            create("map_node", "//tmp/m")

        assert 'Cannot find cluster with name "primary_ground"' in str(error) \
            or error.contains_code(yt_error_codes.UnknownCell)

        now = datetime.now(timezone.utc).strftime(YT_DATETIME_FORMAT_STRING)

        set("//sys/clusters", clusters, driver=driver)

        for p in sequoia_connection_reconfiguration_time_paths:
            wait(lambda: get(p, driver=driver) > now)

        # Should not fail.
        create("map_node", "//tmp/m")

        remove("//tmp/*")
        assert not ls("//tmp")


class TestSequoiaResolve(TestSequoiaInternals):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 2
    DELTA_CYPRESS_PROXY_DYNAMIC_CONFIG = {
        "object_service": {
            "allow_bypass_master_resolve": True,
        },
    }


##################################################################


class TestSequoiaCypressTransactions(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    NUM_TEST_PARTITIONS = 6

    NUM_SECONDARY_MASTER_CELLS = 3
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["sequoia_node_host", "cypress_node_host", "chunk_host"]},
        "12": {"roles": ["transaction_coordinator", "cypress_node_host"]},
        "13": {"roles": ["chunk_host", "cypress_node_host"]}
    }

    def _check_transaction_not_exists(self, tx):
        assert not exists(f"#{tx}")
        assert not lookup_cypress_transaction(tx)
        assert not select_cypress_transaction_replicas(tx)

    def _check_transaction(
            self,
            tx,
            *,
            ancestors,
            descendants,
            replicas,
            title=None,
            prerequisite_transactions=None):
        assert type(descendants) is builtins.set
        assert type(replicas) is builtins.set
        if prerequisite_transactions is None:
            prerequisite_transactions = []

        def remove_duplicates(items):
            return sorted(builtins.set(items))

        prerequisite_transactions = remove_duplicates(prerequisite_transactions)

        # Coordinator cell tag should not be in "replicas".
        assert "12" not in replicas

        # Existence.
        assert exists(f"#{tx}")
        record = lookup_cypress_transaction(tx)
        assert record

        # Ancestors.
        assert record["ancestor_ids"] == ancestors
        for t, p in zip(ancestors + [tx], ["0-0-0-0"] + ancestors):
            assert get(f"#{t}/@parent_id") == p

        # Descendants.
        assert {*select_cypress_transaction_descendants(tx)} == descendants
        descendants_from_master = [tx]
        i = 0
        while i < len(descendants_from_master):
            cur = descendants_from_master[i]
            i += 1
            children = get(f"#{cur}/@nested_transaction_ids")
            descendants_from_master += children

        # Remove self.
        descendants_from_master.pop(0)
        assert builtins.set(descendants_from_master) == descendants

        # Replicas.
        assert builtins.set(get(f"#{tx}/@replicated_to_cell_tags")) == replicas
        assert builtins.set(select_cypress_transaction_replicas(tx)) == replicas

        # Title.
        assert record["attributes"].get("title", None) == title
        if title is None:
            assert not exists(f"#{tx}/@title")
        else:
            assert get(f"#{tx}/@title", None) == title

        # Prerequisites.
        assert remove_duplicates(get(f"#{tx}/@prerequisite_transaction_ids")) == prerequisite_transactions
        assert remove_duplicates(record["prerequisite_transaction_ids"]) == prerequisite_transactions
        prerequisites_from_ground = select_cypress_transaction_prerequisites(tx)
        assert len(prerequisites_from_ground) == len(builtins.set(prerequisites_from_ground))
        assert prerequisites_from_ground == prerequisite_transactions

    @authors("kvk1920")
    def test_start_transaction(self):
        tx = start_transaction(attributes={"title": "my title"})
        self._check_transaction(
            tx,
            ancestors=[],
            descendants=builtins.set(),
            replicas=builtins.set(),
            title="my title")

    @authors("kvk1920")
    def test_commit_empty_transaction(self):
        tx = start_transaction()
        commit_transaction(tx)
        self._check_transaction_not_exists(tx)

    @authors("kvk1920")
    def test_abort_transaction(self):
        tx = start_transaction(attributes={"title": "my title"})

        abort_transaction(tx)
        self._check_transaction_not_exists(tx)

        # Should not be error.
        abort_transaction(tx)

    @authors("kvk1920")
    def test_nested_transactions(self):
        # 0 - 1 - 2 - 3
        #     |
        # 6 - 4 - 5
        txs = [start_transaction(timeout=180000)]
        assert get(f"#{txs[0]}/@type") == "transaction"
        for p in (0, 1, 2, 1, 4, 4):
            txs.append(start_transaction(tx=txs[p], timeout=180000))
            assert get(f"#{txs[-1]}/@type") == "nested_transaction"
            assert get(f"#{txs[-1]}/@parent_id") == txs[p]

        def check_transaction(tx, ancestors, descendants):
            self._check_transaction(
                txs[tx],
                ancestors=[txs[a] for a in ancestors],
                descendants={txs[d] for d in descendants},
                replicas=builtins.set())

        for tx, ancestors, descendants in [
            (0, [], [1, 2, 3, 4, 5, 6]),
            (1, [0], [2, 3, 4, 5, 6]),
            (2, [0, 1], [3]),
            (3, [0, 1, 2], []),
            (4, [0, 1], [5, 6]),
            (5, [0, 1, 4], []),
            (6, [0, 1, 4], []),
        ]:
            check_transaction(tx, ancestors, descendants)

        abort_transaction(txs[4])
        for t in (4, 5, 6):
            self._check_transaction_not_exists(txs[t])

        for tx, ancestors, descendants in [
            (0, [], [1, 2, 3]),
            (1, [0], [2, 3]),
            (2, [0, 1], [3]),
            (3, [0, 1, 2], [])
        ]:
            check_transaction(tx, ancestors, descendants)

    @authors("kvk1920")
    def test_transaction_replication_on_start(self):
        # 0 - 1 - 2
        #     |
        # 4 - 3 - 5
        txs = []

        def check_transaction(tx, ancestors, descendants, replicas, title=None):
            self._check_transaction(
                txs[tx],
                ancestors=[txs[a] for a in ancestors],
                descendants={txs[d] for d in descendants},
                replicas=builtins.set(replicas),
                title=title)

        txs.append(start_transaction(replicate_to_master_cell_tags=[11], attributes={"title": "xxxxx"}, timeout=180000))
        check_transaction(0, [], [], [11], title="xxxxx")

        # Nested transaction shouldn't be replicated because parent is replicated.
        txs.append(start_transaction(tx=txs[0], timeout=180000))
        check_transaction(0, [], [1], [11], title="xxxxx")
        check_transaction(1, [0], [], [])

        # Parent transaction should be replicated.
        # Root transaction shouldn't be replicated twice.
        txs.append(start_transaction(tx=txs[1], replicate_to_master_cell_tags=[11], timeout=180000))
        check_transaction(0, [], [1, 2], [11], title="xxxxx")
        check_transaction(1, [0], [2], [11])
        check_transaction(2, [0, 1], [], [11])

        txs.append(start_transaction(tx=txs[1], timeout=180000))
        check_transaction(0, [], [1, 2, 3], [11], title="xxxxx")
        check_transaction(1, [0], [2, 3], [11])
        check_transaction(2, [0, 1], [], [11])
        check_transaction(3, [0, 1], [], [])

        txs.append(start_transaction(tx=txs[3], timeout=180000))
        check_transaction(0, [], [1, 2, 3, 4], [11], title="xxxxx")
        check_transaction(1, [0], [2, 3, 4], [11])
        check_transaction(2, [0, 1], [], [11])
        check_transaction(3, [0, 1], [4], [])
        check_transaction(4, [0, 1, 3], [], [])

        # Transaction can be replicated to more than one cell.
        # All ancestor transactions (including root one) should be replicated.
        txs.append(start_transaction(tx=txs[3], replicate_to_master_cell_tags=[10, 13], timeout=180000))
        check_transaction(0, [], [1, 2, 3, 4, 5], [10, 11, 13], title="xxxxx")
        check_transaction(1, [0], [2, 3, 4, 5], [10, 11, 13])
        check_transaction(2, [0, 1], [], [11])
        check_transaction(3, [0, 1], [4, 5], [10, 13])
        check_transaction(4, [0, 1, 3], [], [])
        check_transaction(5, [0, 1, 3], [], [10, 13])

        # Should not crash.
        abort_transaction(txs[3])
        check_transaction(0, [], [1, 2], [10, 11, 13], title="xxxxx")
        check_transaction(1, [0], [2], [10, 11, 13])
        check_transaction(2, [0, 1], [], [11])
        for tx in txs[3:]:
            self._check_transaction_not_exists(tx)

    def _create_per_cell_portals(self):
        create("map_node", "//tmp/p10")
        for cell_tag in (11, 12, 13):
            create(
                "portal_entrance",
                f"//tmp/p{cell_tag}",
                attributes={"exit_cell_tag": cell_tag})
            # Warm up resolve cache.
            assert exists(f"//tmp/p{cell_tag}")

    @authors("kvk1920")
    def test_commit_without_lazy_replication(self):
        self._create_per_cell_portals()

        # Note that replication to primary cell is necessary since portal
        # entrance resolve is going under tx.

        tx1 = start_transaction(timeout=180000)
        tx2 = start_transaction(tx=tx1, replicate_to_master_cell_tags=[10], timeout=180000)
        tx3 = start_transaction(tx=tx1, replicate_to_master_cell_tags=[11, 13], timeout=180000)
        tx4 = start_transaction(tx=tx1, timeout=180000)

        for cell_tag in (10, 11, 12, 13):
            create("map_node", f"//tmp/p{cell_tag}/tx1", tx=tx1)

        for cell_tag in (10, 12):
            create("map_node", f"//tmp/p{cell_tag}/tx2", tx=tx2)

        for cell_tag in (11, 12, 13):
            create("map_node", f"//tmp/p{cell_tag}/tx3", tx=tx3)

        create("map_node", "//tmp/p12/tx4", tx=tx4)
        assert not exists("//tmp/p12/tx4", tx=tx1)
        assert exists("//tmp/p12/tx4", tx=tx4)

        abort_transaction(tx4)
        self._check_transaction_not_exists(tx4)
        self._check_transaction(tx1, ancestors=[], descendants={tx2, tx3}, replicas={10, 11, 13})
        assert not exists("//tmp/p12/tx4", tx=tx1)

        # Cross-cell copy should not fail.
        self._check_transaction(tx3, ancestors=[tx1], descendants=builtins.set(), replicas={11, 13})
        set("//tmp/p11/ccc", {"a": {}, "b": {}}, force=True)
        copy("//tmp/p11/ccc", "//tmp/p13/ccc", tx=tx3)

        commit_transaction(tx3)
        self._check_transaction_not_exists(tx3)
        self._check_transaction(tx1, ancestors=[], descendants={tx2}, replicas={10, 11, 13})
        assert exists("//tmp/p11/tx3", tx=tx1)
        assert exists("//tmp/p12/tx3", tx=tx1)
        assert exists("//tmp/p13/tx3", tx=tx1)
        assert get("//tmp/p11/ccc", tx=tx1) == get("//tmp/p13/ccc", tx=tx1)

        commit_transaction(tx1)
        self._check_transaction_not_exists(tx2)
        self._check_transaction_not_exists(tx1)

        for tx, cell_tags, committed in [
            (1, [10, 11, 12, 13], True),
            (2, [10, 12], False),
            (3, [11, 12, 13], True),
            (4, [12], False)
        ]:
            for cell_tag in cell_tags:
                assert exists(f"//tmp/p{cell_tag}/tx{tx}") == committed

        assert get("//tmp/p11/ccc") == get("//tmp/p13/ccc")

    @authors("kvk1920")
    def test_lazy_transaction_replication(self):
        self._create_per_cell_portals()

        root = start_transaction(timeout=180000)
        t10_create = start_transaction(tx=root, timeout=180000)
        t11_13_copy = start_transaction(tx=root, timeout=180000)
        t12_tx_coord = start_transaction(tx=root, timeout=180000)
        t13_replicated_on_start = start_transaction(tx=root, replicate_to_master_cell_tags=[13], timeout=180000)
        all_txs = [t10_create, t11_13_copy, t12_tx_coord, t13_replicated_on_start]

        def check_transaction(tx, ancestors, descendants, replicas):
            self._check_transaction(tx,
                                    ancestors=ancestors,
                                    descendants=builtins.set(descendants),
                                    replicas=builtins.set(replicas))

        check_transaction(root, [], all_txs, [13])
        check_transaction(t10_create, [root], [], [])
        check_transaction(t11_13_copy, [root], [], [])
        check_transaction(t12_tx_coord, [root], [], [])
        check_transaction(t13_replicated_on_start, [root], [], [13])

        create("map_node", "//tmp/p12/d", tx=t12_tx_coord)
        # This cell is tx coordinator so all transactions should be already
        # present here.
        # NB: Every transaction should be present on primary cell since portal
        # entrance resolve is being done under this transaction.
        check_transaction(root, [], all_txs, [10, 13])
        check_transaction(t12_tx_coord, [root], [], [10])

        create("map_node", "//tmp/p10/d", tx=t10_create)
        check_transaction(root, [], all_txs, [10, 13])
        check_transaction(t10_create, [root], [], [10])

        set("//tmp/p11/d", {"e": {}}, force=True)
        copy("//tmp/p11/d", "//tmp/p13/d", tx=t11_13_copy)
        check_transaction(root, [], all_txs, [10, 11, 13])
        check_transaction(t11_13_copy, [root], [], [10, 11, 13])

        with raises_yt_error("Cannot take lock for child \"d\" of node //tmp/p13 since this child "
                             f"is locked by concurrent transaction {t11_13_copy}"):
            create("map_node", "//tmp/p13/d", tx=t13_replicated_on_start)

        create("map_node", "//tmp/p13/d2", tx=t13_replicated_on_start)
        check_transaction(root, [], all_txs, [10, 11, 13])
        check_transaction(t13_replicated_on_start, [root], [], [13])

        create("map_node", "//tmp/p11/d2", tx=t13_replicated_on_start)
        check_transaction(root, [], all_txs, [10, 11, 13])
        check_transaction(t13_replicated_on_start, [root], [], [11, 13])

        # Commit child transaction and check if the result is visible under root
        # tx.
        commit_transaction(t11_13_copy)
        self._check_transaction_not_exists(t11_13_copy)
        check_transaction(root, [], builtins.set(all_txs) - {t11_13_copy}, [10, 11, 13])
        assert get("//tmp/p13/d", tx=root) == {"e": {}}

        # Abort root tx and check if the result doesn't exist.
        abort_transaction(root)
        for t in all_txs:
            self._check_transaction_not_exists(t)
        assert not exists("//tmp/p13/d")
        assert not exists("//tmp/p11/d2")

    @authors("kvk1920")
    def test_prerequisite_transactions(self):
        # t1 - t2 - t3
        #        \
        #         t4
        #
        # t5 - t6
        # t5 depends on t3
        # t6 depends on t2 and t4
        #
        # t7 - t8
        # t8 depends on t4
        t1 = start_transaction(timeout=180000)
        t2 = start_transaction(tx=t1, timeout=180000)
        t3 = start_transaction(tx=t2, timeout=180000)
        t4 = start_transaction(tx=t2, timeout=180000)

        t5 = start_transaction(prerequisite_transaction_ids=[t3], timeout=180000)
        t6 = start_transaction(
            tx=t5,
            prerequisite_transaction_ids=[t2, t4],
            timeout=180000,
            replicate_to_master_cell_tags=[10, 11])

        t7 = start_transaction(timeout=180000)
        t8 = start_transaction(tx=t7, prerequisite_transaction_ids=[t4], timeout=180000)

        self._check_transaction(t1, ancestors=[], descendants={t2, t3, t4}, replicas=builtins.set(), prerequisite_transactions=[])
        self._check_transaction(t5, ancestors=[], descendants={t6}, replicas={10, 11}, prerequisite_transactions=[t3])
        self._check_transaction(t6, ancestors=[t5], descendants=builtins.set(), replicas={10, 11}, prerequisite_transactions=[t2, t4])
        self._check_transaction(t7, ancestors=[], descendants={t8}, replicas=builtins.set())
        self._check_transaction(t8, ancestors=[t7], descendants=builtins.set(), replicas=builtins.set(), prerequisite_transactions=[t4])

        abort_transaction(t1)

        self._check_transaction_not_exists(t1)
        self._check_transaction_not_exists(t2)
        self._check_transaction_not_exists(t3)
        self._check_transaction_not_exists(t4)
        self._check_transaction_not_exists(t5)
        self._check_transaction_not_exists(t6)
        self._check_transaction(t7, ancestors=[], descendants=builtins.set(), replicas=builtins.set())
        self._check_transaction_not_exists(t8)

        # Check if Sequoia tables were cleaned up properly.

        for table in DESCRIPTORS.get_group("transaction_tables"):
            records = select_rows_from_ground(f"* from [{table.get_default_path()}]")
            if table.name == "transactions":
                assert len(records) == 1
                del records[0]["transaction_id_hash"]
                assert records == [
                    {"transaction_id": t7, "ancestor_ids": [], "attributes": {}, "prerequisite_transaction_ids": []},
                ]
            else:
                assert records == []

    @authors("shakurov")
    @pytest.mark.skip(reason="Enable after Cypress proxy stop retrying SequoiaTransactionService.StartTransaction")
    def test_prerequisite_transactions_when_tx_coordinator_is_down(self):
        ptx = start_transaction(timeout=180000)

        create("rootstock", "//tmp/scion")
        create("map_node", "//tmp/scion/d")

        set("//tmp/scion/d/@foo", "foo", prerequisite_transaction_ids=[ptx])

        no_retry_driver_config = deepcopy(self.Env.configs["driver"])
        no_retry_driver_config["cypress_proxy"]["retry_backoff"]["invocation_count"] = 1
        no_retry_driver_config["api_version"] = 4
        no_retry_driver = Driver(no_retry_driver_config)

        with Restarter(self.Env, MASTERS_SERVICE, cell_indexes=[2]):
            with raises_yt_error("Failed to issue leases for prerequisite transactions") as err:
                set("//tmp/scion/d/@bar", "bar", prerequisite_transaction_ids=[ptx],
                    suppress_transaction_coordinator_sync=True,
                    suppress_strongly_ordered_transaction_barrier=True,
                    driver=no_retry_driver)
        assert len(err) == 1
        assert not err[0].contains_code(yt_error_codes.PrerequisiteCheckFailed)

    @authors("kvk1920")
    def test_timeout(self):
        before = datetime.now()

        t1 = start_transaction(timeout=20000)
        t2 = start_transaction(prerequisite_transaction_ids=[t1], timeout=180000)

        def sleep_until(t):
            delta = (t - datetime.now()).total_seconds()
            if delta > 0:
                sleep(delta)

        sleep_until(before + timedelta(seconds=6))

        # Transactions should still exist.
        self._check_transaction(t1, ancestors=[], descendants=builtins.set(), replicas=builtins.set())
        self._check_transaction(t2, ancestors=[], descendants=builtins.set(), replicas=builtins.set(), prerequisite_transactions=[t1])

        sleep_until(before + timedelta(seconds=25))
        self._check_transaction_not_exists(t1)
        self._check_transaction_not_exists(t2)

    @authors("kvk1920")
    def test_rollback(self):
        # t1 is prerequisite for t2
        #  |                    /  \
        # t5                   t3  t4
        t1 = start_transaction(timeout=100000)
        t2 = start_transaction(prerequisite_transaction_ids=[t1], timeout=100000)
        t3 = start_transaction(tx=t2, timeout=100000)
        t4 = start_transaction(tx=t2, timeout=100000)
        t5 = start_transaction(tx=t1, timeout=100000, replicate_to_master_cell_tags=[13])

        m3 = create("map_node", "//tmp/m3", tx=t3)
        create("map_node", "//tmp/m4", tx=t4)
        create("map_node", "//tmp/m1", tx=t1)

        for table in DESCRIPTORS.get_group("transaction_tables"):
            clear_table_in_ground(table)

        with raises_yt_error("No such transaction .*"):
            # "transactions" table is empty so there is no active transactions
            # from Sequoia point of view.
            commit_transaction(t4)

        assert exists(f"#{t4}")
        assert exists("//tmp/m4", tx=t4)
        assert not exists("//tmp/m4")

        assert get(f"#{t4}/@leases_state") != "active"

        # Disable transaction enabling and try to commit/abort some transactions.
        set("//sys/@config/sequoia_manager/enable_cypress_transactions_in_sequoia", False)

        assert exists(f"#{t1}")
        assert exists(f"#{t2}")
        assert exists(f"#{t3}")
        assert exists(f"#{t5}")

        # Commit of |t4| has been stared before transaction mirroring was
        # disabled. |t4| should be eventually committed by transaction finisher.
        set("//sys/@config/transaction_manager/transaction_finisher/scan_period", 50)
        wait(lambda: not exists(f"#{t4}"))
        assert exists("//tmp/m4", tx=t2)

        assert exists("//tmp/m3", tx=t3)
        assert exists("//tmp/m1", tx=t1)

        # Ensure that tx replication still works.
        create("portal_entrance", "//tmp/p11", attributes={"exit_cell_tag": 11})
        create("map_node", "//tmp/p11/m", tx=t5)

        # NB: T5 is already replicated to cell 13.
        create("portal_entrance", "//tmp/p13", attributes={"exit_cell_tag": 13})
        create("map_node", "//tmp/p13/m", tx=t5)

        commit_transaction(t5)
        commit_transaction(t1)
        # All other transactions should be aborted due to prerequisite finish.

        gc_collect()

        assert not exists(f"#{t1}")
        assert not exists(f"#{t2}")
        assert not exists(f"#{t3}")
        assert not exists(f"#{t4}")
        assert not exists(f"#{t5}")

        assert not exists("//tmp/m3")
        assert not exists(f"#{m3}")

        assert exists("//tmp/m1")
        assert exists("//tmp/p11/m")
        assert exists("//tmp/p13/m")

    @authors("shakurov")
    def test_transaction_commit_failure_error_stripping_in_sequoia_mutation(self):
        tx = start_transaction()
        set("//sys/@config/transaction_manager/testing/prerequisite_check_failure_during_commit_of_transactions", [tx])

        with raises_yt_error("Prerequisite check failed: this failure is requested manually via dynamic config") as err:
            commit_transaction(tx)
        assert len(err) == 1
        assert err[0].message.find("Received response with error") != -1
        err = err[0]
        assert len(err.inner_errors) == 1
        # Not using contains_text here - we're checking the outermost error.
        assert err.inner_errors[0]["message"] == f"Error committing transaction {tx}"


##################################################################


class TestSequoiaCypressTransactionCompatibility(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    NUM_MASTERS = 3

    NUM_SECONDARY_MASTER_CELLS = 3
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host"]},
        "12": {"roles": ["transaction_coordinator"]},
        "13": {"roles": ["transaction_coordinator"]},
    }

    @authors("kvk1920")
    @pytest.mark.parametrize("case", [
        "boomerang",
        "replication_on_read",
    ])
    def test_tx_mirroring_compatibility(self, case):
        tx_12 = start_transaction(coordinator_master_cell_tag=12)
        tx_13 = start_transaction(coordinator_master_cell_tag=13)

        set("//sys/@config/sequoia_manager/enable_cypress_transactions_in_sequoia", True)
        set("//sys/@config/transaction_manager/enable_cypress_mirrorred_to_sequoia_prerequisite_transaction_validation_via_leases", True)
        set("//sys/@config/transaction_manager/forbid_transaction_actions_for_cypress_transactions", True)

        mtx_12 = start_transaction(coordinator_master_cell_tag=12)
        mtx_13 = start_transaction(coordinator_master_cell_tag=13)

        set("//tmp/a", 123)

        def execute_verb(**kwargs):
            if case == "boomerang":
                set("//tmp/a", 123, **kwargs)
            else:
                get("//tmp", **kwargs)

        execute_verb(prerequisite_transaction_ids=[tx_12, tx_13, mtx_12, mtx_13])
        for tx in (tx_12, tx_13, mtx_12, mtx_13):
            assert 10 in get(f"#{tx}/@replicated_to_cell_tags")

        abort_transaction(tx_12)
        abort_transaction(mtx_13)

        with raises_yt_error(f"No such transaction {tx_12}"):
            execute_verb(tx=tx_12)

        with raises_yt_error(f"No such transaction {mtx_13}"):
            execute_verb(tx=mtx_13)


##################################################################


class SequoiaNodeVersioningBase(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True

    # Creates node and returns its ID. For rootstock returns corresponding
    # scion's ID.
    def create_node(self, node_type, path, tx=None):
        assert False, "not implemented"

    def remove_node(self, path, tx):
        assert False, "not implemented"

    def fill_or_check_resolve_table(self, table_descriptor, rows, tx_mapping=None):
        assert False, "not implemented"

    def lock_node(self, tx, node_id, lock_mode):
        assert False, "not implemented"

    # Record helpers.

    def node_id_to_path(self, node, path, tx=None, fork="regular"):
        assert node is not None
        assert node != "0-0-0-0"
        assert path.startswith("//tmp/")
        return {
            "node_id": node,
            "transaction_id": tx,
            "path": path,
            "target_path": "",
            "fork_kind": fork,
        }

    def path_to_node_id(self, path, node, tx=None):
        assert path.startswith("//tmp/")
        return {
            "path": mangle_sequoia_path(path),
            "transaction_id": tx,
            "node_id": node,
        }

    def child_node(self, parent, child_key, child, tx=None):
        assert parent is not None
        return {
            "parent_id": parent,
            "transaction_id": tx,
            "child_key": child_key,
            "child_id": child,
        }

    def node_snapshot(self, tx, node):
        assert node is not None
        assert tx is not None
        return {"transaction_id": tx, "node_id": node, "dummy": 0}

    def node_fork(self, tx, node, path, progenitor_tx):
        assert node is not None
        assert tx is not None
        assert path.startswith("//tmp/")
        return {
            "transaction_id": tx,
            "node_id": node,
            "path": path,
            "target_path": "",
            "progenitor_transaction_id": progenitor_tx,
        }

    def path_fork(self, tx, path, node, progenitor_tx):
        assert tx is not None
        assert path.startswith("//tmp/")
        return {
            "transaction_id": tx,
            "path": mangle_sequoia_path(path),
            "node_id": node,
            "progenitor_transaction_id": progenitor_tx,
        }

    def child_fork(self, tx, parent, key, child, progenitor_tx):
        assert tx is not None
        return {
            "transaction_id": tx,
            "parent_id": parent,
            "child_key": key,
            "child_id": child,
            "progenitor_transaction_id": progenitor_tx,
        }

    def fetch_resolve_table(self, table_descriptor):
        query = f"select * from [{table_descriptor.get_default_path()}]"
        if table_descriptor is DESCRIPTORS.node_id_to_path:
            # NB: We have to filter out symlinks which are mirrored to Sequoia.
            query += " where not is_prefix('//sys', path)"
        elif table_descriptor is DESCRIPTORS.child_nodes:
            # TODO(kvk1920): drop when YT-23209 will be done.
            query += " where (not is_null(transaction_id) and transaction_id != \"0-0-0-0\")" \
                     " or (not is_null(child_id) and child_id != \"0-0-0-0\")"
        return select_rows_from_ground(query)

    def check_resolve_table(self, table_descriptor, rows, tx_mapping=None):
        if tx_mapping is None:
            tx_mapping = {}

        self.assert_equal(
            tx_mapping,
            self.fetch_resolve_table(table_descriptor),
            rows)

    def assert_equal(self, tx_mapping, actual, expected):
        if not actual and not expected:
            return

        if actual:
            # `actual` has complete key list because it's the result of "select"
            # from table.
            keys = list(actual[0].keys())
        else:
            keys = list(expected[0].keys())
            for r in expected:
                for k in r.keys():
                    if k not in keys:
                        keys.append(k)

        for k in keys.copy():
            if "hash" in k:
                keys.remove(k)
            elif "transaction" in k:
                keys.append(k[:-2] + "name")

        if "path" in keys:
            keys.remove("path")
            keys = ["path"] + keys

        # Dict is not comparable. Simple tuple cause weird error message in
        # assert. Named tuple is much more readable.
        record_type = namedtuple("record", keys, defaults=[None] * len(keys))

        tx_mapping = tx_mapping | {"0-0-0-0": "trunk"}

        def normalize_record(record):
            def sanitize_none(value):
                if value is None or type(value) is yson.YsonEntity:
                    return "0-0-0-0"
                return value

            # Filter out "hash" columns and replace tx IDs with their names.
            result = {k: sanitize_none(v) for k, v in record.items() if "hash" not in k}
            for k, v in result.copy().items():
                if "transaction" in k and v is not None:
                    result[k[:-2] + "name"] = tx_mapping.get(v, "unknown")
            return result

        def normalize(records):
            return sorted(record_type(**normalize_record(r)) for r in records)

        actual = normalize(actual)
        expected = normalize(expected)
        if actual != expected:
            # Pytest reports too little information here.
            print_debug("actual:")
            for record in actual:
                print_debug(f"    {record}")
            print_debug("exepcted:")
            for record in expected:
                print_debug(f"    {record}")
        assert actual == expected

    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_snapshot(self, finish_tx):
        # (tx5 and tx4 are out of tx tree: they just use some tx as prerequisites)
        # tx0 - tx1 - tx2
        #  |  `     ` tx3
        #  |    tx4 _/
        # tx5
        tx0 = start_transaction(timeout=100000)
        tx1 = start_transaction(tx=tx0, timeout=100000)
        tx2 = start_transaction(tx=tx1, timeout=100000)
        tx3 = start_transaction(tx=tx1, timeout=100000)
        tx4 = start_transaction(prerequisite_transaction_ids=[tx3, tx0], timeout=100000)
        tx5 = start_transaction(prerequisite_transaction_ids=[tx0], timeout=100000)

        tx_mapping = {tx0: "tx0", tx1: "tx1", tx2: "tx2", tx3: "tx3", tx4: "tx4", tx5: "tx5"}

        scion_id = self.create_node("rootstock", "//tmp/scion")
        table_id = self.create_node("table", "//tmp/scion/t")
        for tx in [tx0, tx1, tx2, tx3, tx4, tx5]:
            self.lock_node(table_id, tx, "snapshot")

        self.fill_or_check_resolve_table(DESCRIPTORS.path_to_node_id, rows=[
            self.path_to_node_id("//tmp/scion", scion_id),
            self.path_to_node_id("//tmp/scion/t", table_id),
        ])
        self.fill_or_check_resolve_table(DESCRIPTORS.node_id_to_path, rows=[
            self.node_id_to_path(table_id, "//tmp/scion/t", tx=tx, fork="snapshot")
            for tx in [tx0, tx1, tx2, tx3, tx4, tx5]
        ] + [
            self.node_id_to_path(scion_id, "//tmp/scion"),
            self.node_id_to_path(table_id, "//tmp/scion/t"),
        ])
        self.fill_or_check_resolve_table(DESCRIPTORS.node_snapshots, rows=[
            self.node_snapshot(tx, table_id)
            for tx in [tx0, tx1, tx2, tx3, tx4, tx5]
        ])
        self.fill_or_check_resolve_table(DESCRIPTORS.child_nodes, rows=[
            self.child_node(scion_id, "t", table_id),
        ])

        finish_tx(tx1)

        # All snapshot branches are created under tx1, tx2 and tx3 must be
        # removed. Snapshot branches under tx4 should be removed too because
        # prerequisite of tx4 is finished.

        self.check_resolve_table(
            DESCRIPTORS.node_snapshots,
            [self.node_snapshot(t, table_id) for t in (tx0, tx5)],
            tx_mapping)

        self.check_resolve_table(
            DESCRIPTORS.node_id_to_path,
            [
                self.node_id_to_path(table_id, "//tmp/scion/t", t, "snapshot")
                for t in (tx0, tx5)
            ] + [
                self.node_id_to_path(scion_id, "//tmp/scion"),
                self.node_id_to_path(table_id, "//tmp/scion/t"),
            ],
            tx_mapping)

    @pytest.mark.parametrize("originator", ["trunk", "transaction"])
    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_subtree_replacement(self, originator, finish_tx):
        tx0 = start_transaction(timeout=100000)
        tx1 = start_transaction(tx=tx0, timeout=100000)

        tx_mapping = {tx0: "tx0", tx1: "tx1"}

        # Originator (either trunk or tx0).
        tx_or = None if originator == "trunk" else tx0

        # originator:
        #   tmp-s-a-b-c-d-e
        #          `f
        # tx1: remove //tmp/s/a/b and //tmp/s/a/f, then create [//tmp/s/a/b,
        #                                                       //tmp/s/a/b/c,
        #                                                       //tmp/s/a/b/g]
        #   tmp-s-a-b-c
        #            `g

        scion_id = self.create_node("rootstock", "//tmp/s")
        a_id = self.create_node("map_node", "//tmp/s/a", tx_or)
        b_id = self.create_node("map_node", "//tmp/s/a/b", tx_or)
        c_id = self.create_node("map_node", "//tmp/s/a/b/c", tx_or)
        d_id = self.create_node("map_node", "//tmp/s/a/b/c/d", tx_or)
        e_id = self.create_node("table", "//tmp/s/a/b/c/d/e", tx_or)
        f_id = self.create_node("table", "//tmp/s/a/f", tx_or)

        self.remove_node("//tmp/s/a/b", tx1)
        self.remove_node(f"#{f_id}", tx1)

        b_new_id = self.create_node("map_node", "//tmp/s/a/b", tx1)
        c_new_id = self.create_node("table", "//tmp/s/a/b/c", tx1)
        g_id = self.create_node("table", "//tmp/s/a/b/g", tx1)

        old_node_id_to_path = [
            self.node_id_to_path(scion_id, "//tmp/s"),

            self.node_id_to_path(a_id, "//tmp/s/a", tx=tx_or),
            self.node_id_to_path(f_id, "//tmp/s/a/f", tx=tx_or),
            self.node_id_to_path(b_id, "//tmp/s/a/b", tx=tx_or),
            self.node_id_to_path(c_id, "//tmp/s/a/b/c", tx=tx_or),
            self.node_id_to_path(d_id, "//tmp/s/a/b/c/d", tx=tx_or),
            self.node_id_to_path(e_id, "//tmp/s/a/b/c/d/e", tx=tx_or),

            self.node_id_to_path(f_id, "//tmp/s/a/f", tx=tx1, fork="tombstone"),
            self.node_id_to_path(b_id, "//tmp/s/a/b", tx=tx1, fork="tombstone"),
            self.node_id_to_path(c_id, "//tmp/s/a/b/c", tx=tx1, fork="tombstone"),
            self.node_id_to_path(d_id, "//tmp/s/a/b/c/d", tx=tx1, fork="tombstone"),
            self.node_id_to_path(e_id, "//tmp/s/a/b/c/d/e", tx=tx1, fork="tombstone"),

            self.node_id_to_path(b_new_id, "//tmp/s/a/b", tx=tx1),
            self.node_id_to_path(c_new_id, "//tmp/s/a/b/c", tx=tx1),
            self.node_id_to_path(g_id, "//tmp/s/a/b/g", tx=tx1),
        ]
        old_path_to_node_id = [
            self.path_to_node_id("//tmp/s", scion_id),

            self.path_to_node_id("//tmp/s/a", a_id, tx=tx_or),
            self.path_to_node_id("//tmp/s/a/f", f_id, tx=tx_or),
            self.path_to_node_id("//tmp/s/a/b", b_id, tx=tx_or),
            self.path_to_node_id("//tmp/s/a/b/c", c_id, tx=tx_or),
            self.path_to_node_id("//tmp/s/a/b/c/d", d_id, tx=tx_or),
            self.path_to_node_id("//tmp/s/a/b/c/d/e", e_id, tx=tx_or),

            self.path_to_node_id("//tmp/s/a/b", b_new_id, tx=tx1),
            self.path_to_node_id("//tmp/s/a/b/c", c_new_id, tx=tx1),
            self.path_to_node_id("//tmp/s/a/b/g", g_id, tx=tx1),

            self.path_to_node_id("//tmp/s/a/f", None, tx=tx1),
            self.path_to_node_id("//tmp/s/a/b/c/d", None, tx=tx1),

            # NB: Tomstones for nested removed nodes can be useful for resolve
            # optimization (i.e. don't lookup nodes near the scion).
            self.path_to_node_id("//tmp/s/a/b/c/d/e", None, tx=tx1),
        ]
        old_child_node = [
            self.child_node(scion_id, "a", a_id, tx=tx_or),
            self.child_node(a_id, "f", f_id, tx=tx_or),
            self.child_node(a_id, "b", b_id, tx=tx_or),
            self.child_node(b_id, "c", c_id, tx=tx_or),
            self.child_node(c_id, "d", d_id, tx=tx_or),
            self.child_node(d_id, "e", e_id, tx=tx_or),

            self.child_node(a_id, "f", None, tx=tx1),
            self.child_node(a_id, "b", b_new_id, tx=tx1),
            self.child_node(b_new_id, "c", c_new_id, tx=tx1),
            self.child_node(b_new_id, "g", g_id, tx=tx1),

            # NB: Tombstones for the children of removed node are useless. There
            # is even no node with ID |b_id|. But we still keep them to simplify
            # resolve table modification: it's simplier to not distinguish
            # nested node and subtree root removal.
            self.child_node(b_id, "c", None, tx=tx1),
            self.child_node(c_id, "d", None, tx=tx1),
            self.child_node(d_id, "e", None, tx=tx1),
        ]
        old_node_forks = [
            self.node_fork(tx1, f_id, "//tmp/s/a/f", tx_or),
            self.node_fork(tx1, b_id, "//tmp/s/a/b", tx_or),
            self.node_fork(tx1, c_id, "//tmp/s/a/b/c", tx_or),
            self.node_fork(tx1, d_id, "//tmp/s/a/b/c/d", tx_or),
            self.node_fork(tx1, e_id, "//tmp/s/a/b/c/d/e", tx_or),
            self.node_fork(tx1, b_new_id, "//tmp/s/a/b", tx1),
            self.node_fork(tx1, c_new_id, "//tmp/s/a/b/c", tx1),
            self.node_fork(tx1, g_id, "//tmp/s/a/b/g", tx1),
        ]
        if originator == "transaction":
            old_node_forks += [
                self.node_fork(tx0, a_id, "//tmp/s/a", tx0),
                self.node_fork(tx0, f_id, "//tmp/s/a/f", tx0),
                self.node_fork(tx0, b_id, "//tmp/s/a/b", tx0),
                self.node_fork(tx0, c_id, "//tmp/s/a/b/c", tx0),
                self.node_fork(tx0, d_id, "//tmp/s/a/b/c/d", tx0),
                self.node_fork(tx0, e_id, "//tmp/s/a/b/c/d/e", tx0),
            ]
        old_path_forks = [
            self.path_fork(tx1, "//tmp/s/a/f", None, tx_or),
            self.path_fork(tx1, "//tmp/s/a/b", b_new_id, tx_or),
            self.path_fork(tx1, "//tmp/s/a/b/c", c_new_id, tx_or),
            self.path_fork(tx1, "//tmp/s/a/b/c/d", None, tx_or),
            self.path_fork(tx1, "//tmp/s/a/b/c/d/e", None, tx_or),
            self.path_fork(tx1, "//tmp/s/a/b/g", g_id, tx1),
        ]
        if originator == "transaction":
            old_path_forks += [
                self.path_fork(tx0, "//tmp/s/a", a_id, tx0),
                self.path_fork(tx0, "//tmp/s/a/f", f_id, tx0),
                self.path_fork(tx0, "//tmp/s/a/b", b_id, tx0),
                self.path_fork(tx0, "//tmp/s/a/b/c", c_id, tx0),
                self.path_fork(tx0, "//tmp/s/a/b/c/d", d_id, tx0),
                self.path_fork(tx0, "//tmp/s/a/b/c/d/e", e_id, tx0),
            ]
        old_child_forks = [
            self.child_fork(tx1, a_id, "b", b_new_id, tx_or),
            self.child_fork(tx1, b_new_id, "c", c_new_id, tx1),
            self.child_fork(tx1, b_new_id, "g", g_id, tx1),

            self.child_fork(tx1, a_id, "f", None, tx_or),
            self.child_fork(tx1, b_id, "c", None, tx_or),
            self.child_fork(tx1, c_id, "d", None, tx_or),
            self.child_fork(tx1, d_id, "e", None, tx_or),
        ]
        if originator == "transaction":
            old_child_forks += [
                self.child_fork(tx0, scion_id, "a", a_id, tx0),
                self.child_fork(tx0, a_id, "f", f_id, tx0),
                self.child_fork(tx0, a_id, "b", b_id, tx0),
                self.child_fork(tx0, b_id, "c", c_id, tx0),
                self.child_fork(tx0, c_id, "d", d_id, tx0),
                self.child_fork(tx0, d_id, "e", e_id, tx0),
            ]

        self.fill_or_check_resolve_table(DESCRIPTORS.node_id_to_path, old_node_id_to_path, tx_mapping)
        self.fill_or_check_resolve_table(DESCRIPTORS.path_to_node_id, old_path_to_node_id, tx_mapping)
        self.fill_or_check_resolve_table(DESCRIPTORS.child_nodes, old_child_node, tx_mapping)
        self.fill_or_check_resolve_table(DESCRIPTORS.node_forks, old_node_forks, tx_mapping)
        self.fill_or_check_resolve_table(DESCRIPTORS.path_forks, old_path_forks, tx_mapping)
        self.fill_or_check_resolve_table(DESCRIPTORS.child_forks, old_child_forks, tx_mapping)

        finish_tx(tx1)

        if finish_tx == abort_transaction:
            # Drop all tx1 changes.
            def build_expected(old):
                return [record for record in old if record.get("transaction_id", None) != tx1]

            expected_node_id_to_path = build_expected(old_node_id_to_path)
            expected_path_to_node_id = build_expected(old_path_to_node_id)
            expected_child_nodes = build_expected(old_child_node)
            expected_path_forks = build_expected(old_path_forks)
            expected_node_forks = build_expected(old_node_forks)
            expected_child_forks = build_expected(old_child_forks)
        elif originator == "trunk":
            # Just propagate delta to parent tx.
            def build_expected(old):
                def build_expected_record(old_record):
                    new_record = old_record.copy()
                    for k, v in old_record.items():
                        if "transaction_id" in k and v == tx1:
                            new_record[k] = tx0
                    return new_record

                return list(map(build_expected_record, old))

            expected_node_id_to_path = build_expected(old_node_id_to_path)
            expected_path_to_node_id = build_expected(old_path_to_node_id)
            expected_child_nodes = build_expected(old_child_node)
            expected_node_forks = build_expected(old_node_forks)
            expected_path_forks = build_expected(old_path_forks)
            expected_child_forks = build_expected(old_child_forks)
        else:
            # This case has non-trivial branch merging.
            expected_node_id_to_path = [
                self.node_id_to_path(scion_id, "//tmp/s"),
                self.node_id_to_path(a_id, "//tmp/s/a", tx=tx0),
                self.node_id_to_path(b_new_id, "//tmp/s/a/b", tx=tx0),
                self.node_id_to_path(c_new_id, "//tmp/s/a/b/c", tx=tx0),
                self.node_id_to_path(g_id, "//tmp/s/a/b/g", tx=tx0),
            ]
            expected_path_to_node_id = [
                self.path_to_node_id("//tmp/s", scion_id),
                self.path_to_node_id("//tmp/s/a", a_id, tx=tx0),
                self.path_to_node_id("//tmp/s/a/b", b_new_id, tx=tx0),
                self.path_to_node_id("//tmp/s/a/b/c", c_new_id, tx=tx0),
                self.path_to_node_id("//tmp/s/a/b/g", g_id, tx=tx0),
            ]
            expected_child_nodes = [
                self.child_node(scion_id, "a", a_id, tx=tx0),
                self.child_node(a_id, "b", b_new_id, tx=tx0),
                self.child_node(b_new_id, "c", c_new_id, tx=tx0),
                self.child_node(b_new_id, "g", g_id, tx=tx0),
            ]
            expected_node_forks = [
                self.node_fork(tx0, a_id, "//tmp/s/a", tx0),
                self.node_fork(tx0, b_new_id, "//tmp/s/a/b", tx0),
                self.node_fork(tx0, c_new_id, "//tmp/s/a/b/c", tx0),
                self.node_fork(tx0, g_id, "//tmp/s/a/b/g", tx0),
            ]
            expected_path_forks = [
                self.path_fork(tx0, "//tmp/s/a", a_id, tx0),
                self.path_fork(tx0, "//tmp/s/a/b", b_new_id, tx0),
                self.path_fork(tx0, "//tmp/s/a/b/c", c_new_id, tx0),
                self.path_fork(tx0, "//tmp/s/a/b/g", g_id, tx0),
            ]
            expected_child_forks = [
                self.child_fork(tx0, scion_id, "a", a_id, tx0),
                self.child_fork(tx0, a_id, "b", b_new_id, tx0),
                self.child_fork(tx0, b_new_id, "c", c_new_id, tx0),
                self.child_fork(tx0, b_new_id, "g", g_id, tx0)
            ]

        self.check_resolve_table(DESCRIPTORS.node_id_to_path, expected_node_id_to_path, tx_mapping)
        self.check_resolve_table(DESCRIPTORS.path_to_node_id, expected_path_to_node_id, tx_mapping)
        self.check_resolve_table(DESCRIPTORS.child_nodes, expected_child_nodes, tx_mapping)
        self.check_resolve_table(DESCRIPTORS.node_forks, expected_node_forks, tx_mapping)
        self.check_resolve_table(DESCRIPTORS.path_forks, expected_path_forks, tx_mapping)
        self.check_resolve_table(DESCRIPTORS.child_forks, expected_child_forks, tx_mapping)

    def test_merge_committed_changes(self):
        tx0 = start_transaction(timeout=100000)
        tx1 = start_transaction(tx=tx0, timeout=100000)
        tx2 = start_transaction(tx=tx1, timeout=100000)

        tx_mapping = {tx0: "tx0", tx1: "tx1", tx2: "tx2"}

        scion_id = self.create_node("rootstock", "//tmp/s")

        # trunk: //tmp/s/replace/nested
        # tx0: remove //tmp/s/replace/nested
        # tx1: remove //tmp/s/replace
        # tx2: create [//tmp/s/replace, //tmp/s/replace/nested]
        to_replace_id = self.create_node("map_node", "//tmp/s/replace")
        to_replace_nested_id = self.create_node("table", "//tmp/s/replace/nested")
        self.remove_node("//tmp/s/replace/nested", tx0)
        self.remove_node("//tmp/s/replace", tx1)
        replaced_id = self.create_node("map_node", "//tmp/s/replace", tx2)
        replaced_nested_id = self.create_node("table", "//tmp/s/replace/nested", tx2)

        # trunk: //tmp/s/remove/recursive
        # tx0: remove //tmp/s/remove
        # tx1: create //tmp/s/remove + create //tmp/s/remove/nested
        # tx2: remove //tmp/s/remove
        to_remove_id = self.create_node("map_node", "//tmp/s/remove")
        to_remove_recursive_id = self.create_node("table", "//tmp/s/remove/recursive")
        self.remove_node("//tmp/s/remove", tx0)
        recreated_id = self.create_node("map_node", "//tmp/s/remove", tx1)
        recreated_nested_id = self.create_node("table", "//tmp/s/remove/nested", tx1)
        self.remove_node("//tmp/s/remove", tx2)

        # trunk: None
        # tx0: create //tmp/s/create
        # tx1: remove //tmp/s/create
        # tx2: create //tmp/s/create
        created_1_id = self.create_node("table", "//tmp/s/create", tx0)
        self.remove_node("//tmp/s/create", tx1)
        created_2_id = self.create_node("table", "//tmp/s/create", tx2)

        # trunk: //tmp/s/remove_recreate
        # tx1: replace //tmp/s/remove_recreate
        # tx2: remove //tmp/s/remove_recreate
        remove_recreate_1_id = self.create_node("table", "//tmp/s/remove_recreate")
        remove_recreate_2_id = self.create_node("table", "//tmp/s/remove_recreate", tx1)
        self.remove_node("//tmp/s/remove_recreate", tx2)

        # node_id, path, tx_id, fork_kind="regular"
        self.fill_or_check_resolve_table(DESCRIPTORS.node_id_to_path, [
            self.node_id_to_path(scion_id, "//tmp/s"),

            self.node_id_to_path(to_replace_id, "//tmp/s/replace"),
            self.node_id_to_path(to_replace_id, "//tmp/s/replace", tx1, "tombstone"),

            self.node_id_to_path(to_replace_nested_id, "//tmp/s/replace/nested"),
            self.node_id_to_path(to_replace_nested_id, "//tmp/s/replace/nested", tx0, "tombstone"),

            self.node_id_to_path(replaced_id, "//tmp/s/replace", tx2),

            self.node_id_to_path(replaced_nested_id, "//tmp/s/replace/nested", tx2),

            self.node_id_to_path(to_remove_id, "//tmp/s/remove"),
            self.node_id_to_path(to_remove_id, "//tmp/s/remove", tx0, "tombstone"),

            self.node_id_to_path(to_remove_recursive_id, "//tmp/s/remove/recursive"),
            self.node_id_to_path(to_remove_recursive_id, "//tmp/s/remove/recursive", tx0, "tombstone"),

            self.node_id_to_path(recreated_id, "//tmp/s/remove", tx1),
            self.node_id_to_path(recreated_id, "//tmp/s/remove", tx2, "tombstone"),

            self.node_id_to_path(recreated_nested_id, "//tmp/s/remove/nested", tx1),
            self.node_id_to_path(recreated_nested_id, "//tmp/s/remove/nested", tx2, "tombstone"),

            self.node_id_to_path(created_1_id, "//tmp/s/create", tx0),
            self.node_id_to_path(created_1_id, "//tmp/s/create", tx1, "tombstone"),

            self.node_id_to_path(created_2_id, "//tmp/s/create", tx2),

            self.node_id_to_path(remove_recreate_1_id, "//tmp/s/remove_recreate"),
            self.node_id_to_path(remove_recreate_1_id, "//tmp/s/remove_recreate", tx1, "tombstone"),

            self.node_id_to_path(remove_recreate_2_id, "//tmp/s/remove_recreate", tx1),
            self.node_id_to_path(remove_recreate_2_id, "//tmp/s/remove_recreate", tx2, "tombstone"),
        ], tx_mapping)

        # path, node_id, tx_id=None
        self.fill_or_check_resolve_table(DESCRIPTORS.path_to_node_id, [
            self.path_to_node_id("//tmp/s", scion_id),

            self.path_to_node_id("//tmp/s/replace", to_replace_id),
            self.path_to_node_id("//tmp/s/replace", None, tx1),
            self.path_to_node_id("//tmp/s/replace", replaced_id, tx2),
            self.path_to_node_id("//tmp/s/replace/nested", to_replace_nested_id),
            self.path_to_node_id("//tmp/s/replace/nested", None, tx0),
            self.path_to_node_id("//tmp/s/replace/nested", replaced_nested_id, tx2),

            self.path_to_node_id("//tmp/s/remove", to_remove_id),
            self.path_to_node_id("//tmp/s/remove", None, tx0),
            self.path_to_node_id("//tmp/s/remove", recreated_id, tx1),
            self.path_to_node_id("//tmp/s/remove", None, tx2),
            self.path_to_node_id("//tmp/s/remove/recursive", to_remove_recursive_id),
            self.path_to_node_id("//tmp/s/remove/recursive", None, tx0),
            self.path_to_node_id("//tmp/s/remove/nested", recreated_nested_id, tx1),
            self.path_to_node_id("//tmp/s/remove/nested", None, tx2),

            self.path_to_node_id("//tmp/s/create", created_1_id, tx0),
            self.path_to_node_id("//tmp/s/create", None, tx1),
            self.path_to_node_id("//tmp/s/create", created_2_id, tx2),

            self.path_to_node_id("//tmp/s/remove_recreate", remove_recreate_1_id),
            self.path_to_node_id("//tmp/s/remove_recreate", remove_recreate_2_id, tx1),
            self.path_to_node_id("//tmp/s/remove_recreate", None, tx2),
        ], tx_mapping)

        # parent_id, path, node_id, tx_id=None
        self.fill_or_check_resolve_table(DESCRIPTORS.child_nodes, [
            self.child_node(scion_id, "replace", to_replace_id),
            self.child_node(scion_id, "replace", None, tx1),
            self.child_node(scion_id, "replace", replaced_id, tx2),

            self.child_node(to_replace_id, "nested", to_replace_nested_id),
            self.child_node(to_replace_id, "nested", None, tx0),

            self.child_node(replaced_id, "nested", replaced_nested_id, tx2),

            self.child_node(scion_id, "remove", to_remove_id),
            self.child_node(scion_id, "remove", None, tx0),
            self.child_node(scion_id, "remove", recreated_id, tx1),
            self.child_node(scion_id, "remove", None, tx2),

            self.child_node(to_remove_id, "recursive", to_remove_recursive_id),
            self.child_node(to_remove_id, "recursive", None, tx0),

            self.child_node(recreated_id, "nested", recreated_nested_id, tx1),
            self.child_node(recreated_id, "nested", None, tx2),

            self.child_node(scion_id, "create", created_1_id, tx0),
            self.child_node(scion_id, "create", None, tx1),
            self.child_node(scion_id, "create", created_2_id, tx2),

            self.child_node(scion_id, "remove_recreate", remove_recreate_1_id),
            self.child_node(scion_id, "remove_recreate", remove_recreate_2_id, tx1),
            self.child_node(scion_id, "remove_recreate", None, tx2),
        ], tx_mapping)

        # tx_id, node_id, path, progenitor_tx_id
        self.fill_or_check_resolve_table(DESCRIPTORS.node_forks, [
            self.node_fork(tx1, to_replace_id, "//tmp/s/replace", None),

            self.node_fork(tx0, to_replace_nested_id, "//tmp/s/replace/nested", None),

            self.node_fork(tx2, replaced_id, "//tmp/s/replace", tx2),

            self.node_fork(tx2, replaced_nested_id, "//tmp/s/replace/nested", tx2),

            self.node_fork(tx0, to_remove_id, "//tmp/s/remove", None),
            self.node_fork(tx0, to_remove_recursive_id, "//tmp/s/remove/recursive", None),

            self.node_fork(tx1, recreated_id, "//tmp/s/remove", tx1),
            self.node_fork(tx2, recreated_id, "//tmp/s/remove", tx1),

            self.node_fork(tx1, recreated_nested_id, "//tmp/s/remove/nested", tx1),
            self.node_fork(tx2, recreated_nested_id, "//tmp/s/remove/nested", tx1),

            self.node_fork(tx0, created_1_id, "//tmp/s/create", tx0),
            self.node_fork(tx1, created_1_id, "//tmp/s/create", tx0),

            self.node_fork(tx2, created_2_id, "//tmp/s/create", tx2),

            self.node_fork(tx1, remove_recreate_1_id, "//tmp/s/remove_recreate", None),

            self.node_fork(tx1, remove_recreate_2_id, "//tmp/s/remove_recreate", tx1),
            self.node_fork(tx2, remove_recreate_2_id, "//tmp/s/remove_recreate", tx1),
        ], tx_mapping)

        # tx_id, path, node_id, parent_id, progenitor_tx_id
        self.fill_or_check_resolve_table(DESCRIPTORS.path_forks, [
            self.path_fork(tx1, "//tmp/s/replace", None, None),
            self.path_fork(tx2, "//tmp/s/replace", replaced_id, None),

            self.path_fork(tx0, "//tmp/s/replace/nested", None, None),
            self.path_fork(tx2, "//tmp/s/replace/nested", replaced_nested_id, None),

            self.path_fork(tx0, "//tmp/s/remove", None, None),
            self.path_fork(tx1, "//tmp/s/remove", recreated_id, None),
            self.path_fork(tx2, "//tmp/s/remove", None, None),

            self.path_fork(tx0, "//tmp/s/remove/recursive", None, None),

            self.path_fork(tx1, "//tmp/s/remove/nested", recreated_nested_id, tx1),
            self.path_fork(tx2, "//tmp/s/remove/nested", None, tx1),

            self.path_fork(tx0, "//tmp/s/create", created_1_id, tx0),
            self.path_fork(tx1, "//tmp/s/create", None, tx0),
            self.path_fork(tx2, "//tmp/s/create", created_2_id, tx0),

            self.path_fork(tx1, "//tmp/s/remove_recreate", remove_recreate_2_id, None),
            self.path_fork(tx2, "//tmp/s/remove_recreate", None, None),
        ], tx_mapping)

        # tx_id, parent, key, child, progenitor_tx
        self.fill_or_check_resolve_table(DESCRIPTORS.child_forks, [
            self.child_fork(tx1, scion_id, "replace", None, None),
            self.child_fork(tx2, scion_id, "replace", replaced_id, None),

            self.child_fork(tx0, to_replace_id, "nested", None, None),

            self.child_fork(tx2, replaced_id, "nested", replaced_nested_id, tx2),

            self.child_fork(tx0, scion_id, "remove", None, None),
            self.child_fork(tx1, scion_id, "remove", recreated_id, None),
            self.child_fork(tx2, scion_id, "remove", None, None),

            self.child_fork(tx0, to_remove_id, "recursive", None, None),

            self.child_fork(tx1, recreated_id, "nested", recreated_nested_id, tx1),
            self.child_fork(tx2, recreated_id, "nested", None, tx1),

            self.child_fork(tx0, scion_id, "create", created_1_id, tx0),
            self.child_fork(tx1, scion_id, "create", None, tx0),
            self.child_fork(tx2, scion_id, "create", created_2_id, tx0),

            self.child_fork(tx1, scion_id, "remove_recreate", remove_recreate_2_id, None),
            self.child_fork(tx2, scion_id, "remove_recreate", None, None),
        ])

        commit_transaction(tx2)

        self.check_resolve_table(DESCRIPTORS.node_id_to_path, [
            self.node_id_to_path(scion_id, "//tmp/s"),

            self.node_id_to_path(to_replace_id, "//tmp/s/replace"),
            self.node_id_to_path(to_replace_id, "//tmp/s/replace", tx1, "tombstone"),

            self.node_id_to_path(to_replace_nested_id, "//tmp/s/replace/nested"),
            self.node_id_to_path(to_replace_nested_id, "//tmp/s/replace/nested", tx0, "tombstone"),

            self.node_id_to_path(replaced_id, "//tmp/s/replace", tx1),

            self.node_id_to_path(replaced_nested_id, "//tmp/s/replace/nested", tx1),

            self.node_id_to_path(to_remove_id, "//tmp/s/remove"),
            self.node_id_to_path(to_remove_id, "//tmp/s/remove", tx0, "tombstone"),

            self.node_id_to_path(to_remove_recursive_id, "//tmp/s/remove/recursive"),
            self.node_id_to_path(to_remove_recursive_id, "//tmp/s/remove/recursive", tx0, "tombstone"),

            self.node_id_to_path(created_1_id, "//tmp/s/create", tx0),
            self.node_id_to_path(created_1_id, "//tmp/s/create", tx1, "tombstone"),

            self.node_id_to_path(created_2_id, "//tmp/s/create", tx1),

            self.node_id_to_path(remove_recreate_1_id, "//tmp/s/remove_recreate"),
            self.node_id_to_path(remove_recreate_1_id, "//tmp/s/remove_recreate", tx1, "tombstone"),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.path_to_node_id, [
            self.path_to_node_id("//tmp/s", scion_id),

            self.path_to_node_id("//tmp/s/replace", to_replace_id),
            self.path_to_node_id("//tmp/s/replace", replaced_id, tx1),
            self.path_to_node_id("//tmp/s/replace/nested", to_replace_nested_id),
            self.path_to_node_id("//tmp/s/replace/nested", None, tx0),
            self.path_to_node_id("//tmp/s/replace/nested", replaced_nested_id, tx1),

            self.path_to_node_id("//tmp/s/remove", to_remove_id),
            self.path_to_node_id("//tmp/s/remove", None, tx0),
            self.path_to_node_id("//tmp/s/remove", None, tx1),
            self.path_to_node_id("//tmp/s/remove/recursive", to_remove_recursive_id),
            self.path_to_node_id("//tmp/s/remove/recursive", None, tx0),

            self.path_to_node_id("//tmp/s/create", created_1_id, tx0),
            self.path_to_node_id("//tmp/s/create", created_2_id, tx1),

            self.path_to_node_id("//tmp/s/remove_recreate", remove_recreate_1_id),
            self.path_to_node_id("//tmp/s/remove_recreate", None, tx1),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.child_nodes, [
            self.child_node(scion_id, "replace", to_replace_id),
            self.child_node(scion_id, "replace", replaced_id, tx1),

            self.child_node(to_replace_id, "nested", to_replace_nested_id),
            self.child_node(to_replace_id, "nested", None, tx0),

            self.child_node(replaced_id, "nested", replaced_nested_id, tx1),

            self.child_node(scion_id, "remove", to_remove_id),
            self.child_node(scion_id, "remove", None, tx0),
            self.child_node(scion_id, "remove", None, tx1),

            self.child_node(to_remove_id, "recursive", to_remove_recursive_id),
            self.child_node(to_remove_id, "recursive", None, tx0),

            self.child_node(scion_id, "create", created_1_id, tx0),
            self.child_node(scion_id, "create", created_2_id, tx1),

            self.child_node(scion_id, "remove_recreate", remove_recreate_1_id),
            self.child_node(scion_id, "remove_recreate", None, tx1),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.node_forks, [
            self.node_fork(tx1, to_replace_id, "//tmp/s/replace", None),

            self.node_fork(tx0, to_replace_nested_id, "//tmp/s/replace/nested", None),

            self.node_fork(tx1, replaced_id, "//tmp/s/replace", tx1),

            self.node_fork(tx1, replaced_nested_id, "//tmp/s/replace/nested", tx1),

            self.node_fork(tx0, to_remove_id, "//tmp/s/remove", None),

            self.node_fork(tx0, to_remove_recursive_id, "//tmp/s/remove/recursive", None),

            self.node_fork(tx0, created_1_id, "//tmp/s/create", tx0),
            self.node_fork(tx1, created_1_id, "//tmp/s/create", tx0),

            self.node_fork(tx1, created_2_id, "//tmp/s/create", tx1),

            self.node_fork(tx1, remove_recreate_1_id, "//tmp/s/remove_recreate", None),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.path_forks, [
            self.path_fork(tx1, "//tmp/s/replace", replaced_id, None),

            self.path_fork(tx0, "//tmp/s/replace/nested", None, None),
            self.path_fork(tx1, "//tmp/s/replace/nested", replaced_nested_id, None),

            self.path_fork(tx0, "//tmp/s/remove", None, None),
            self.path_fork(tx1, "//tmp/s/remove", None, None),

            self.path_fork(tx0, "//tmp/s/remove/recursive", None, None),

            self.path_fork(tx0, "//tmp/s/create", created_1_id, tx0),
            self.path_fork(tx1, "//tmp/s/create", created_2_id, tx0),

            self.path_fork(tx1, "//tmp/s/remove_recreate", None, None),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.child_forks, [
            self.child_fork(tx1, scion_id, "replace", replaced_id, None),

            self.child_fork(tx0, to_replace_id, "nested", None, None),

            self.child_fork(tx1, replaced_id, "nested", replaced_nested_id, tx1),

            self.child_fork(tx0, scion_id, "remove", None, None),
            self.child_fork(tx1, scion_id, "remove", None, None),

            self.child_fork(tx0, to_remove_id, "recursive", None, None),

            self.child_fork(tx0, scion_id, "create", created_1_id, tx0),
            self.child_fork(tx1, scion_id, "create", created_2_id, tx0),

            self.child_fork(tx1, scion_id, "remove_recreate", None, None),
        ], tx_mapping)

        commit_transaction(tx1)

        self.check_resolve_table(DESCRIPTORS.node_id_to_path, [
            self.node_id_to_path(scion_id, "//tmp/s"),

            self.node_id_to_path(to_replace_id, "//tmp/s/replace"),
            self.node_id_to_path(to_replace_id, "//tmp/s/replace", tx0, "tombstone"),

            self.node_id_to_path(to_replace_nested_id, "//tmp/s/replace/nested"),
            self.node_id_to_path(to_replace_nested_id, "//tmp/s/replace/nested", tx0, "tombstone"),

            self.node_id_to_path(replaced_id, "//tmp/s/replace", tx0),

            self.node_id_to_path(replaced_nested_id, "//tmp/s/replace/nested", tx0),

            self.node_id_to_path(to_remove_id, "//tmp/s/remove"),
            self.node_id_to_path(to_remove_id, "//tmp/s/remove", tx0, "tombstone"),

            self.node_id_to_path(to_remove_recursive_id, "//tmp/s/remove/recursive"),
            self.node_id_to_path(to_remove_recursive_id, "//tmp/s/remove/recursive", tx0, "tombstone"),

            self.node_id_to_path(created_2_id, "//tmp/s/create", tx0),

            self.node_id_to_path(remove_recreate_1_id, "//tmp/s/remove_recreate"),
            self.node_id_to_path(remove_recreate_1_id, "//tmp/s/remove_recreate", tx0, "tombstone"),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.path_to_node_id, [
            self.path_to_node_id("//tmp/s", scion_id),

            self.path_to_node_id("//tmp/s/replace", to_replace_id),
            self.path_to_node_id("//tmp/s/replace", replaced_id, tx0),
            self.path_to_node_id("//tmp/s/replace/nested", to_replace_nested_id),
            self.path_to_node_id("//tmp/s/replace/nested", replaced_nested_id, tx0),

            self.path_to_node_id("//tmp/s/remove", to_remove_id),
            self.path_to_node_id("//tmp/s/remove", None, tx0),

            self.path_to_node_id("//tmp/s/remove/recursive", to_remove_recursive_id),
            self.path_to_node_id("//tmp/s/remove/recursive", None, tx0),

            self.path_to_node_id("//tmp/s/create", created_2_id, tx0),

            self.path_to_node_id("//tmp/s/remove_recreate", remove_recreate_1_id),
            self.path_to_node_id("//tmp/s/remove_recreate", None, tx0),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.child_nodes, [
            self.child_node(scion_id, "replace", to_replace_id),
            self.child_node(scion_id, "replace", replaced_id, tx0),

            self.child_node(to_replace_id, "nested", to_replace_nested_id),
            self.child_node(to_replace_id, "nested", None, tx0),

            self.child_node(replaced_id, "nested", replaced_nested_id, tx0),

            self.child_node(scion_id, "remove", to_remove_id),
            self.child_node(scion_id, "remove", None, tx0),

            self.child_node(to_remove_id, "recursive", to_remove_recursive_id),
            self.child_node(to_remove_id, "recursive", None, tx0),

            self.child_node(scion_id, "create", created_2_id, tx0),

            self.child_node(scion_id, "remove_recreate", remove_recreate_1_id),
            self.child_node(scion_id, "remove_recreate", None, tx0),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.node_forks, [
            self.node_fork(tx0, to_replace_id, "//tmp/s/replace", None),
            self.node_fork(tx0, to_replace_nested_id, "//tmp/s/replace/nested", None),
            self.node_fork(tx0, replaced_id, "//tmp/s/replace", tx0),
            self.node_fork(tx0, replaced_nested_id, "//tmp/s/replace/nested", tx0),
            self.node_fork(tx0, to_remove_id, "//tmp/s/remove", None),
            self.node_fork(tx0, to_remove_recursive_id, "//tmp/s/remove/recursive", None),
            self.node_fork(tx0, created_2_id, "//tmp/s/create", tx0),
            self.node_fork(tx0, remove_recreate_1_id, "//tmp/s/remove_recreate", None),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.path_forks, [
            self.path_fork(tx0, "//tmp/s/replace", replaced_id, None),
            self.path_fork(tx0, "//tmp/s/replace/nested", replaced_nested_id, None),
            self.path_fork(tx0, "//tmp/s/remove", None, None),
            self.path_fork(tx0, "//tmp/s/remove/recursive", None, None),
            self.path_fork(tx0, "//tmp/s/create", created_2_id, tx0),
            self.path_fork(tx0, "//tmp/s/remove_recreate", None, None),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.child_forks, [
            self.child_fork(tx0, scion_id, "replace", replaced_id, None),
            self.child_fork(tx0, to_replace_id, "nested", None, None),
            self.child_fork(tx0, replaced_id, "nested", replaced_nested_id, tx0),
            self.child_fork(tx0, scion_id, "remove", None, None),
            self.child_fork(tx0, to_remove_id, "recursive", None, None),
            self.child_fork(tx0, scion_id, "create", created_2_id, tx0),
            self.child_fork(tx0, scion_id, "remove_recreate", None, None),
        ], tx_mapping)

        commit_transaction(tx0)

        self.check_resolve_table(DESCRIPTORS.node_id_to_path, [
            self.node_id_to_path(scion_id, "//tmp/s"),
            self.node_id_to_path(replaced_id, "//tmp/s/replace"),
            self.node_id_to_path(replaced_nested_id, "//tmp/s/replace/nested"),
            self.node_id_to_path(created_2_id, "//tmp/s/create"),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.path_to_node_id, [
            self.path_to_node_id("//tmp/s", scion_id),
            self.path_to_node_id("//tmp/s/replace", replaced_id),
            self.path_to_node_id("//tmp/s/replace/nested", replaced_nested_id),
            self.path_to_node_id("//tmp/s/create", created_2_id),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.child_nodes, [
            self.child_node(scion_id, "replace", replaced_id),
            self.child_node(replaced_id, "nested", replaced_nested_id),
            self.child_node(scion_id, "create", created_2_id),
        ], tx_mapping)

        self.check_resolve_table(DESCRIPTORS.node_forks, [], tx_mapping)
        self.check_resolve_table(DESCRIPTORS.path_forks, [], tx_mapping)
        self.check_resolve_table(DESCRIPTORS.child_forks, [], tx_mapping)
        self.check_resolve_table(DESCRIPTORS.node_snapshots, [], tx_mapping)


@authors("kvk1920")
class TestSequoiaNodeVersioningSimulation(SequoiaNodeVersioningBase):
    ENABLE_MULTIDAEMON = True
    # We need only the primary master with tx coordinator role.
    NUM_SECONDARY_MASTER_CELLS = 0
    # Don't need them here.
    NUM_CYPRESS_PROXIES = 0

    def teardown_method(self, method):
        clear_table_in_ground(DESCRIPTORS.node_id_to_path)
        clear_table_in_ground(DESCRIPTORS.path_to_node_id)
        clear_table_in_ground(DESCRIPTORS.child_nodes)
        clear_table_in_ground(DESCRIPTORS.node_forks)
        clear_table_in_ground(DESCRIPTORS.node_snapshots)
        clear_table_in_ground(DESCRIPTORS.path_forks)
        clear_table_in_ground(DESCRIPTORS.child_forks)

        super(TestSequoiaNodeVersioningSimulation, self).teardown_method(method)

    @override
    def create_node(self, node_type, path, tx=None):
        # Object types.
        types = {
            "map_node": 303,
            "table": 401,
            "rootstock": 12001,  # NB: It's scion type.
        }

        cell_tag = 10
        parts = [
            randint(0, 2**30 - 1) | (2**30),  # Sequoia bit.
            randint(0, 2**32 - 1),
            (cell_tag << 16) | types[node_type],
            randint(0, 2**31 - 1)]
        return "-".join(map(lambda part: f"{part:x}", parts))

    @override
    def remove_node(self, node_id, tx):
        pass

    @override
    def fill_or_check_resolve_table(self, table_descriptor, rows, tx_mapping=None):
        insert_rows_to_ground(table_descriptor, rows=rows)

    @override
    def lock_node(self, node_id, tx, mode):
        pass


@authors("kvk1920")
class TestSequoiaNodeVersioningReal(SequoiaNodeVersioningBase):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 3
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["sequoia_node_host", "cypress_node_host", "chunk_host"]},
        "12": {"roles": ["transaction_coordinator", "cypress_node_host"]},
        "13": {"roles": ["chunk_host", "cypress_node_host"]}
    }

    @override
    def create_node(self, node_type, path, tx=None):
        node_id = create(node_type, path, tx=tx or "0-0-0-0", force=True)
        return node_id if node_type != "rootstock" else get(f"#{node_id}&/@scion_id")

    @override
    def remove_node(self, path, tx):
        assert tx
        remove(path, tx=tx)

    @override
    def lock_node(self, node_id, tx, mode):
        lock(f"#{node_id}", tx=tx, mode=mode)

    @override
    def fill_or_check_resolve_table(self, table_descriptor, rows, tx_mapping=None):
        self.check_resolve_table(table_descriptor, rows, tx_mapping)

    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_remove_and_get(self, finish_tx):
        create("rootstock", "//tmp/s")
        initial_tree = {
            "a": {
                "b1": {"b2": {}},
                "c1": {"c2": {}},
                "d1": {"d2": {}},
            },
        }

        set("//tmp/s", initial_tree, force=True)

        scion_id = get("//tmp/s/@id")
        a_id = get("//tmp/s/a/@id")
        b1_id = get("//tmp/s/a/b1/@id")
        b2_id = get("//tmp/s/a/b1/b2/@id")
        c1_id = get("//tmp/s/a/c1/@id")
        c2_id = get("//tmp/s/a/c1/c2/@id")
        d1_id = get("//tmp/s/a/d1/@id")
        d2_id = get("//tmp/s/a/d1/d2/@id")

        initial_rows = [
            self.child_node(scion_id, "a", a_id),
            self.child_node(a_id, "b1", b1_id),
            self.child_node(b1_id, "b2", b2_id),
            self.child_node(a_id, "c1", c1_id),
            self.child_node(c1_id, "c2", c2_id),
            self.child_node(a_id, "d1", d1_id),
            self.child_node(d1_id, "d2", d2_id),
        ]

        self.check_resolve_table(DESCRIPTORS.child_nodes, rows=initial_rows)

        tx = start_transaction()
        remove("//tmp/s/a/c1", tx=tx)

        tree_after_remove = deepcopy(initial_tree)
        del tree_after_remove["a"]["c1"]

        rows_after_remove = initial_rows + [
            self.child_node(a_id, "c1", None, tx),
            self.child_node(c1_id, "c2", None, tx),
        ]

        self.check_resolve_table(DESCRIPTORS.child_nodes, rows=rows_after_remove)

        assert get("//tmp/s") == initial_tree
        assert get("//tmp/s", tx=tx) == tree_after_remove

        finish_tx(tx)

        if finish_tx is commit_transaction:
            final_rows = [
                self.child_node(scion_id, "a", a_id),
                self.child_node(a_id, "b1", b1_id),
                self.child_node(b1_id, "b2", b2_id),
                self.child_node(a_id, "d1", d1_id),
                self.child_node(d1_id, "d2", d2_id),
            ]
            final_tree = tree_after_remove
        else:
            final_rows = initial_rows
            final_tree = initial_tree

        assert get("//tmp/s") == final_tree
        self.check_resolve_table(DESCRIPTORS.child_nodes, rows=final_rows)

    def test_remove_lock_conflict(self):
        create("rootstock", "//tmp/s")

        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        a = [{"key": "a", "value": 1}]
        b = [{"key": "b", "value": 2}]
        c = [{"key": "c", "value": 3}]

        tab_id = create("table", "//tmp/s/tab")
        write_table("//tmp/s/tab", a)
        write_table("<append=%true>//tmp/s/tab", b, tx=tx1)
        write_table("<append=%true>//tmp/s/tab", c, tx=tx2)

        assert read_table("//tmp/s/tab") == a
        assert read_table("//tmp/s/tab", tx=tx1) == a + b
        assert read_table("//tmp/s/tab", tx=tx2) == a + b + c

        commit_transaction(tx2)

        assert read_table("//tmp/s/tab") == a
        assert read_table("//tmp/s/tab", tx=tx1) == a + b + c

        with raises_yt_error("Cannot take .* lock for node .* since .* lock is taken by concurrent transaction .*"):
            remove("//tmp/s/tab")

        remove("//tmp/s/tab", tx=tx1)

        assert read_table("//tmp/s/tab") == a

        with raises_yt_error("Node .* has no child with key .*"):
            read_table("//tmp/s/tab", tx=tx1)

        commit_transaction(tx1)

        with raises_yt_error("Node .* has no child with key .*"):
            read_table("//tmp/s/tab")

        with raises_yt_error("No such object .*"):
            read_table(f"#{tab_id}")

    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_snapshot_outlives_originator(self, finish_tx):
        tx = start_transaction(timeout=100000)

        create("rootstock", "//tmp/scion")
        scion_id = get("//tmp/scion/@id")
        table_id = create("table", "//tmp/scion/t")

        content = [{"a": 1, "b": "1"}, {"a": 2, "b": 2}]
        write_table("//tmp/scion/t", content)

        self.lock_node(table_id, tx, "snapshot")

        write_table("<append=%true>//tmp/scion/t", content)

        assert read_table("//tmp/scion/t") == content * 2
        assert read_table(f"#{table_id}", tx=tx) == content

        self.check_resolve_table(DESCRIPTORS.path_to_node_id, rows=[
            self.path_to_node_id("//tmp/scion", scion_id),
            self.path_to_node_id("//tmp/scion/t", table_id),
        ])
        self.check_resolve_table(DESCRIPTORS.node_id_to_path, rows=[
            self.node_id_to_path(scion_id, "//tmp/scion"),
            self.node_id_to_path(table_id, "//tmp/scion/t"),
            self.node_id_to_path(table_id, "//tmp/scion/t", tx, "snapshot"),
        ])
        self.check_resolve_table(DESCRIPTORS.child_nodes, rows=[
            self.child_node(scion_id, "t", table_id),
        ])
        self.check_resolve_table(DESCRIPTORS.node_snapshots, rows=[
            self.node_snapshot(tx, table_id),
        ], tx_mapping={tx: "tx"})

        remove("//tmp/scion")

        assert exists(f"#{table_id}", tx=tx)

        self.check_resolve_table(DESCRIPTORS.path_to_node_id, [])
        self.check_resolve_table(DESCRIPTORS.node_id_to_path, [
            self.node_id_to_path(table_id, "//tmp/scion/t", tx, "snapshot"),
        ], tx_mapping={tx: "tx"})
        self.check_resolve_table(DESCRIPTORS.node_snapshots, rows=[
            self.node_snapshot(tx, table_id),
        ], tx_mapping={tx: "tx"})

        assert read_table(f"#{table_id}", tx=tx) == content

        finish_tx(tx)

        assert not exists(f"#{table_id}")

        self.check_resolve_table(DESCRIPTORS.node_id_to_path, [])

    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_set_attribute_under_tx(self, finish_tx):
        create("table", "//tmp/t")
        tx = start_transaction()

        set("//tmp/t/@my_attribute", 123, tx=tx)
        with raises_yt_error("Attribute .* is not found"):
            get("//tmp/t/@my_attribute")

        assert get("//tmp/t/@my_attribute", tx=tx) == 123

        with raises_yt_error(f"this attribute is locked by concurrent transaction {tx}"):
            set("//tmp/t/@my_attribute", 321)

        finish_tx(tx)

        if finish_tx is commit_transaction:
            assert get("//tmp/t/@my_attribute") == 123
        else:
            with raises_yt_error("Attribute .* is not found"):
                get("//tmp/t/@my_attribute")

    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_set_value_under_tx(self, finish_tx):
        create("int64_node", "//tmp/x")
        tx = start_transaction()

        set("//tmp/x", 1)
        set("//tmp/x", 2, tx=tx)
        assert get("//tmp/x") == 1
        assert get("//tmp/x", tx=tx) == 2

        # TODO(kvk1920): unwrap error becuse for now it looks like "Internal RPC
        # call failed: failed to commit Sequoia tx: prepare failed: ...
        # <actual error message>".
        with raises_yt_error(f" since \"exclusive\" lock is taken by concurrent transaction {tx}"):
            set("//tmp/x", 3)

        finish_tx(tx)

        if finish_tx is commit_transaction:
            assert get("//tmp/x") == 2
        else:
            assert get("//tmp/x") == 1

    @pytest.mark.parametrize("finish_tx,do_copy", itertools.product(
        [commit_transaction, abort_transaction],
        [copy, move],
    ))
    def test_move_to_itself_under_tx(self, finish_tx, do_copy):
        # m1 - m2 - t
        #    ` i
        # copy/move m2 -> m1
        # m1 - t
        create("rootstock", "//tmp/scion")
        scion = get("//tmp/scion/@id")
        m1 = create("map_node", "//tmp/scion/m1")
        m2 = create("map_node", "//tmp/scion/m1/m2")
        t = create("table", "//tmp/scion/m1/m2/t")
        i = create("int64_node", "//tmp/scion/m1/i")

        content = [{"key": 1, "value": "1"}, {"key": 12, "value": "34"}]

        set(f"#{t}/@vital", False)
        set(f"#{t}/@my_attr", 123)
        write_table(f"#{t}", content)

        origin_path_to_node_id = [
            self.path_to_node_id("//tmp/scion", scion),
            self.path_to_node_id("//tmp/scion/m1", m1),
            self.path_to_node_id("//tmp/scion/m1/i", i),
            self.path_to_node_id("//tmp/scion/m1/m2", m2),
            self.path_to_node_id("//tmp/scion/m1/m2/t", t),
        ]

        origin_node_id_to_path = [
            self.node_id_to_path(scion, "//tmp/scion"),
            self.node_id_to_path(m1, "//tmp/scion/m1"),
            self.node_id_to_path(m2, "//tmp/scion/m1/m2"),
            self.node_id_to_path(t, "//tmp/scion/m1/m2/t"),
            self.node_id_to_path(i, "//tmp/scion/m1/i"),
        ]

        origin_child_node = [
            self.child_node(scion, "m1", m1),
            self.child_node(m1, "i", i),
            self.child_node(m1, "m2", m2),
            self.child_node(m2, "t", t),
        ]

        self.check_resolve_table(DESCRIPTORS.path_to_node_id, rows=origin_path_to_node_id)
        self.check_resolve_table(DESCRIPTORS.node_id_to_path, rows=origin_node_id_to_path)
        self.check_resolve_table(DESCRIPTORS.child_nodes, rows=origin_child_node)
        self.check_resolve_table(DESCRIPTORS.path_forks, rows=[])
        self.check_resolve_table(DESCRIPTORS.node_forks, rows=[])
        self.check_resolve_table(DESCRIPTORS.child_forks, rows=[])

        def check_table(path, tx=None):
            tx = {} if tx is None else {"tx": tx}
            assert read_table(path, **tx) == content
            assert not get(f"{path}/@vital", **tx)
            assert get(f"{path}/@my_attr", **tx) == 123

        check_table("//tmp/scion/m1/m2/t")

        tx = start_transaction()

        new_m1 = do_copy("//tmp/scion/m1/m2", "//tmp/scion/m1", force=True, tx=tx)
        new_t = get("//tmp/scion/m1/t/@id", tx=tx)

        self.check_resolve_table(DESCRIPTORS.path_to_node_id, rows=origin_path_to_node_id + [
            self.path_to_node_id("//tmp/scion/m1", new_m1, tx),
            self.path_to_node_id("//tmp/scion/m1/i", None, tx),
            self.path_to_node_id("//tmp/scion/m1/m2", None, tx),
            self.path_to_node_id("//tmp/scion/m1/m2/t", None, tx),
            self.path_to_node_id("//tmp/scion/m1/t", new_t, tx),
        ])
        self.check_resolve_table(DESCRIPTORS.node_id_to_path, rows=origin_node_id_to_path + [
            self.node_id_to_path(m1, "//tmp/scion/m1", tx, "tombstone"),
            self.node_id_to_path(m2, "//tmp/scion/m1/m2", tx, "tombstone"),
            self.node_id_to_path(t, "//tmp/scion/m1/m2/t", tx, "tombstone"),
            self.node_id_to_path(i, "//tmp/scion/m1/i", tx, "tombstone"),
            self.node_id_to_path(new_m1, "//tmp/scion/m1", tx),
            self.node_id_to_path(new_t, "//tmp/scion/m1/t", tx),
        ])
        self.check_resolve_table(DESCRIPTORS.child_nodes, rows=origin_child_node + [
            self.child_node(scion, "m1", new_m1, tx),
            self.child_node(m1, "i", None, tx),
            self.child_node(m1, "m2", None, tx),
            self.child_node(m2, "t", None, tx),
            self.child_node(new_m1, "t", new_t, tx),
        ])
        self.check_resolve_table(DESCRIPTORS.path_forks, rows=[
            self.path_fork(tx, "//tmp/scion/m1", new_m1, None),
            self.path_fork(tx, "//tmp/scion/m1/i", None, None),
            self.path_fork(tx, "//tmp/scion/m1/m2", None, None),
            self.path_fork(tx, "//tmp/scion/m1/m2/t", None, None),
            self.path_fork(tx, "//tmp/scion/m1/t", new_t, tx),
        ])
        self.check_resolve_table(DESCRIPTORS.node_forks, rows=[
            self.node_fork(tx, m1, "//tmp/scion/m1", None),
            self.node_fork(tx, i, "//tmp/scion/m1/i", None),
            self.node_fork(tx, m2, "//tmp/scion/m1/m2", None),
            self.node_fork(tx, t, "//tmp/scion/m1/m2/t", None),
            self.node_fork(tx, new_m1, "//tmp/scion/m1", tx),
            self.node_fork(tx, new_t, "//tmp/scion/m1/t", tx),
        ])
        self.check_resolve_table(DESCRIPTORS.child_forks, rows=[
            self.child_fork(tx, scion, "m1", new_m1, None),
            self.child_fork(tx, m1, "i", None, None),
            self.child_fork(tx, m1, "m2", None, None),
            self.child_fork(tx, m2, "t", None, None),
            self.child_fork(tx, new_m1, "t", new_t, tx),
        ])

        check_table("//tmp/scion/m1/t", tx)
        check_table("//tmp/scion/m1/m2/t")

        finish_tx(tx)

        if finish_tx is abort_transaction:
            self.check_resolve_table(DESCRIPTORS.path_to_node_id, rows=origin_path_to_node_id)
            self.check_resolve_table(DESCRIPTORS.node_id_to_path, rows=origin_node_id_to_path)
            self.check_resolve_table(DESCRIPTORS.child_nodes, rows=origin_child_node)

            check_table("//tmp/scion/m1/m2/t")
        else:
            self.check_resolve_table(DESCRIPTORS.path_to_node_id, rows=[
                self.path_to_node_id("//tmp/scion", scion),
                self.path_to_node_id("//tmp/scion/m1", new_m1),
                self.path_to_node_id("//tmp/scion/m1/t", new_t),
            ])
            self.check_resolve_table(DESCRIPTORS.node_id_to_path, rows=[
                self.node_id_to_path(scion, "//tmp/scion"),
                self.node_id_to_path(new_m1, "//tmp/scion/m1"),
                self.node_id_to_path(new_t, "//tmp/scion/m1/t"),
            ])
            self.check_resolve_table(DESCRIPTORS.child_nodes, rows=[
                self.child_node(scion, "m1", new_m1),
                self.child_node(new_m1, "t", new_t),
            ])

            check_table("//tmp/scion/m1/t")

        self.check_resolve_table(DESCRIPTORS.path_forks, rows=[])
        self.check_resolve_table(DESCRIPTORS.node_forks, rows=[])
        self.check_resolve_table(DESCRIPTORS.child_forks, rows=[])

    @pytest.mark.parametrize("finish_tx,do_copy", itertools.product(
        [commit_transaction, abort_transaction],
        [copy, move],
    ))
    def test_copy_under_tx(self, finish_tx, do_copy):
        # source (under tx1):
        # a-b-c
        #  `d
        # destination (trunk):
        # e-f-g
        #  `h-i

        create("rootstock", "//tmp/scion")
        scion = get("//tmp/scion/@id")

        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        tx_mapping = {tx1: "topmost-tx", tx2: "nested-tx"}

        # source subtree
        a = create("map_node", "//tmp/scion/a", tx=tx1)
        b = create("map_node", "//tmp/scion/a/b", tx=tx1)
        c = create("map_node", "//tmp/scion/a/b/c", tx=tx1)
        d = create("map_node", "//tmp/scion/a/d", tx=tx1)

        # destination subtree
        e = create("map_node", "//tmp/scion/e")
        f = create("map_node", "//tmp/scion/e/f")
        g = create("map_node", "//tmp/scion/e/f/g")
        h = create("map_node", "//tmp/scion/e/h")
        i = create("map_node", "//tmp/scion/e/h/i")

        path_to_node_id_source = [
            self.path_to_node_id("//tmp/scion/a", a, tx1),
            self.path_to_node_id("//tmp/scion/a/b", b, tx1),
            self.path_to_node_id("//tmp/scion/a/b/c", c, tx1),
            self.path_to_node_id("//tmp/scion/a/d", d, tx1),
        ]

        path_to_node_id_destination = [
            self.path_to_node_id("//tmp/scion/e", e),
            self.path_to_node_id("//tmp/scion/e/f", f),
            self.path_to_node_id("//tmp/scion/e/f/g", g),
            self.path_to_node_id("//tmp/scion/e/h", h),
            self.path_to_node_id("//tmp/scion/e/h/i", i),
        ]

        node_id_to_path_source = [
            self.node_id_to_path(a, "//tmp/scion/a", tx1),
            self.node_id_to_path(b, "//tmp/scion/a/b", tx1),
            self.node_id_to_path(c, "//tmp/scion/a/b/c", tx1),
            self.node_id_to_path(d, "//tmp/scion/a/d", tx1),
        ]

        node_id_to_path_destination = [
            self.node_id_to_path(e, "//tmp/scion/e"),
            self.node_id_to_path(f, "//tmp/scion/e/f"),
            self.node_id_to_path(g, "//tmp/scion/e/f/g"),
            self.node_id_to_path(h, "//tmp/scion/e/h"),
            self.node_id_to_path(i, "//tmp/scion/e/h/i"),
        ]

        child_node_source = [
            self.child_node(scion, "a", a, tx1),
            self.child_node(a, "b", b, tx1),
            self.child_node(b, "c", c, tx1),
            self.child_node(a, "d", d, tx1),
        ]

        child_node_destination = [
            self.child_node(scion, "e", e),
            self.child_node(e, "f", f),
            self.child_node(f, "g", g),
            self.child_node(e, "h", h),
            self.child_node(h, "i", i),
        ]

        self.check_resolve_table(
            DESCRIPTORS.path_to_node_id,
            [self.path_to_node_id("//tmp/scion", scion)]
            + path_to_node_id_source
            + path_to_node_id_destination,
            tx_mapping)

        self.check_resolve_table(
            DESCRIPTORS.node_id_to_path,
            [self.node_id_to_path(scion, "//tmp/scion")]
            + node_id_to_path_source
            + node_id_to_path_destination,
            tx_mapping)

        self.check_resolve_table(
            DESCRIPTORS.child_nodes,
            child_node_source + child_node_destination,
            tx_mapping)

        with raises_yt_error("Node .* already exists"):
            do_copy("//tmp/scion/a", "//tmp/scion/e", tx=tx2)

        do_copy("//tmp/scion/a", "//tmp/scion/e", tx=tx2, force=True)

        e2 = get("//tmp/scion/e/@id", tx=tx2)
        new_ids = {
            suffix: get(f"//tmp/scion/e/{suffix}/@id", tx=tx2)
            for suffix in ["b", "b/c", "d"]
        }

        path_to_node_id_delta = [
            # Target content is removed.
            r | {"transaction_id": tx2, "node_id": None}
            for r in path_to_node_id_destination
            if not demangle_sequoia_path(r["path"]).endswith("/e")
        ] + [
            # Target node is recreated.
            self.path_to_node_id("//tmp/scion/e", e2, tx2)
        ] + [
            # New target content is created.
            self.path_to_node_id(f"//tmp/scion/e/{suffix}", new_ids[suffix], tx2)
            for suffix in ("b", "b/c", "d")
        ]
        node_id_to_path_delta = [
            r | {"transaction_id": tx2, "fork_kind": "tombstone"}
            for r in node_id_to_path_destination
        ] + [
            self.node_id_to_path(e2, "//tmp/scion/e", tx=tx2),
        ] + [
            self.node_id_to_path(new_ids[suffix], f"//tmp/scion/e/{suffix}", tx2)
            for suffix in ("b", "b/c", "d")
        ]
        child_node_delta = [
            r | {"transaction_id": tx2, "child_id": None}
            for r in child_node_destination
            if r["child_key"] != "e"
        ] + [
            self.child_node(scion, "e", e2, tx2),
        ] + [
            self.child_node(e2, "b", new_ids["b"], tx2),
            self.child_node(new_ids["b"], "c", new_ids["b/c"], tx2),
            self.child_node(e2, "d", new_ids["d"], tx2),
        ]

        if do_copy is move:
            # Source is removed.
            path_to_node_id_delta += [
                r | {"transaction_id": tx2, "node_id": None}
                for r in path_to_node_id_source
            ]
            node_id_to_path_delta += [
                r | {"transaction_id": tx2, "fork_kind": "tombstone"}
                for r in node_id_to_path_source
            ]
            child_node_delta += [
                r | {"child_id": None, "transaction_id": tx2}
                for r in child_node_source
            ]

        self.check_resolve_table(
            DESCRIPTORS.path_to_node_id,
            [self.path_to_node_id("//tmp/scion", scion)]
            + path_to_node_id_source
            + path_to_node_id_destination
            + path_to_node_id_delta,
            tx_mapping)

        self.check_resolve_table(
            DESCRIPTORS.node_id_to_path,
            [self.node_id_to_path(scion, "//tmp/scion")]
            + node_id_to_path_source
            + node_id_to_path_destination
            + node_id_to_path_delta,
            tx_mapping)

        self.check_resolve_table(
            DESCRIPTORS.child_nodes,
            child_node_source + child_node_destination + child_node_delta,
            tx_mapping)

        finish_tx(tx2)
        finish_tx(tx1)

        if finish_tx is abort_transaction:
            # Source sexists only under tx1.
            expected_path_to_node_id = \
                [self.path_to_node_id("//tmp/scion", scion)] \
                + path_to_node_id_destination
            expected_node_id_to_path = \
                [self.node_id_to_path(scion, "//tmp/scion")] \
                + node_id_to_path_destination
            expected_child_nodes = child_node_destination
        else:
            expected_path_to_node_id = [
                self.path_to_node_id("//tmp/scion", scion),
                self.path_to_node_id("//tmp/scion/e", e2),
                self.path_to_node_id("//tmp/scion/e/b", new_ids["b"]),
                self.path_to_node_id("//tmp/scion/e/b/c", new_ids["b/c"]),
                self.path_to_node_id("//tmp/scion/e/d", new_ids["d"]),
            ]
            expected_node_id_to_path = [
                self.node_id_to_path(scion, "//tmp/scion"),
                self.node_id_to_path(e2, "//tmp/scion/e"),
                self.node_id_to_path(new_ids["b"], "//tmp/scion/e/b"),
                self.node_id_to_path(new_ids["b/c"], "//tmp/scion/e/b/c"),
                self.node_id_to_path(new_ids["d"], "//tmp/scion/e/d"),
            ]
            expected_child_nodes = [
                self.child_node(scion, "e", e2),
                self.child_node(e2, "b", new_ids["b"]),
                self.child_node(new_ids["b"], "c", new_ids["b/c"]),
                self.child_node(e2, "d", new_ids["d"]),
            ]

            if do_copy is copy:
                expected_path_to_node_id += [
                    r | {"transaction_id": None}
                    for r in path_to_node_id_source
                ]
                expected_node_id_to_path += [
                    r | {"transaction_id": None}
                    for r in node_id_to_path_source
                ]
                expected_child_nodes += [
                    r | {"transaction_id": None}
                    for r in child_node_source
                ]

        self.check_resolve_table(
            DESCRIPTORS.path_to_node_id,
            expected_path_to_node_id,
            tx_mapping)
        self.check_resolve_table(
            DESCRIPTORS.node_id_to_path,
            expected_node_id_to_path,
            tx_mapping)
        self.check_resolve_table(
            DESCRIPTORS.child_nodes,
            expected_child_nodes,
            tx_mapping)


##################################################################


@authors("kvk1920")
class TestSequoiaTmpCleanup(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    NUM_SECONDARY_MASTER_CELLS = 0
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["sequoia_node_host"]},
    }

    PATHS_TO_CHECK = []

    def _do_test(self):
        for path in TestSequoiaTmpCleanup.PATHS_TO_CHECK:
            assert not exists(path)
        TestSequoiaTmpCleanup.PATHS_TO_CHECK = []

        def make_path(node_id):
            return "#" + node_id

        TestSequoiaTmpCleanup.PATHS_TO_CHECK.append(make_path(create("map_node", "//tmp/a")))
        TestSequoiaTmpCleanup.PATHS_TO_CHECK.append(make_path(create("map_node", "//tmp/a/b")))
        TestSequoiaTmpCleanup.PATHS_TO_CHECK.append(make_path(create("map_node", "//tmp/a/c")))
        TestSequoiaTmpCleanup.PATHS_TO_CHECK.append(make_path(get("//tmp/@rootstock_id")) + "&")

        for path in TestSequoiaTmpCleanup.PATHS_TO_CHECK:
            assert exists(path)

    def test1(self):
        self._do_test()

    def test2(self):
        self._do_test()


##################################################################


class TestSequoiaClusterDirectoryInitialization(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    USE_SEQUOIA = True
    NUM_SECONDARY_MASTER_CELLS = 1
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["sequoia_node_host"]},
    }

    DELTA_CYPRESS_PROXY_DYNAMIC_CONFIG = {
        "object_service": {
            "allow_bypass_master_resolve": True,
        },
        "response_keeper": {
            "enable": True,
        },
        "testing": {
            "enable_ground_update_queues_sync": True,
        },
    }

    @authors("kvk1920")
    def test_cluster_directory_initialization(self):
        # The problem this test is about:
        # Cluster directory synchronizer in master sends ObjectService.Execute
        # with GetClusterMeta to Cypress proxies. If
        # "allow_bypass_master_resolve" is true then this request is considered
        # as Sequoia by default. Every Sequoia request waits for sync with QUGM.
        # But GUQM cannot be flushed until cluster directory contains Ground
        # cluster.

        create_user("u-1")

        create("map_node", "//tmp/m")

        set("//sys/@config/ground_update_queue_manager/queues/sequoia", {"pause_flush": True})

        # This ACL update is stored at ground update queue but not flushed.
        set("//tmp/m/@acl", [{"action": "allow", "permissions": ["read", "write"], "subjects": ["u-1"]}])

        # Sync is impossible here because every request to Cypress has to sync
        # with GUQM, but GUQM is paused. GUQM needs to be unpaused first.
        with Restarter(self.Env, MASTERS_SERVICE, sync=False):
            pass

        # GUQM cannot be unpaused via regular driver since every request to
        # Cypress waits for sync with GUQM on Cypress proxy. Therefore, request
        # has to be sent to master directly.
        cypress_proxy_bypass_driver = create_cypress_proxy_bypass_driver(self.Env.configs["driver"])

        def try_reset_guqm_config():
            print_debug("Trying to remove GUQM config...")
            remove("//sys/@config/ground_update_queue_manager/queues/sequoia", driver=cypress_proxy_bypass_driver)
            print_debug("GUQM config removed!")
            return True

        wait(try_reset_guqm_config, ignore_exceptions=True)

        # From this point requests to Cypress should work as usual.

        self.Env.synchronize()

        def check_path(path):
            def do_check_path():
                set(path + "/@my_attr", 1)
                return True

            return do_check_path

        # Ensure that all of cells are started (they were restarted with sync=False).
        wait(check_path("/"), ignore_exceptions=True)
        wait(check_path("//tmp"), ignore_exceptions=True)

        # Just check that Sequoia resolve works.
        assert get("//tmp/m/@acl")[0]["subjects"] == ["u-1"]
