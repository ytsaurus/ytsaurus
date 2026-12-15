import collections

from yt_env_setup import YTEnvSetup, with_portals_dir

from yt_commands import (
    authors, get_driver, insert_rows, wait, create, ls, get, set, copy, move,
    remove, link, commit_transaction,
    exists, start_transaction, abort_transaction, alter_table, write_table, sort, remount_table, generate_timestamp,
    sync_create_cells, sync_mount_table, sync_unmount_table,
    sync_freeze_table, sync_unfreeze_table, sync_reshard_table, create_dynamic_table, raises_yt_error)

from yt_helpers import get_current_time, write_log_barrier
from yt_type_helpers import make_schema

import yt.yson as yson
from yt.wrapper.ypath import escape_ypath_literal

from copy import deepcopy
import json
import os
import pytest
from time import sleep

##################################################################


@authors("shakurov", "avmatrosov")
class TestAccessLog(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # Checks structured logs.
    NUM_MASTERS = 3
    NUM_SCHEDULERS = 1
    NUM_NODES = 3
    USE_DYNAMIC_TABLES = True

    ACCESS_LOG_CONFIG_PATH = "//sys/@config/security_manager"
    CELL_TAG_TO_LOG_FILTER = {10: {"prefix_path": "//tmp/access_log", "tx_methods": False}}
    TRANSACTION_METHODS = {"StartTransaction", "CommitTransaction", "AbortTransaction"}

    OPENED_LOG_FILES = {}
    LOADED_LOGS = {}

    @classmethod
    def teardown_class(cls):
        try:
            for log in cls.OPENED_LOG_FILES.values():
                log.close()
        finally:
            cls.OPENED_LOG_FILES.clear()
            cls.LOADED_LOGS.clear()
            super().teardown_class()

    @classmethod
    def _get_access_log_path(cls, cluster_index, cell_index, peer_index):
        return os.path.join(
            cls.get_cluster_path(cluster_index),
            "logs",
            f"master-{cell_index}-{peer_index}.access.json.log")

    def _get_or_open_log(self, path):
        log = self.OPENED_LOG_FILES.get(path, None)
        if log is None:
            log = open(path, "rb")
            self.OPENED_LOG_FILES[path] = log
        return log

    def _load_log(self, path):
        log = self._get_or_open_log(path)
        loaded_logs = self.LOADED_LOGS.setdefault(path, {})
        tail = loaded_logs.get("tail", b"")
        lines = loaded_logs.setdefault("lines", [])
        while True:
            chunk = log.read(2**20)
            if not chunk:
                break

            # NB: this is inefficient but the log lines are usually short enough.
            tail += chunk

            while True:
                eol = tail.find(b'\n')
                if eol == -1:
                    break

                line = tail[:eol]
                parsed_line = json.loads(line)
                lines.append(parsed_line)
                tail = tail[eol+1:]

        loaded_logs["tail"] = tail

    def _filtered_log_lines(self, cell_tag, path_prefix=None, tx_methods=False):
        def filter_predicate(parsed_line):
            if path_prefix is not None and parsed_line.get("path", "").startswith(path_prefix):
                return True
            if tx_methods and parsed_line.get("method", "") in self.TRANSACTION_METHODS:
                return True
            return False

        for peer_index in range(0, self.NUM_MASTERS):
            cell_index = self.master_cell_index_from_cell_tag(cell_tag)
            path = self._get_access_log_path(0, cell_index, peer_index)
            self._load_log(path)
            lines = self.LOADED_LOGS[path].get("lines")
            for line in lines:
                if filter_predicate(line):
                    yield line

    def _validate_entries_against_log(
        self,
        present_entries,
        missing_entries=(),
        cell_tag_to_log_filter=None,
        expected_entry_count=None,
    ):
        if cell_tag_to_log_filter is None:
            cell_tag_to_log_filter = self.CELL_TAG_TO_LOG_FILTER

        def entry_matches_line(entry, parsed_line):
            for key, value in entry.items():
                if key in ("transaction_id", "operation_type"):
                    if parsed_line.get("transaction_info") is None or \
                       key not in parsed_line.get("transaction_info") or \
                       parsed_line.get("transaction_info")[key] != value:
                        return False
                elif parsed_line.get(key) != value:
                    return False
            return True

        def check_lines():
            present_entry_counts = [0 for entry in present_entries]
            missing_entry_counts = [0 for entry in missing_entries]

            for cell_tag, log_filter in cell_tag_to_log_filter.items():
                prefix_path = log_filter["prefix_path"]
                tx_methods = log_filter["tx_methods"]
                for filtered_line in self._filtered_log_lines(cell_tag, prefix_path, tx_methods):
                    for i in range(len(present_entries)):
                        if entry_matches_line(present_entries[i], filtered_line):
                            present_entry_counts[i] += 1

                    for i in range(len(missing_entries)):
                        if entry_matches_line(missing_entries[i], filtered_line):
                            missing_entry_counts[i] += 1

            # NB: strict equality (to 1 or NUM_MASTERS-1) could've been used here but it's tricky to achieve.
            # First of all, that would necessitate distinguishing read and write requests.
            # Second of all, some flags (e.g. "existing") are explicitly logged when true but are omitted when false.
            # Thus, an entry without such a flag will match both the true and the false cases.
            if expected_entry_count is None:
                present_entries_found = all(count > 0 for count in present_entry_counts)
            else:
                present_entries_found = all(count == expected_entry_count for count in present_entry_counts)
            return present_entries_found and all(count == 0 for count in missing_entry_counts)

        wait(check_lines, iter=30, sleep_backoff=1.0, timeout=30)

    def _set_access_log_config(self, key, value):
        path = f"{self.ACCESS_LOG_CONFIG_PATH}/{key}"
        set(path, value)
        wait(lambda: all(
            get(path, driver=get_driver(cell_index)) == value
            for cell_index in range(self.NUM_SECONDARY_MASTER_CELLS + 1)))

    def _validate_copy_log(self, path_prefix, present_entries, missing_entries=()):
        cell_tag = get(f"{path_prefix}/@native_cell_tag")
        marker_id = create("map_node", f"{path_prefix}/log_barrier_{generate_timestamp()}")

        # A later mutation on the same cell makes absence checks meaningful once its
        # Create event is visible in the followers' logs.
        self._validate_entries_against_log(
            present_entries=[*present_entries, {"method": "Create", "id": marker_id}],
            missing_entries=missing_entries,
            cell_tag_to_log_filter={cell_tag: {"prefix_path": path_prefix, "tx_methods": False}},
            expected_entry_count=self.NUM_MASTERS - 1,
        )

    def _create_copy_source(self, path, table_attributes=None):
        node_types = {
            "": "map_node",
            "/nested": "map_node",
            "/nested/table": "table",
            "/nested/document": "document",
            "/nested/scalar": "string_node",
        }
        node_ids = {}
        for suffix, node_type in node_types.items():
            attributes = {}
            if node_type == "table":
                attributes = table_attributes or {}
            node_ids[suffix] = create(
                node_type,
                path + suffix,
                recursive=True,
                attributes=attributes,
            )
        return node_types, node_ids

    @classmethod
    def modify_master_config(cls, config, multidaemon_config, cell_index, cell_tag, peer_index, cluster_index):
        access_log_path = cls._get_access_log_path(cluster_index, cell_index, peer_index)

        if "logging" in config:
            config["logging"]["flush_period"] = 100
            config["logging"]["rules"].append(
                {
                    "min_level": "debug",
                    "writers": ["access"],
                    "include_categories": ["Access"],
                    "message_format": "structured",
                }
            )
            config["logging"]["writers"]["access"] = {
                "type": "file",
                "file_name": access_log_path,
                "accepted_message_format": "structured",
            }

        access_writer_name = f"access-{cell_index}-{peer_index}"

        multidaemon_config["logging"]["flush_period"] = 100
        multidaemon_config["logging"]["rules"].append(
            {
                "min_level": "debug",
                "writers": [access_writer_name],
                "include_categories": ["Access"],
                "message_format": "structured",
            }
        )
        multidaemon_config["logging"]["writers"][access_writer_name] = {
            "type": "file",
            "file_name": access_log_path,
            "accepted_message_format": "structured",
        }

    def test_create(self):
        log_list = []

        map_node_id = create("map_node", "//tmp/access_log")
        log_list.append({"path": "//tmp/access_log", "method": "Create", "type": "map_node", "id": map_node_id})

        table_id = create("table", "//tmp/access_log/t1")
        log_list.append({"path": "//tmp/access_log/t1", "method": "Create", "type": "table", "id": table_id})

        create("table", "//tmp/access_log/t1", ignore_existing=True)
        log_list.append(
            {
                "path": "//tmp/access_log/t1",
                "method": "Create",
                "type": "table",
                "id": table_id,
                "existing": "true",
            }
        )

        table_id2 = create("table", "//tmp/access_log/t1", force=True)
        assert table_id != table_id2
        log_list.append({"path": "//tmp/access_log/t1", "method": "Create", "type": "table", "id": table_id2})

        self._validate_entries_against_log(log_list)

    def test_logs(self):
        log_list = []

        map_node_id = create("map_node", "//tmp/access_log")
        log_list.append({"path": "//tmp/access_log", "method": "Create", "type": "map_node", "id": map_node_id})

        a_id = create("table", "//tmp/access_log/a")
        log_list.append({"path": "//tmp/access_log/a", "method": "Create", "type": "table", "id": a_id})

        set("//tmp/access_log/a/@abc", "abc")
        log_list.append({"path": "//tmp/access_log/a/@abc", "method": "Set", "type": "table", "id": a_id})

        get("//tmp/access_log/a/@abc")
        log_list.append({"path": "//tmp/access_log/a/@abc", "method": "Get", "type": "table", "id": a_id})

        b_id = copy("//tmp/access_log/a", "//tmp/access_log/b")
        log_list.append(
            {
                "method": "Copy",
                "type": "table",
                "id": a_id,
                "path": "//tmp/access_log/a",
                "destination_id": b_id,
                "destination_path": "//tmp/access_log/b",
            }
        )

        b_id = copy("//tmp/access_log/a", "//tmp/access_log/b", force=True)
        log_list.append(
            {
                "method": "Copy",
                "type": "table",
                "id": a_id,
                "path": "//tmp/access_log/a",
                "destination_id": b_id,
                "destination_path": "//tmp/access_log/b",
            }
        )

        ls("//tmp/access_log")
        log_list.append({"path": "//tmp/access_log", "method": "List", "type": "map_node", "id": map_node_id})

        remove("//tmp/access_log/b")
        log_list.append({"path": "//tmp/access_log/b", "method": "Remove", "type": "table", "id": b_id})

        some_table_id = create("table", "//tmp/access_log/some_table")
        b_id = create("table", "//tmp/access_log/b")

        exists("//tmp/access_log/b")
        log_list.append({"path": "//tmp/access_log/b", "method": "Exists", "type": "table", "id": b_id})

        other_table_id = copy("//tmp/access_log/some_table", "//tmp/access_log/other_table")
        log_list.append(
            {
                "method": "Copy",
                "type": "table",
                "id": some_table_id,
                "path": "//tmp/access_log/some_table",
                "destination_id": other_table_id,
                "destination_path": "//tmp/access_log/other_table",
            }
        )

        some_node_id = create("map_node", "//tmp/access_log/some_node")

        some_node_b_id = move("//tmp/access_log/other_table", "//tmp/access_log/some_node/b")
        log_list.append(
            {
                "method": "Move",
                "type": "table",
                "id": other_table_id,
                "path": "//tmp/access_log/other_table",
                "destination_id": some_node_b_id,
                "destination_path": "//tmp/access_log/some_node/b",
            }
        )

        q_id = link("//tmp/access_log/b", "//tmp/access_log/some_node/q")
        log_list.append(
            {
                "method": "Link",
                "type": "link",
                "id": q_id,
                "path": "//tmp/access_log/some_node/q",
                "destination_path": "//tmp/access_log/b",
            }
        )

        get("//tmp/access_log/some_node/q")
        log_list.append({"path": "//tmp/access_log/b", "method": "Get", "type": "table", "id": b_id})

        remove("//tmp/access_log/some_node", recursive=True)
        log_list.append(
            {
                "path": "//tmp/access_log/some_node",
                "method": "Remove",
                "type": "map_node",
                "id": some_node_id
            }
        )

        self._validate_entries_against_log(log_list)

    def test_transaction_logs(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        log_list = []

        create("map_node", "//tmp/access_log")

        a_id = create("table", "//tmp/access_log/a", tx=tx1)
        log_list.append(
            {
                "method": "Create",
                "type": "table",
                "id": a_id,
                "path": "//tmp/access_log/a",
                "transaction_id": str(tx1),
            }
        )

        set("//tmp/access_log/a/@test", "test", tx=tx2)
        log_list.append(
            {
                "method": "Set",
                "type": "table",
                "id": a_id,
                "path": "//tmp/access_log/a/@test",
                "transaction_id": str(tx2),
            }
        )

        b_id = copy("//tmp/access_log/a", "//tmp/access_log/b", tx=tx2)
        log_list.append(
            {
                "method": "Copy",
                "type": "table",
                "id": a_id,
                "path": "//tmp/access_log/a",
                "destination_id": b_id,
                "destination_path": "//tmp/access_log/b",
                "transaction_id": str(tx2),
            }
        )

        exists("//tmp/access_log/a", tx=tx2)
        log_list.append(
            {
                "method": "Exists",
                "type": "table",
                "id": a_id,
                "path": "//tmp/access_log/a",
                "transaction_id": str(tx2),
            }
        )

        self._validate_entries_against_log(log_list)

    def test_log_dynamic_config(self):
        enabled_logs = []
        disabled_logs = []

        create("map_node", "//tmp/access_log")

        create("table", "//tmp/access_log/enabled")
        enabled_logs.append({"method": "Create", "path": "//tmp/access_log/enabled", "type": "table"})

        if self.USE_SEQUOIA:
            set("//sys/cypress_proxies/@config/enable_access_log", False)
            sleep(0.5)

        set("//sys/@config/security_manager/enable_access_log", False)

        ts = str(generate_timestamp())
        create("table", "//tmp/access_log/{}".format(ts))
        disabled_logs.append({"method": "Create", "path": "//tmp/access_log/{}".format(ts), "type": "table"})

        if self.USE_SEQUOIA:
            set("//sys/cypress_proxies/@config/enable_access_log", True)
            sleep(0.5)

        set("//sys/@config/security_manager/enable_access_log", True)

        self._validate_entries_against_log(present_entries=enabled_logs, missing_entries=disabled_logs)

    def test_original_path(self):
        log_list = []

        create("map_node", "//tmp/access_log")
        create("map_node", "//tmp/access_log/original")

        link("//tmp/access_log/original", "//tmp/access_log/linked")

        create("table", "//tmp/access_log/linked/t")
        log_list.append(
            {
                "path": "//tmp/access_log/original/t",
                "method": "Create",
                "original_path": "//tmp/access_log/linked/t",
            }
        )

        copy("//tmp/access_log/linked/t", "//tmp/access_log/linked/t2")
        log_list.append(
            {
                "path": "//tmp/access_log/original/t",
                "method": "Copy",
                "original_path": "//tmp/access_log/linked/t",
                "destination_path": "//tmp/access_log/original/t2",
                "original_destination_path": "//tmp/access_log/linked/t2",
            }
        )

        set("//tmp/access_log/linked/t/@test", "test")
        log_list.append(
            {
                "path": "//tmp/access_log/original/t/@test",
                "method": "Set",
                "original_path": "//tmp/access_log/linked/t/@test",
            }
        )

        self._validate_entries_against_log(log_list)

    @authors("evanevannnn")
    @pytest.mark.parametrize("mode", ["copy", "move"])
    def test_recursive_copy_logs(self, mode):
        self._set_access_log_config("enable_recursive_copy_access_log", True)
        source = "//tmp/access_log/source"
        destination = "//tmp/access_log/destination"
        node_types, source_ids = self._create_copy_source(source)

        destination_id = (copy if mode == "copy" else move)(source, destination)
        assert get(destination + "/@id") == destination_id
        assert exists(source) == (mode == "copy")

        expected = []
        for suffix, node_type in node_types.items():
            cloned_id = get(destination + suffix + "/@id")
            assert cloned_id != source_ids[suffix]
            if node_type == "string_node":
                continue
            expected.append({
                "method": mode.capitalize(),
                "type": node_type,
                "id": source_ids[suffix],
                "path": source + suffix,
                "destination_id": cloned_id,
                "destination_path": destination + suffix,
            })

        self._validate_copy_log("//tmp/access_log", expected, missing_entries=[{
            "method": mode.capitalize(),
            "id": source_ids["/nested/scalar"],
        }])

    @authors("evanevannnn")
    @pytest.mark.parametrize("mode", ["copy", "move"])
    def test_recursive_copy_original_paths(self, mode):
        self._set_access_log_config("enable_recursive_copy_access_log", True)

        source_parent = "//tmp/access_log/source_parent"
        source_alias = "//tmp/access_log/source_alias"

        destination_parent = "//tmp/access_log/destination_parent"
        destination_alias = "//tmp/access_log/destination_alias"

        source = source_parent + "/source"
        requested_source = source_alias + "/source"
        destination = destination_parent + "/destination"
        requested_destination = destination_alias + "/destination"

        child_suffix = "/nested/" + escape_ypath_literal("абвг/@&")
        source_ids = {
            "": create("map_node", source, recursive=True),
            "/nested": create("map_node", source + "/nested"),
            child_suffix: create("document", source + child_suffix),
        }
        create("map_node", destination_parent)
        link(source_parent, source_alias)
        link(destination_parent, destination_alias)

        (copy if mode == "copy" else move)(requested_source, requested_destination)

        expected = []
        for suffix, source_id in source_ids.items():
            expected.append({
                "method": mode.capitalize(),
                "id": source_id,
                "path": source + suffix,
                "original_path": requested_source + suffix,
                "destination_id": get(destination + suffix + "/@id"),
                "destination_path": destination + suffix,
                "original_destination_path": requested_destination + suffix,
            })
        self._validate_copy_log("//tmp/access_log", expected)

    @authors("evanevannnn")
    @pytest.mark.parametrize("mode", ["copy", "move"])
    def test_recursive_copy_failure_logs(self, mode):
        self._set_access_log_config("enable_recursive_copy_access_log", True)
        source = "//tmp/access_log/source"
        _, source_ids = self._create_copy_source(source)
        destination = "//tmp/access_log/missing/destination"

        with raises_yt_error("Node .* has no child with key .*"):
            (copy if mode == "copy" else move)(source, destination, recursive=False)

        assert not exists(destination)
        for suffix, source_id in source_ids.items():
            assert get(source + suffix + "/@id") == source_id
        missing_entries = [{"method": mode.capitalize(), "id": source_id} for source_id in source_ids.values()]
        self._validate_copy_log("//tmp/access_log", present_entries=[], missing_entries=missing_entries)

    @authors("evanevannnn")
    def test_recursive_copy_ignore_existing_logs(self):
        self._set_access_log_config("enable_recursive_copy_access_log", True)
        source = "//tmp/access_log/source"
        destination = "//tmp/access_log/destination"
        _, source_ids = self._create_copy_source(source)
        destination_id = create("map_node", destination)
        child_id = create("document", destination + "/existing")

        copy(source, destination, ignore_existing=True)

        assert get(destination + "/@id") == destination_id
        assert get(destination + "/existing/@id") == child_id
        assert ls(destination) == ["existing"]
        missing_entries = [{"method": "Copy", "id": source_id} for suffix, source_id in source_ids.items() if suffix]
        self._validate_copy_log("//tmp/access_log", [{
            "method": "Copy",
            "id": source_ids[""],
            "path": source,
        }], missing_entries=missing_entries)

    def test_table_logs(self):
        sync_create_cells(1)
        log_list = []

        create("map_node", "//tmp/access_log")
        create_dynamic_table("//tmp/access_log/table", schema=[{"name": "value", "type": "string"}])

        sync_mount_table("//tmp/access_log/table")
        log_list.append({"path": "//tmp/access_log/table", "method": "PrepareMount"})
        log_list.append({"path": "//tmp/access_log/table", "method": "CommitMount"})

        remount_table("//tmp/access_log/table")
        log_list.append({"path": "//tmp/access_log/table", "method": "PrepareRemount"})
        log_list.append({"path": "//tmp/access_log/table", "method": "CommitRemount"})

        sync_freeze_table("//tmp/access_log/table")
        log_list.append({"path": "//tmp/access_log/table", "method": "PrepareFreeze"})
        log_list.append({"path": "//tmp/access_log/table", "method": "CommitFreeze"})

        sync_unfreeze_table("//tmp/access_log/table")
        log_list.append({"path": "//tmp/access_log/table", "method": "PrepareUnfreeze"})
        log_list.append({"path": "//tmp/access_log/table", "method": "CommitUnfreeze"})

        sync_unmount_table("//tmp/access_log/table")
        log_list.append({"path": "//tmp/access_log/table", "method": "PrepareUnmount"})
        log_list.append({"path": "//tmp/access_log/table", "method": "CommitUnmount"})

        sync_reshard_table("//tmp/access_log/table", 1)
        log_list.append({"path": "//tmp/access_log/table", "method": "PrepareReshard"})
        log_list.append({"path": "//tmp/access_log/table", "method": "CommitReshard"})

        self._validate_entries_against_log(log_list)

    def test_alter(self):
        log_list = []

        create("map_node", "//tmp/access_log")
        create("table", "//tmp/access_log/table")
        schema1 = make_schema(
            [{"name": "a", "type": "string", "required": False}],
            strict=False,
            unique_keys=False,
        )
        alter_table("//tmp/access_log/table", schema=schema1)

        log_list.append({"path": "//tmp/access_log/table", "method": "Alter"})
        self._validate_entries_against_log(log_list)

    def test_expiration_time(self):
        log_list = []

        create("map_node", "//tmp/access_log")
        create(
            "table",
            "//tmp/access_log/table",
            attributes={"expiration_time": str(get_current_time())}
        )

        wait(lambda: not exists("//tmp/access_log/table"))

        log_list.append({
            "path": "//tmp/access_log/table",
            "method": "TtlRemove"})
        self._validate_entries_against_log(log_list)

    def test_write_table(self):
        log_list = []

        create("map_node", "//tmp/access_log")
        table_id = create("table", "//tmp/access_log/t1")

        write_table("//tmp/access_log/t1", {"foo": "bar"})

        log_list.append(
            {
                "path": "//tmp/access_log/t1",
                "type": "table",
                "id": table_id,
                "method": "BeginUpload",
                "mode": "overwrite"
            }
        )

        self._validate_entries_against_log(log_list)
        write_table("<append=%true>//tmp/access_log/t1", {"foo2": "bar2"})

        log_list.append(
            {
                "path": "//tmp/access_log/t1",
                "type": "table",
                "id": table_id,
                "method": "BeginUpload",
                "mode": "append"
            }
        )

        self._validate_entries_against_log(log_list)

    def test_sort(self):
        log_list = []

        create("map_node", "//tmp/access_log")
        create("table", "//tmp/access_log/t1")
        table_id2 = create("table", "//tmp/access_log/t2")

        write_table("<append=%true>//tmp/access_log/t1", {"a": 25, "b": "foo"})
        write_table("<append=%true>//tmp/access_log/t1", {"a": 100, "b": "bar"})
        write_table("<append=%true>//tmp/access_log/t1", {"a": 41, "b": "foobar"})
        write_table("<append=%true>//tmp/access_log/t1", {"a": 23, "b": "barfoo"})

        sort(in_="//tmp/access_log/t1", out="//tmp/access_log/t2", sort_by=["a"])

        log_list.append(
            {
                "path": "//tmp/access_log/t2",
                "type": "table",
                "id": table_id2,
                "method": "BeginUpload",
                "operation_type": "sort"
            }
        )

        self._validate_entries_against_log(log_list)

    def test_revise(self):
        create("map_node", "//tmp/access_log")

        create("table", "//tmp/access_log/t")
        id = get("//tmp/access_log/t/@id")

        write_table("<append=%true>//tmp/access_log/t", {"a": 25, "b": "foo"})
        log_list = [
            {
                "path": "//tmp/access_log/t",
                "type": "table",
                "id": id,
                "method": "Revise",
                "revision_type": "content"
            }
        ]
        self._validate_entries_against_log(log_list)

        set("//tmp/access_log/t/@qqq", 12)
        log_list = [
            {
                "path": "//tmp/access_log/t",
                "type": "table",
                "id": id,
                "method": "Revise",
                "revision_type": "attributes"
            }
        ]
        self._validate_entries_against_log(log_list)

        tx = start_transaction()
        set("//tmp/access_log/t/@qqq", 56, tx=tx)
        abort_transaction(tx)
        log_list = [
            {
                "path": "//tmp/access_log/t",
                "type": "table",
                "id": id,
                "method": "Revise",
                "transaction_id": tx,
                "revision_type": "attributes"
            }
        ]
        self._validate_entries_against_log(log_list)

    @authors("rebenkoy")
    def test_mutation_id(self):
        document_path = "//tmp/access_log/document"
        create("map_node", "//tmp/access_log")
        create("document", document_path)
        set(document_path, 0)
        set(document_path, 1)
        set(document_path, 2)
        set(document_path, 3)
        get(document_path)

        def check():
            mutation_id_to_line = collections.defaultdict(list)
            for cell_tag in self.CELL_TAG_TO_LOG_FILTER.keys():
                for line in self._filtered_log_lines(cell_tag, "//tmp/access_log/document"):
                    mutation_id_to_line[line.get("mutation_id")].append(line)
            for mutation_id in mutation_id_to_line:
                if mutation_id is None:
                    return len(mutation_id_to_line[mutation_id]) == 1 and \
                        mutation_id_to_line[mutation_id][0]["method"] == "Get"
                else:
                    return len(mutation_id_to_line[mutation_id]) % (self.NUM_MASTERS - 1) == 0
            return False

        wait(check, iter=30, sleep_backoff=1.0, timeout=30)

    @authors("kvk1920")
    def test_transaction_actions_log(self):
        create("map_node", "//tmp/access_log")
        parameters = {"replicate_to_master_cell_tags": [10, 11, 12]}
        tx = start_transaction(parameters=parameters)
        tx_a = start_transaction(tx=tx, parameters=parameters)
        tx_b = start_transaction(tx=tx, parameters=parameters)
        tx_c = start_transaction(tx=tx_b, parameters=parameters)
        abort_transaction(tx=tx_a, parameters=parameters)
        tx_d = start_transaction(tx=tx, parameters=parameters)
        commit_transaction(tx=tx_d, parameters=parameters)
        commit_transaction(tx=tx_c, parameters=parameters)
        commit_transaction(tx=tx, parameters=parameters)

        def make_entry(entry):
            action, transaction, chain = entry
            last_transaction = {"transaction_id": transaction}
            info = {"method": f"{action}Transaction", "transaction_info": last_transaction}
            for ancestor in chain:
                last_transaction["parent"] = {"transaction_id": ancestor}
                last_transaction = last_transaction["parent"]
            return info

        expected = list(map(make_entry, [
            ("Start", tx, []),
            ("Start", tx_a, [tx]),
            ("Start", tx_b, [tx]),
            ("Start", tx_c, [tx_b, tx]),
            ("Abort", tx_a, [tx]),
            ("Start", tx_d, [tx]),
            ("Commit", tx_d, [tx]),
            ("Commit", tx_c, [tx_b, tx]),
            ("Abort", tx_b, [tx]),
            ("Commit", tx, []),
        ]))

        cell_tag_to_log_filter = deepcopy(self.CELL_TAG_TO_LOG_FILTER)
        for cell_tag, log_filter in cell_tag_to_log_filter.items():
            log_filter["tx_methods"] = True
        self._validate_entries_against_log(expected, cell_tag_to_log_filter=cell_tag_to_log_filter)

    @authors("shakurov")
    def test_non_latin(self):
        src_basename = "синхрофазотрон"
        dst_basename = "недоколлайдер"

        # This is piece of AppendYPathLiteral, essentially.
        def ypath_escape(s):
            result = []
            for b in s.encode('utf-8'):
                result.append('\\x')
                result.append(f'{b >> 4:x}')
                result.append(f'{b & 0xf:x}')
            return ''.join(result)
        src_basename_escaped = ypath_escape(src_basename)
        dst_basename_escaped = ypath_escape(dst_basename)

        create("table", f"//tmp/access_log/{src_basename}", recursive=True)
        copy(f"//tmp/access_log/{src_basename}", f"//tmp/access_log/{dst_basename}")
        log_list = [
            {
                "path": f"//tmp/access_log/{src_basename_escaped}",
                "original_path": f"//tmp/access_log/{src_basename_escaped}",
                "destination_path": f"//tmp/access_log/{dst_basename_escaped}",
                "original_destination_path": f"//tmp/access_log/{dst_basename_escaped}",
                "type": "table",
                "method": "Copy",
            }
        ]
        self._validate_entries_against_log(log_list)

    @authors("ifsmirnov")
    def test_revise_insert_rows(self):
        set("//sys/@config/tablet_manager/update_table_content_revision_on_heartbeat", True)
        # TODO(ifsmirnov): YT-29373: Enable native-cell Revise logging for Sequoia tables.
        if not self.USE_SEQUOIA:
            set("//sys/@config/tablet_manager/log_revise_on_heartbeat_at_native_cell", True)

        sync_create_cells(1)

        create("map_node", "//tmp/access_log")

        attributes = {"external_cell_tag": 12} if self.NUM_SECONDARY_MASTER_CELLS > 0 else {}
        attributes["dynamic_store_auto_flush_period"] = yson.YsonEntity()

        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]

        create_dynamic_table("//tmp/access_log/table", schema=schema, **attributes)
        sync_mount_table("//tmp/access_log/table")

        driver = get_driver(2 if self.NUM_SECONDARY_MASTER_CELLS > 0 else 0)
        table_id = get("//tmp/access_log/table/@id")

        # Reads new logs and adds them to LOADED_LOGS.
        self._validate_entries_against_log([])

        # Dropping loaded lines is used as a barrier to previous logs
        # to check that Revise is logged after the insert.
        # NB: partial tails must be kept since log file offsets are shared across tests.
        for loaded_log in self.LOADED_LOGS.values():
            loaded_log["lines"] = []

        old_content_revision = get(f"#{table_id}/@content_revision", driver=driver)
        insert_rows("//tmp/access_log/table", [{"key": 0, "value": "0"}])
        wait(lambda: get(f"#{table_id}/@content_revision", driver=driver) != old_content_revision)

        log_list = [{
            "path": f"#{table_id}" if self.NUM_SECONDARY_MASTER_CELLS > 0 else "//tmp/access_log/table",
            "type": "table",
            "id": table_id,
            "method": "Revise",
            "revision_type": "content",
        }]

        cell_tag_to_log_filter = (
            {12: {"prefix_path": f"#{table_id}", "tx_methods": False}}
            if self.NUM_SECONDARY_MASTER_CELLS > 0
            else None)
        if self.NUM_SECONDARY_MASTER_CELLS > 0 and not self.USE_SEQUOIA:
            log_list.append({
                "path": "//tmp/access_log/table",
                "type": "table",
                "id": table_id,
                "method": "Revise",
                "revision_type": "content",
            })
            cell_tag_to_log_filter[get("//tmp/access_log/table/@native_cell_tag")] = {
                "prefix_path": "//tmp/access_log/table",
                "tx_methods": False,
            }

        self._validate_entries_against_log(log_list, cell_tag_to_log_filter=cell_tag_to_log_filter)


##################################################################


class TestAccessLogPortal(TestAccessLog):
    ENABLE_MULTIDAEMON = False  # Checks structured logs.
    NUM_SECONDARY_MASTER_CELLS = 3
    ENABLE_TMP_PORTAL = True

    CELL_TAG_TO_LOG_FILTER = {11: {"prefix_path": "//tmp/access_log", "tx_methods": False}}

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["cypress_node_host"]},
        "12": {"roles": ["chunk_host", "cypress_node_host"]},
        "13": {"roles": ["chunk_host"]},
    }

    @authors("kvk1920")
    def test_transaction_actions_log(self):
        pass

    @authors("shakurov")
    @with_portals_dir
    def test_logs_portal(self):
        log_list = []

        create("map_node", "//tmp/access_log")
        doc_id = create("document", "//tmp/access_log/doc")

        create("portal_entrance", "//portals/p1", attributes={"exit_cell_tag": 12})
        portal_exit_id = get("//portals/p1/@id")
        moved_doc_id = move("//tmp/access_log/doc", "//portals/p1/doc")

        log_list.append(
            {
                "method": "LockCopySource",
                "type": "document",
                "id": doc_id,
                "path": "//tmp/access_log/doc",
            })
        log_list.append(
            {
                "method": "LockCopyDestination",
                "type": "portal_exit",
                "id": portal_exit_id,
                "path": "//portals/p1",
            })
        log_list.append(
            {
                "method": "AssembleTreeCopy",
                "type": "document",
                "id": moved_doc_id,
                "path": "//portals/p1/doc",
            })

        self._validate_entries_against_log(log_list, cell_tag_to_log_filter={
            11: {"prefix_path": "//tmp/access_log", "tx_methods": False},
            12: {"prefix_path": "//portals/p1", "tx_methods": False}})

    @authors("evanevannnn")
    @pytest.mark.parametrize("mode", ["copy", "move"])
    @with_portals_dir
    def test_recursive_copy_logs_portal(self, mode):
        self._set_access_log_config("enable_recursive_copy_access_log", True)
        source = "//tmp/access_log/source"
        destination = "//portals/p1/destination"
        node_types, source_ids = self._create_copy_source(source, table_attributes={"external_cell_tag": 13})
        create("portal_entrance", "//portals/p1", attributes={"exit_cell_tag": 12})
        assert get(source + "/@native_cell_tag") == 11

        destination_id = (copy if mode == "copy" else move)(source, destination)
        assert get(destination + "/@id") == destination_id
        assert get(destination + "/@native_cell_tag") == 12
        assert exists(source) == (mode == "copy")

        source_entries = []
        destination_entries = []
        destination_ids = {}
        for suffix, node_type in node_types.items():
            cloned_id = get(destination + suffix + "/@id")
            destination_ids[suffix] = cloned_id
            assert cloned_id != source_ids[suffix]
            if node_type == "string_node":
                continue
            source_entries.append({
                "method": "LockCopySource",
                "type": node_type,
                "id": source_ids[suffix],
                "path": source + suffix,
            })
            destination_entries.append({
                "method": "AssembleTreeCopy",
                "type": node_type,
                "id": cloned_id,
                "path": destination + suffix,
            })

        self._validate_copy_log("//tmp/access_log", source_entries, missing_entries=[{
            "method": "LockCopySource",
            "id": source_ids["/nested/scalar"],
        }])
        self._validate_copy_log("//portals/p1", destination_entries, missing_entries=[{
            "method": "AssembleTreeCopy",
            "id": destination_ids["/nested/scalar"],
        }])


##################################################################


@authors("danilalexeev")
class TestAccessLogSequoia(TestAccessLog):
    ENABLE_MULTIDAEMON = False  # Checks structured logs.
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    NUM_NODES = 3
    NUM_CYPRESS_PROXIES = 1
    NUM_SECONDARY_MASTER_CELLS = 2

    ACCESS_LOG_CONFIG_PATH = "//sys/cypress_proxies/@config"

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["sequoia_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    DELTA_CYPRESS_PROXY_DYNAMIC_CONFIG = {
        "enable_access_log": True,
    }

    CELL_TAG_TO_LOG_FILTER = {
        10: {"prefix_path": "//tmp/access_log", "tx_methods": False},
        11: {"prefix_path": "//tmp/access_log", "tx_methods": False},
    }

    @classmethod
    def _get_cypress_proxy_access_log_path(cls, cluster_index):
        return os.path.join(cls.get_cluster_path(cluster_index), "logs", "cypress-proxy.access.json.log")

    @classmethod
    def modify_cypress_proxy_config(cls, config, cluster_index):
        if "logging" not in config:
            config["logging"] = {"flush_period": 100, "rules": [], "writers": {}}
        config["logging"]["flush_period"] = 100
        config["logging"]["rules"].append(
            {
                "min_level": "debug",
                "writers": ["access"],
                "include_categories": ["Access"],
                "message_format": "structured",
            }
        )
        config["logging"]["writers"]["access"] = {
            "type": "file",
            "file_name": cls._get_cypress_proxy_access_log_path(cluster_index),
            "accepted_message_format": "structured",
        }

    def _filtered_log_lines(self, cell_tag, path_prefix=None, tx_methods=False):
        def filter_predicate(parsed_line):
            if path_prefix is not None and parsed_line.get("path", "").startswith(path_prefix):
                return True
            if tx_methods and parsed_line.get("method", "") in self.TRANSACTION_METHODS:
                return True
            return False

        for peer_index in range(0, self.NUM_MASTERS):
            cell_index = self.master_cell_index_from_cell_tag(cell_tag)
            path = self._get_access_log_path(0, cell_index, peer_index)
            self._load_log(path)
            for line in self.LOADED_LOGS[path].get("lines", []):
                if filter_predicate(line):
                    yield line

        # Bind Cypress proxy to the primary cell to avoid duplicates.
        if cell_tag == 10:
            proxy_log_path = self._get_cypress_proxy_access_log_path(0)
            self._load_log(proxy_log_path)
            for line in self.LOADED_LOGS[proxy_log_path].get("lines", []):
                if filter_predicate(line):
                    yield line

    def _set_access_log_config(self, key, value):
        set(f"{self.ACCESS_LOG_CONFIG_PATH}/{key}", value)
        proxies_path = "//sys/cypress_proxies"
        self._wait_for_dynamic_config(
            proxies_path,
            get(self.ACCESS_LOG_CONFIG_PATH),
            ls(proxies_path),
        )

    def _validate_copy_log(self, path_prefix, present_entries, missing_entries=()):
        proxy_address = ls("//sys/cypress_proxies")[0]
        write_log_barrier(proxy_address, category="Access")
        self._validate_entries_against_log(
            present_entries=present_entries,
            missing_entries=missing_entries,
            cell_tag_to_log_filter={10: {"prefix_path": path_prefix, "tx_methods": False}},
            expected_entry_count=1,
        )

    def test_mutation_id(self):
        pass  # Proxy emits a random mutation_id per entry; master-peer dedup semantics do not apply.
