from yt_commands import (
    authors, create_dynamic_table, create_user, get, link, make_ace, raises_yt_error, set, sync_create_cells,
    sync_mount_table, wait)

from yt_helpers import read_structured_log

from abc import ABCMeta, abstractmethod


def make_access_log_rule_and_writer(file_name):
    rule = {
        "min_level": "debug",
        "include_categories": ["Access"],
        "message_format": "structured",
    }
    writer = {
        "type": "file",
        "file_name": file_name,
        "format": "yson",
    }
    return rule, writer


class DynamicTableAccessLogBase(metaclass=ABCMeta):
    @abstractmethod
    def _get_access_log_file(self):
        pass

    @abstractmethod
    def _enable_access_logger(self):
        pass

    @abstractmethod
    def _lookup_rows(self, path, keys, authenticated_user="root"):
        pass

    @abstractmethod
    def _select_rows(self, query, authenticated_user="root"):
        pass

    def _create_sorted_table(self, path):
        create_dynamic_table(
            path,
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ])

    def _read_access_log(self, table_path):
        table_id = get(f"{table_path}/@id")
        return sorted(
            (entry["user"], entry["method"], entry["path"])
            for entry in read_structured_log(self._get_access_log_file())
            if entry.get("id", None) == table_id)

    @authors("atalmenev")
    def test_dynamic_table_access_log(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        self._lookup_rows("//tmp/t", [{"key": 1}])

        self._enable_access_logger()

        def select_logged():
            self._select_rows("* from [//tmp/t]")
            return len(self._read_access_log("//tmp/t")) > 0

        wait(select_logged)

        assert self._read_access_log("//tmp/t") == [("root", "SelectRows", "//tmp/t")]

        def lookup_logged():
            for _ in range(3):
                self._lookup_rows("//tmp/t", [{"key": 1}])
            return len(self._read_access_log("//tmp/t")) == 2

        wait(lookup_logged)

        assert self._read_access_log("//tmp/t") == [
            ("root", "LookupRows", "//tmp/t"),
            ("root", "SelectRows", "//tmp/t"),
        ]

    @authors("atalmenev")
    def test_nested_query_access_log(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        self._create_sorted_table("//tmp/joined")
        sync_mount_table("//tmp/t")
        sync_mount_table("//tmp/joined")

        self._enable_access_logger()

        def subquery_logged():
            self._select_rows("* from (select * from [//tmp/t])")
            return len(self._read_access_log("//tmp/t")) > 0

        wait(subquery_logged)

        assert self._read_access_log("//tmp/t") == [("root", "SelectRows", "//tmp/t")]

        def join_logged():
            self._select_rows("key from [//tmp/t] join [//tmp/joined] using key")
            return len(self._read_access_log("//tmp/joined")) > 0

        wait(join_logged)

        assert self._read_access_log("//tmp/t") == [("root", "SelectRows", "//tmp/t")]
        assert self._read_access_log("//tmp/joined") == [("root", "SelectRows", "//tmp/joined")]

    @authors("atalmenev")
    def test_symlink_access_log(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        link("//tmp/t", "//tmp/link")

        self._enable_access_logger()

        def logged():
            self._lookup_rows("//tmp/t", [{"key": 1}])
            self._lookup_rows("//tmp/link", [{"key": 1}])
            return len(self._read_access_log("//tmp/t")) == 2

        wait(logged)

        assert self._read_access_log("//tmp/t") == [
            ("root", "LookupRows", "//tmp/link"),
            ("root", "LookupRows", "//tmp/t"),
        ]

    @authors("atalmenev")
    def test_denied_access_log(self):
        sync_create_cells(1)
        create_user("u")
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        set("//tmp/t/@acl", [make_ace("deny", "u", "read")])

        self._enable_access_logger()

        def logged():
            with raises_yt_error("Access denied"):
                self._lookup_rows("//tmp/t", [{"key": 1}], authenticated_user="u")
            with raises_yt_error("Access denied"):
                self._select_rows("* from [//tmp/t]", authenticated_user="u")
            return len(self._read_access_log("//tmp/t")) == 2

        wait(logged)

        assert self._read_access_log("//tmp/t") == [
            ("u", "LookupRows", "//tmp/t"),
            ("u", "SelectRows", "//tmp/t"),
        ]
