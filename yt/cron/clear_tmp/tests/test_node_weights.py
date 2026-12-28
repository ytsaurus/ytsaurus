import datetime
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from clear_tmp_impl import CleanupCounters, RemovalReason, Resources, collect_objects_to_remove, main
from yt.yson import to_yson_type


def make_object(path, age=1, owner="alice", protected=False):
    return to_yson_type(path, attributes={
        "type": "table", "owner": owner, "account": "tmp", "acl": [], "locks": [],
        "revision": 1, "modification_time": age,
        "clear_tmp_config": {"dont_prune": protected},
        "resource_usage": {"disk_space": 1, "chunk_count": 1, "disk_space_per_medium": {"default": 1}},
    })


class TestAccountNodeRatio(TestCase):
    def test_node_ratio_precedence(self):
        args = ["clear_tmp", "--account", "tmp", "--account-usage-ratio-save-total", "0.4"]
        ratio = "--account-node-usage-ratio-save-total"
        for extra, expected in [
            ([], 4),
            ([ratio, "0.75"], 7),
            ([ratio, "0"], 0),
            ([ratio, "0.75", "--max-node-count", "3"], 3),
        ]:
            with self.subTest(extra=extra), patch("sys.argv", args + extra), \
                    patch("clear_tmp_impl.configure_logger"), patch("clear_tmp_impl.yt.YtClient") as client, \
                    patch("clear_tmp_impl.report_counters") as report:
                client.return_value.COMMAND_PARAMS = {}
                client.return_value.config = {"proxy": {"url": "localhost"}}
                client.return_value.get.return_value = 10
                client.return_value.exists.return_value = False
                main()
                parsed = report.call_args.args[1]
                self.assertEqual(parsed.max_node_count, expected)
                self.assertEqual(parsed.max_disk_space, 4)
                self.assertEqual(parsed.max_chunk_count, 4)


class TestNodeWeights(TestCase):
    def collect(self, objects, limit=None, owner_limit=None):
        args = SimpleNamespace(
            account="tmp", do_not_remove_objects_with_other_account=False,
            do_not_remove_objects_with_locks=False, dont_prune_white_list=None,
            safe_age=datetime.timedelta(), max_age=datetime.timedelta(days=100),
            remove_empty=False, max_dir_node_count=40000,
            max_disk_space_per_owner=None, max_chunk_count_per_owner=None,
            max_node_count_per_owner=owner_limit,
        )
        self.total = Resources(None, limit, None)
        self.owners = {}
        client = Mock()
        client.search.return_value = objects
        with patch("clear_tmp_impl.get_age", side_effect=lambda age: datetime.timedelta(days=age)):
            return collect_objects_to_remove(
                client, "//tmp/root", [], set(), "modification_time", {},
                self.total, self.owners, args, CleanupCounters())

    def test_depth_does_not_affect_global_or_owner_quota(self):
        result = self.collect([
            make_object("//tmp/root/new"),
            make_object("//tmp/root/old/deep/table", age=2),
        ], limit=2, owner_limit=2)
        self.assertEqual(result, [])
        self.assertEqual(self.total.node_count, 2)
        self.assertEqual(self.owners["alice"].node_count, 2)

    def test_global_limit_removes_only_oldest_table(self):
        result = self.collect([
            make_object("//tmp/root/shared/a"),
            make_object("//tmp/root/shared/b", age=2),
            make_object("//tmp/root/other/deep/c", age=3),
        ], limit=2)
        self.assertEqual(result, [("//tmp/root/other/deep/c", [RemovalReason.NODE_COUNT])])

    def test_owner_limit_counts_only_that_owners_tables(self):
        result = self.collect([
            make_object("//tmp/root/shared/a"),
            make_object("//tmp/root/other/deep/b", age=2),
            make_object("//tmp/root/shared/c", age=3, owner="bob"),
        ], owner_limit=1)
        self.assertEqual(result, [("//tmp/root/other/deep/b", [RemovalReason.OWNER_NODE_COUNT])])

    def test_protected_table_uses_one_node(self):
        result = self.collect([
            make_object("//tmp/root/new"),
            make_object("//tmp/root/middle", age=2),
            make_object("//tmp/root/old/deep/table", age=3, protected=True),
        ], limit=2)
        self.assertEqual(result, [("//tmp/root/middle", [RemovalReason.NODE_COUNT])])
