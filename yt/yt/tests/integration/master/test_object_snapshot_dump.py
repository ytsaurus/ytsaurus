from yt_env_setup import YTEnvSetup

from yt_commands import (
    authors, abort_transaction, add_member, create, create_user, get, make_ace,
    raises_yt_error, set, start_transaction,
)

from yt.yson import YsonEntity

import pytest


class TestObjectSnapshotDump(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 0

    @authors("babenko")
    @pytest.mark.parametrize("node_type,value", [("int64_node", 42), ("string_node", "hello")])
    def test_node(self, node_type, value):
        create(node_type, "//tmp/node")
        set("//tmp/node", value)
        set("//tmp/node/@marker", {"nested": [1, "two"]})

        dump = get("//tmp/node/@snapshot_dump")
        assert dump["Value_"] == value
        parent_id = get("//tmp/@id")
        assert dump["Parent_"] == f"{parent_id}:0-0-0-0"
        assert dump["Account_"] == get("//sys/accounts/tmp/@id")
        assert dump["LockingState_"] == YsonEntity()
        assert dump["Attributes_"]["Attributes_"]["marker"] == {"nested": [1, "two"]}
        assert "RefCounter_" in dump

    @authors("babenko")
    def test_table(self):
        create("table", "//tmp/table")

        dump = get("//tmp/table/@snapshot_dump")
        assert get("//tmp/table/@chunk_list_id") in dump["ChunkLists_"].values()
        assert "DynamicTableAttributes_" in dump
        assert "RefCounter_" in dump

    @authors("babenko")
    def test_transaction(self):
        parent = start_transaction()
        child = start_transaction(tx=parent, attributes={"title": "child"})
        try:
            parent_dump = get(f"#{parent}/@snapshot_dump")
            assert parent_dump["Parent_"] == YsonEntity()

            child_dump = get(f"#{child}/@snapshot_dump")
            assert child_dump["Parent_"] == parent
            assert child_dump["Title_"] == "child"
            assert "RefCounter_" in child_dump["Base"]
        finally:
            abort_transaction(parent)

    @authors("babenko")
    def test_versioned_references(self):
        node_id = create("int64_node", "//tmp/branched")
        tx = start_transaction()
        try:
            set("//tmp/branched", 42, tx=tx)

            dump = get(f"#{tx}/@snapshot_dump")
            assert f"{node_id}:{tx}" in dump["BranchedNodes_"]["Nodes_"]
            assert get("//tmp/branched/@snapshot_dump")["Value_"] == 0
            assert get("//tmp/branched/@snapshot_dump", tx=tx)["Value_"] == 42
        finally:
            abort_transaction(tx)

    @authors("babenko")
    def test_access(self):
        set("//tmp/node", 42)
        create_user("u")
        set("//tmp/node/@acl", [make_ace("allow", "u", ["read", "write", "administer"])])
        assert get("//tmp/node", authenticated_user="u") == 42

        assert "snapshot_dump" in get("//tmp/node/@opaque_attribute_keys")
        assert get("//tmp/node/@", authenticated_user="u")["snapshot_dump"] == YsonEntity()
        with raises_yt_error("only superusers can access"):
            get("//tmp/node/@snapshot_dump", authenticated_user="u")
        with raises_yt_error("only superusers can access"):
            get("//tmp/node/@", attributes=["snapshot_dump"], authenticated_user="u")

        add_member("u", "superusers")
        assert get("//tmp/node/@snapshot_dump", authenticated_user="u")["Value_"] == 42
