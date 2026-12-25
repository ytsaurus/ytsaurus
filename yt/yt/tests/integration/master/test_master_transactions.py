from yt_env_setup import YTEnvSetup, skip_if_rpc_driver_backend, Restarter, NODES_SERVICE, with_portals_dir

from yt_sequoia_helpers import (
    not_implemented_for_mirrored_tx)

from yt_commands import (
    authors, wait, create, ls, get, set, copy, remove, exists, create_user,
    create_group, add_member, remove_member, start_transaction, abort_transaction,
    commit_transaction, ping_transaction, lock, write_file, write_table,
    get_transactions, get_topmost_transactions, gc_collect, get_driver,
    raises_yt_error, generate_uuid, link, make_ace, multicell_sleep, cell_tag_from_id,
    get_active_primary_master_leader_address, get_active_secondary_master_leader_address)

from yt_helpers import profiler_factory
from yt_sequoia_helpers import select_cypress_transaction_replicas

from yt.environment.helpers import assert_items_equal
from yt.common import datetime_to_string, YtError

import pytest
from flaky import flaky

import builtins
from datetime import datetime, timedelta, timezone
from time import sleep

import re

##################################################################


# NB: CheckInvariants() complexity is at least O(|Cypress nodes|) which is too
# slow in this case.
class TestMasterTransactionsWithoutInvariantChecking(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 3
    NUM_NODES = 0

    DELTA_MASTER_CONFIG = {
        "hydra_manager": {
            "invariants_check_probability": None,
        }
    }

    @authors("kvk1920")
    def test_abort_square(self):
        set("//sys/accounts/tmp/@resource_limits/node_count", 10000000)
        create("map_node", "//tmp/tree1")
        subtree = {str(i): {} for i in range(10000)}
        for i in range(20):
            set(f"//tmp/tree1/{i}", subtree, force=True)
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)
        with raises_yt_error("Cannot create .* lock for node .* since transaction .* and its descendants already have .* locks associated with them"):
            copy("//tmp/tree1", "//tmp/tree2", tx=tx2)
        abort_transaction(tx1)
        gc_collect()
        assert not exists(f"#{tx1}")


##################################################################


class TestMasterTransactionTypeValidation(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 3
    NUM_NODES = 0

    @authors("h0pless")
    @pytest.mark.parametrize("parent_is_cypress", [False, True])
    @pytest.mark.parametrize("nested_parent", [False, True])
    def test_cross_type_transaction_nesting(self, parent_is_cypress, nested_parent):
        root_tx = start_transaction(start_cypress_transaction=parent_is_cypress)
        parent_tx = root_tx
        if nested_parent:
            parent_tx = start_transaction(tx=root_tx, start_cypress_transaction=parent_is_cypress)

        assert get(f"#{parent_tx}/@cypress_transaction") == parent_is_cypress

        if parent_is_cypress:
            message = "Cannot nest a system transaction under a non-system transaction"
        elif self.ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA:
            message = "System transactions cannot be parent for Cypress ones"
        else:
            message = "Cannot nest a non-system transaction under a system transaction"

        with raises_yt_error(message):
            start_transaction(tx=parent_tx, start_cypress_transaction=not parent_is_cypress)

        child_tx = start_transaction(tx=parent_tx, start_cypress_transaction=parent_is_cypress)
        assert get(f"#{child_tx}/@cypress_transaction") == parent_is_cypress
        assert get(f"#{child_tx}/@parent_id") == parent_tx


##################################################################


class TestMasterTransactionTypeValidationMirroredTx(TestMasterTransactionTypeValidation):
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    @authors("h0pless")
    @pytest.mark.parametrize("nested_prerequisite", [False, True])
    def test_system_transaction_as_cypress_prerequisite(self, nested_prerequisite):
        root_tx = start_transaction(start_cypress_transaction=False)
        prerequisite_tx = root_tx
        if nested_prerequisite:
            prerequisite_tx = start_transaction(tx=root_tx, start_cypress_transaction=False)

        with raises_yt_error("System transactions cannot be prerequisites for Cypress ones"):
            start_transaction(
                start_cypress_transaction=True,
                prerequisite_transaction_ids=[prerequisite_tx])


##################################################################


class TestMasterTransactions(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 3
    NUM_NODES = 3

    def transaction_expired(self, tx):
        cell_tag = cell_tag_from_id(tx)
        if cell_tag == 10:
            address = get_active_primary_master_leader_address(self)
            txs = get(f"//sys/primary_masters/{address}/orchid/transaction_finisher")
        else:
            address = get_active_secondary_master_leader_address(self, cell_tag)
            txs = get(f"//sys/secondary_masters/{cell_tag}/{address}/orchid/transaction_finisher")

        if tx in txs:
            return True

        gc_collect()
        return not exists(f"#{tx}")

    @authors("babenko", "gritukan")
    def test_simple1(self):
        tx = start_transaction()

        assert exists(f"//sys/transactions/{tx}")
        assert get(f"//sys/transactions/{tx}/@cypress_transaction")

        commit_transaction(tx)

        assert not exists(f"//sys/transactions/{tx}")

        # cannot commit committed transaction
        with raises_yt_error("No such transaction .*"):
            commit_transaction(tx)

    @authors("babenko")
    def test_simple2(self):
        tx = start_transaction()

        assert exists("//sys/transactions/" + tx)

        abort_transaction(tx)

        assert not exists("//sys/transactions/" + tx)

        # cannot commit aborted transaction
        with raises_yt_error("No such transaction .*"):
            commit_transaction(tx)

    @authors("panin", "ignat")
    def test_changes_inside_tx(self):
        set("//tmp/value", "42")

        tx = start_transaction()
        set("//tmp/value", "100", tx=tx)

        # check that changes are not seen outside of transaction
        assert get("//tmp/value", tx=tx) == "100"
        assert get("//tmp/value") == "42"

        commit_transaction(tx)
        # changes after commit are applied
        assert get("//tmp/value") == "100"

        tx = start_transaction()
        set("//tmp/value", "100500", tx=tx)
        abort_transaction(tx)

        # changes after abort are not applied
        assert get("//tmp/value") == "100"

        remove("//tmp/value")

    @authors("h0pless")
    def test_transaction_method_whitelist(self):
        set("//sys/@config/transaction_manager/alert_transaction_is_not_compatible_with_method", False)
        set("//sys/@config/transaction_manager/transaction_type_to_method_whitelist/transaction", [])
        tx = start_transaction()
        with raises_yt_error("Method \"Set\" is not supported for type"):
            set("//tmp/value", "100", tx=tx)

        remove("//sys/@config/transaction_manager/transaction_type_to_method_whitelist")
        set("//tmp/value", "100", tx=tx)
        commit_transaction(tx)

    @authors("panin", "ignat")
    def test_nested_tx1(self):
        set("//tmp/t1", 0)

        tx_outer = start_transaction()

        tx1 = start_transaction(tx=tx_outer)
        set("//tmp/t1", 1, tx=tx1)

        start_transaction(tx=tx_outer)

        assert get("//tmp/t1", tx=tx_outer) == 0

        commit_transaction(tx1)
        assert get("//tmp/t1", tx=tx_outer) == 1
        assert get("//tmp/t1") == 0

    @authors("babenko")
    def test_nested_tx2(self):
        set("//tmp/t", 0)
        set("//tmp/t1", 0)
        set("//tmp/t2", 0)

        tx_outer = start_transaction()
        set("//tmp/t", 1, tx=tx_outer)

        tx1 = start_transaction(tx=tx_outer)
        set("//tmp/t1", 1, tx=tx1)

        tx2 = start_transaction(tx=tx_outer)
        set("//tmp/t2", 1, tx=tx2)

        commit_transaction(tx_outer)

        gc_collect()

        assert not exists("//sys/transactions/" + tx_outer)
        assert not exists("//sys/transactions/" + tx1)
        assert not exists("//sys/transactions/" + tx2)

        assert get("//tmp/t") == 1
        assert get("//tmp/t1") == 0
        assert get("//tmp/t2") == 0

    @authors("babenko")
    def test_nested_tx3(self):
        set("//tmp/t", 0)
        set("//tmp/t1", 0)
        set("//tmp/t2", 0)

        tx_outer = start_transaction()
        set("//tmp/t", 1, tx=tx_outer)

        tx1 = start_transaction(tx=tx_outer)
        set("//tmp/t1", 1, tx=tx1)

        tx2 = start_transaction(tx=tx_outer)
        set("//tmp/t2", 1, tx=tx2)

        abort_transaction(tx_outer)

        gc_collect()

        assert not exists("//sys/transactions/" + tx_outer)
        assert not exists("//sys/transactions/" + tx1)
        assert not exists("//sys/transactions/" + tx2)

        assert get("//tmp/t") == 0
        assert get("//tmp/t1") == 0
        assert get("//tmp/t2") == 0

    @authors("kvk1920")
    def test_timeout(self):
        tx1 = start_transaction(timeout=2000)
        tx2 = start_transaction(timeout=2000)

        # Check that transactions are still alive after 1 seconds.
        sleep(1.0)
        assert exists(f"//sys/transactions/{tx1}")
        assert exists(f"//sys/transactions/{tx2}")

        # Check that transactions are expired after 3 seconds
        sleep(3.0)
        assert not exists(f"//sys/transactions/{tx1}")
        assert not exists(f"//sys/transactions/{tx2}")

    @authors("kvk1920")
    def test_timeout_after_user_banned(self):
        create_user("u")
        tx = start_transaction(timeout=1000, authenticated_user="u")
        set("//sys/users/u/@banned", True)
        multicell_sleep()
        with raises_yt_error() as error:
            abort_transaction(tx, authenticated_user="u")
        assert "Access denied" in str(error) or "is banned on" in str(error)
        sleep(1.5)
        assert self.transaction_expired(tx)

    @authors("kvk1920")
    def test_deadline(self):
        deadline = datetime_to_string(datetime.utcnow() + timedelta(seconds=2))
        tx1 = start_transaction(timeout=10000, deadline=deadline)
        tx2 = start_transaction(tx=tx1, timeout=10000, deadline=deadline)

        # Check that transactions are still alive after 1 seconds.
        sleep(1.0)
        assert exists(f"//sys/transactions/{tx1}")
        assert exists(f"//sys/transactions/{tx2}")

        # Check that transactions are expired after 3 seconds.
        sleep(3.0)
        assert self.transaction_expired(tx1)
        assert self.transaction_expired(tx2)

    @authors("levysotsky")
    @flaky(max_runs=5)
    def test_set_timeout(self):
        tx = start_transaction(timeout=5 * 1000)
        set("//sys/transactions/{}/@timeout".format(tx), 10 * 1000)
        assert get("//sys/transactions/{}/@timeout".format(tx)) == 10 * 1000

        ping_transaction(tx)

        # check that transaction is still alive after 3 seconds
        sleep(3.0)
        assert exists("//sys/transactions/{}".format(tx))

        # check that transaction is expired after 8 seconds
        sleep(8.0)
        assert self.transaction_expired(tx)

    @authors("ignat")
    @flaky(max_runs=5)
    def test_ping(self):
        tx = start_transaction(timeout=3000)

        sleep(1)
        assert exists("//sys/transactions/" + tx)
        ping_transaction(tx)

        sleep(2)
        assert exists("//sys/transactions/" + tx)

    @authors("ignat", "panin")
    @flaky(max_runs=5)
    def test_expire_outer(self):
        tx_outer = start_transaction(timeout=3000)
        tx_inner = start_transaction(tx=tx_outer)

        sleep(1)
        assert exists("//sys/transactions/" + tx_inner)
        assert exists("//sys/transactions/" + tx_outer)
        ping_transaction(tx_inner)

        sleep(3.5)
        # check that outer tx expired (and therefore inner was aborted)
        assert self.transaction_expired(tx_inner)
        assert self.transaction_expired(tx_outer)

    @authors("ignat", "panin")
    @flaky(max_runs=5)
    def test_ping_ancestors(self):
        tx_outer = start_transaction(timeout=3000)
        tx_inner = start_transaction(tx=tx_outer)

        sleep(1)
        assert exists("//sys/transactions/" + tx_inner)
        assert exists("//sys/transactions/" + tx_outer)
        ping_transaction(tx_inner, ping_ancestor_txs=True)

        sleep(2)
        # check that all tx are still alive
        assert exists("//sys/transactions/" + tx_inner)
        assert exists("//sys/transactions/" + tx_outer)

    @authors("babenko")
    @with_portals_dir
    def test_tx_multicell_attrs(self):
        tx = start_transaction(timeout=60000)
        tx_cell_tag = str(get("#" + tx + "/@native_cell_tag"))
        cell_tags = [tx_cell_tag]

        sharded_tx = self.NUM_SECONDARY_MASTER_CELLS > 2

        if sharded_tx:
            create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 13})

            # Populate resolve cache so that passing through the portal doesn't affect tx replication.
            set("//portals/p/@some_attr", "some_value")

            portal_exit_id = get("//portals/p/@id")
            table_id = create("table", "//portals/p/t", tx=tx)  # replicate tx to cell 3
            if "13" not in cell_tags:
                cell_tags.append("13")

        def check(r):
            assert_items_equal(list(r.keys()), cell_tags)
            for (k, v) in r.items():
                assert v == []

        check(get("#" + tx + "/@staged_object_ids"))
        check(get("#" + tx + "/@imported_object_ids"))
        check(get("#" + tx + "/@exported_objects"))
        assert get("#" + tx + "/@imported_object_count") == 0
        assert get("#" + tx + "/@exported_object_count") == 0

        if sharded_tx:
            branched_node_ids = get("#" + tx + "/@branched_node_ids")
            assert len(branched_node_ids) == 2
            assert_items_equal(branched_node_ids["13"], [table_id, portal_exit_id])
            assert branched_node_ids[tx_cell_tag] == []

            locked_node_ids = get("#" + tx + "/@locked_node_ids")
            assert len(locked_node_ids) == 2
            assert_items_equal(locked_node_ids["13"], [table_id, portal_exit_id])
            assert locked_node_ids[tx_cell_tag] == []

            assert len(get("#" + tx + "/@lock_ids/13")) == 2

    @authors("babenko")
    def test_transaction_maps(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)
        tx3 = start_transaction(tx=tx1)

        txs = get_transactions()
        assert tx1 in txs
        assert tx2 in txs
        assert tx3 in txs
        topmost_txs = get_topmost_transactions()
        assert tx1 in topmost_txs
        assert not (tx2 in topmost_txs)
        assert not (tx3 in topmost_txs)

        abort_transaction(tx2)
        txs = get_transactions()
        assert tx1 in txs
        assert not (tx2 in txs)
        assert tx3 in txs
        topmost_txs = get_topmost_transactions()
        assert tx1 in topmost_txs
        assert not (tx2 in topmost_txs)
        assert not (tx3 in topmost_txs)

        abort_transaction(tx1)
        txs = get_transactions()
        assert not (tx1 in txs)
        assert not (tx2 in txs)
        assert not (tx3 in txs)
        topmost_txs = get_topmost_transactions()
        assert not (tx1 in topmost_txs)
        assert not (tx2 in topmost_txs)
        assert not (tx3 in topmost_txs)

    @authors("babenko", "ignat")
    def test_revision1(self):
        set("//tmp/a", "b")
        r1 = get("//tmp/a/@revision")

        set("//tmp/a2", "b2")
        r2 = get("//tmp/a/@revision")
        assert r2 == r1

    @authors("babenko", "ignat")
    def test_revision2(self):
        r1 = get("//tmp/@revision")

        set("//tmp/a", "b")
        r2 = get("//tmp/@revision")
        assert r2 > r1

    @authors("babenko", "ignat")
    def test_revision3(self):
        set("//tmp/a", "b")
        r1 = get("//tmp/a/@revision")

        tx = start_transaction()

        set("//tmp/a", "c", tx=tx)
        r2 = get("//tmp/a/@revision")
        r3 = get("//tmp/a/@revision", tx=tx)
        assert r2 == r1
        assert r3 > r1

        commit_transaction(tx)
        r4 = get("//tmp/a/@revision")
        assert r4 > r1
        assert r4 > r3

    @authors("babenko", "ignat")
    def test_abort_snapshot_lock(self):
        create("file", "//tmp/file")
        write_file("//tmp/file", b"some_data")

        tx = start_transaction()

        lock("//tmp/file", mode="snapshot", tx=tx)
        remove("//tmp/file")
        abort_transaction(tx)

    @authors("kvk1920")
    def test_commit_snapshot_lock(self):
        create("file", "//tmp/file")
        write_file("//tmp/file", b"some_data")

        tx = start_transaction()

        lock("//tmp/file", mode="snapshot", tx=tx)

        remove("//tmp/file")
        commit_transaction(tx)

    @authors("babenko")
    def test_title(self):
        tx = start_transaction(attributes={"title": "My title"})
        assert get("#{0}/@title".format(tx)) == "My title"

    @authors("babenko")
    def test_custom_attr(self):
        tx = start_transaction(attributes={"myattr": "myvalue"})
        assert get("#{0}/@myattr".format(tx)) == "myvalue"

    @authors("babenko")
    def test_update_attr(self):
        tx = start_transaction()
        set("#{0}/@myattr".format(tx), "myvalue")
        assert get("#{0}/@myattr".format(tx)) == "myvalue"

    @authors("babenko")
    def test_owner(self):
        create_user("u")
        tx = start_transaction(authenticated_user="u")
        assert get("#{0}/@owner".format(tx)) == "u"

    @authors("faucct")
    @not_implemented_for_mirrored_tx
    def test_not_owner(self):
        create_user("u")
        tx = start_transaction(attributes={"acl": [{
            "action": "deny",
            "subjects": ["u"],
            "permissions": ["write"],
            "inheritance_mode": "object_and_descendants",
        }]})
        create("map_node", "//tmp/wut", tx=tx)
        with raises_yt_error("Access denied"):
            abort_transaction(tx, authenticated_user="u")
        with raises_yt_error("Access denied"):
            commit_transaction(tx, authenticated_user="u")
        commit_transaction(tx)

    @authors("ignat")
    def test_prerequisite_transactions(self):
        tx_a = start_transaction()
        tx_b = start_transaction(prerequisite_transaction_ids=[tx_a])

        assert exists("//sys/transactions/" + tx_a)
        assert exists("//sys/transactions/" + tx_b)

        assert get("//sys/transactions/{}/@prerequisite_transaction_ids".format(tx_b)) == [tx_a]
        assert get("//sys/transactions/{}/@dependent_transaction_ids".format(tx_a)) == [tx_b]

        ping_transaction(tx_a)
        ping_transaction(tx_b)

        abort_transaction(tx_a)

        assert not exists("//sys/transactions/" + tx_a)
        assert not exists("//sys/transactions/" + tx_b)

    @authors("kvk1920")
    def test_prerequisite_transaction_expiration(self):
        tx_a = start_transaction(timeout=6000)
        start_time = datetime.now()
        tx_b = start_transaction()
        commit_transaction(tx_b, prerequisite_transaction_ids=[tx_a])

        # NB: if transaction commit is failed it's aborted. Mirrored
        # transactions are aborted asynchronously.
        if self.ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA:
            wait(lambda: not exists(f"#{tx_b}"))
        else:
            gc_collect()
            assert not exists(f"#{tx_b}")

        assert exists(f"#{tx_a}")
        elapsed_time = (datetime.now() - start_time).total_seconds()
        sleep(7 - elapsed_time)
        gc_collect()
        assert self.transaction_expired(tx_a)

    @authors("kvk1920")
    def test_prerequisite_check_failure_during_commit(self):
        tx = start_transaction()
        m = create("map_node", "//tmp/m", tx=tx)

        set("//sys/@config/transaction_manager/testing/prerequisite_check_failure_during_commit_of_transactions", [tx])

        # Sync with upstream to ensure testing config is applied on transaction
        # coordinator cell.
        get(f"#{tx}/@state")

        with raises_yt_error("Prerequisite check failed: this failure is requested manually via dynamic config"):
            commit_transaction(tx)

        if self.ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA:
            # Mirrored transaction commit failure is handled asynchronously.
            wait(lambda: not exists(f"#{tx}"))

        gc_collect()

        assert not exists(f"#{tx}")
        assert not exists(f"#{m}")

    @authors("shakurov")
    def test_prerequisite_tx_read_requests(self):
        good_tx = start_transaction()
        bad_tx = "a-b-c-d"

        get("//tmp/@id", prerequisite_transaction_ids=[good_tx])
        ls("//tmp/@", prerequisite_transaction_ids=[good_tx])
        exists("//tmp/@id", prerequisite_transaction_ids=[good_tx])

        with raises_yt_error("Unknown transaction cell tag"):
            get("//tmp/@id", prerequisite_transaction_ids=[bad_tx])
        with raises_yt_error("Unknown transaction cell tag"):
            ls("//tmp/@", prerequisite_transaction_ids=[bad_tx])
        with raises_yt_error("Unknown transaction cell tag"):
            exists("//tmp/@id", prerequisite_transaction_ids=[bad_tx])

    @authors("shakurov")
    def test_prerequisite_tx_write_requests(self):
        good_tx = start_transaction()
        bad_tx = "a-b-c-d"

        create("table", "//tmp/t1", prerequisite_transaction_ids=[good_tx])
        set("//tmp/@some_attr", "some_value", prerequisite_transaction_ids=[good_tx])
        remove("//tmp/t1", prerequisite_transaction_ids=[good_tx])

        with raises_yt_error("Unknown transaction cell tag"):
            create("table", "//tmp/t2", prerequisite_transaction_ids=[bad_tx])
        with raises_yt_error("Unknown transaction cell tag"):
            set("//tmp/@some_attr", "some_value", prerequisite_transaction_ids=[bad_tx])
        create("table", "//tmp/t3")
        with raises_yt_error("Unknown transaction cell tag"):
            remove("//tmp/t3", prerequisite_transaction_ids=[bad_tx])

    @authors("shakurov")
    def test_prerequisite_transactions_on_commit(self):
        tx_a = start_transaction()
        tx_b = start_transaction()

        with raises_yt_error("Unknown transaction cell tag"):
            commit_transaction(tx_b, prerequisite_transaction_ids=["a-b-c-d"])

        # Failing to commit a transaction with prerequisites provokes its abort.
        wait(lambda: not exists("//sys/transactions/" + tx_b), iter=100)

        tx_c = start_transaction()
        commit_transaction(tx_c, prerequisite_transaction_ids=[tx_a])

    @authors("babenko")
    def test_very_deep_transactions_yt_9961(self):
        tx = None
        for _ in range(10):
            if tx is None:
                tx = start_transaction()
            else:
                tx = start_transaction(tx=tx)

        lock("//tmp", tx=tx)

        another_tx = start_transaction()
        with raises_yt_error("Cannot take \"exclusive\" lock"):
            lock("//tmp", tx=another_tx)

    @authors("babenko")
    def test_transaction_depth(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)
        tx3 = start_transaction(tx=tx2)
        assert get("#{0}/@depth".format(tx1)) == 0
        assert get("#{0}/@depth".format(tx2)) == 1
        assert get("#{0}/@depth".format(tx3)) == 2

    @authors("babenko")
    def test_transaction_depth_limit(self):
        set("//sys/@config/transaction_manager/max_transaction_depth", 5)
        tx = None
        for _ in range(6):
            if tx is None:
                tx = start_transaction()
            else:
                tx = start_transaction(tx=tx)
        with raises_yt_error("Transaction depth limit reached"):
            start_transaction(tx=tx)

    @authors("shakurov")
    def test_zero_tx_id(self):
        assert not exists("//sys/transactions/0-0-0-0")
        assert not exists("//sys/transactions/0-0-0-0/@")
        with raises_yt_error("No such child .*"):
            get("//sys/transactions/0-0-0-0")
        with raises_yt_error("No such child .*"):
            get("//sys/transactions/0-0-0-0/@")

        # Zero guid is often treated as a null transaction ID and thus
        # should be handled as a special case.
        assert not exists("#0-0-0-0")
        assert not exists("#0-0-0-0/@")
        with raises_yt_error(".* method is not supported"):
            get("#0-0-0-0")
        with raises_yt_error(".* method is not supported"):
            get("#0-0-0-0/@")

    @authors("shakurov")
    def test_bad_tx_id(self):
        assert not exists("//sys/transactions/a-b-c-d")
        assert not exists("//sys/transactions/a-b-c-d/@")
        with raises_yt_error("No such child .*"):
            get("//sys/transactions/a-b-c-d")
            get("//sys/transactions/a-b-c-d/@")

        # Unlike zero guid above, any random guid is not a valid transaction (or,
        # indeed, any object) ID, and it's not correct to check for its existence.
        with raises_yt_error("Unknown cell tag .*"):
            exists("#a-b-c-d")
        with raises_yt_error("Unknown cell tag .*"):
            exists("#a-b-c-d/@")
        with raises_yt_error("Unknown cell tag .*"):
            get("#a-b-c-d")
        with raises_yt_error("Unknown cell tag .*"):
            get("#a-b-c-d/@")

    @authors("kvk1920")
    # RPC driver doesn't support setting request's mutation ID.
    @skip_if_rpc_driver_backend
    def test_response_keeper(self):
        tx = start_transaction()
        mutation_id = generate_uuid()
        rsp1 = commit_transaction(tx, mutation_id=mutation_id)
        with raises_yt_error("Duplicate request is not marked as \"retry\""):
            commit_transaction(tx, mutation_id=mutation_id)
        rsp2 = commit_transaction(tx, mutation_id=mutation_id, retry=True)
        assert rsp1 == rsp2

    @authors("kvk1920")
    def test_start_tx_failure(self):
        set("//sys/@config/transaction_manager/transaction_finisher", {
            "retries": {
                "invocation_count": 2,
                "min_backoff": 50,
                "backoff_multiplier": 1.1,
            },
            "scan_period": 50,
        })
        with raises_yt_error("Builtin attribute .* cannot be set"):
            start_transaction(timeout=1000, attributes={"type": "tablet"})
        # Should not crash or alert.
        sleep(3.0)

    @authors("ivpiskarev")
    def test_transaction_owner_change(self):
        create_user("u")
        create_user("v")
        create_group("g")

        tx = start_transaction()
        set(f"#{tx}/@owner", "u", authenticated_user="u")
        set(f"#{tx}/@owner", "v", authenticated_user="v")
        set(f"#{tx}/@owner", "u", authenticated_user="root")
        with raises_yt_error("it is not a user"):
            set(f"#{tx}/@owner", "g", authenticated_user="root")
        commit_transaction(tx)

    @authors("ivpiskarev")
    def test_start_tx_from_nonexistent_user(self):
        with raises_yt_error("No such user"):
            start_transaction(authenticated_user="nonexistent_user")

    @authors("ivpiskarev")
    def test_active_transaction_count_limit(self):
        # To force all transactions to live on a single cell.
        parent_tx = start_transaction(authenticated_user="root", timeout=10**6)
        cell_tag = get(f"#{parent_tx}/@native_cell_tag")

        def start_tx(**kwargs):
            return start_transaction(tx=parent_tx, **kwargs)

        create_user("u")

        def set_and_wait(path, value, **kwargs):
            set(path, value, **kwargs)
            wait(lambda: get(path, driver=get_driver(cell_tag - 10)) == value)

        def check(user, limit, enforced=True):
            txs = [start_tx(authenticated_user=user) for _ in range(limit)]
            if enforced:
                for i in range(3):
                    with raises_yt_error("Active transaction count limit exceeded"):
                        start_tx(authenticated_user=user)
                    if limit > 0:
                        (commit_transaction, abort_transaction)[i % 2](txs.pop(0))
                        txs += [start_tx(authenticated_user=user)]
            else:
                txs += [start_tx(authenticated_user=user)]
            txs += [start_tx()]
            for i, tx in enumerate(txs):
                (commit_transaction, abort_transaction)[i % 2](tx)

        set_and_wait("//sys/@config/transaction_manager/active_transaction_count_limit", 2)
        check("u", 2, enforced=False)  # Limit is not enforced by default. At least for now.
        set_and_wait("//sys/@config/transaction_manager/enforce_active_transaction_count_limit", True)
        check("u", 2)
        for limit in [1, 2, 3]:
            set_and_wait("//sys/users/u/@active_transaction_count_alert_threshold_and_limit_override",
                         {"alert_threshold": 10, "limit": limit}, force=True)
            check("u", limit)
        remove("//sys/users/u/@active_transaction_count_alert_threshold_and_limit_override")
        wait(lambda: not exists("//sys/users/u/@active_transaction_count_alert_threshold_and_limit_override", driver=get_driver(cell_tag - 10)))
        check("u", 2)
        check("root", 2, enforced=False)
        set_and_wait("//sys/@config/transaction_manager/enforce_active_transaction_count_limit", False)
        check("u", 2, enforced=False)

        commit_transaction(parent_tx)

    @authors("ivpiskarev")
    def test_active_transaction_count_limits_configuration(self):
        create_user("u")
        attr = "active_transaction_count_alert_threshold_and_limit_override"

        set("//sys/@config/transaction_manager/active_transaction_count_alert_threshold", 5)
        set("//sys/@config/transaction_manager/active_transaction_count_limit", 10)
        assert get("//sys/@config/transaction_manager/active_transaction_count_alert_threshold") == 5
        assert get("//sys/@config/transaction_manager/active_transaction_count_limit") == 10

        set(f"//sys/users/u/@{attr}", {"alert_threshold": 5, "limit": 10})
        assert get(f"//sys/users/u/@{attr}") == {"alert_threshold": 5, "limit": 10}
        set(f"//sys/users/u/@{attr}/alert_threshold", 3)
        assert get(f"//sys/users/u/@{attr}/alert_threshold") == 3
        assert get(f"//sys/users/u/@{attr}") == {"alert_threshold": 3, "limit": 10}
        set(f"//sys/users/u/@{attr}/limit", 20)
        assert get(f"//sys/users/u/@{attr}/limit") == 20
        assert get(f"//sys/users/u/@{attr}") == {"alert_threshold": 3, "limit": 20}

        for value, force in [({"alert_threshold": 4, "limit": 5}, False), ({"alert_threshold": 8, "limit": 7}, True)]:
            set(f"//sys/users/u/@{attr}", value, force=force)
            for cell_tag in range(self.NUM_SECONDARY_MASTER_CELLS + 1):
                wait(lambda: get(f"//sys/users/u/@{attr}", driver=get_driver(cell_tag)) == value)

        with raises_yt_error("Use format"):
            set(f"//sys/users/u/@{attr}", {"alert_threshold": 5})
        with raises_yt_error("Use format"):
            set(f"//sys/users/u/@{attr}/meow", "meow")
        remove(f"//sys/users/u/@{attr}")
        with raises_yt_error("(no child|not found)"):
            get(f"//sys/users/u/@{attr}")
        with raises_yt_error("Use format"):
            set(f"//sys/users/u/@{attr}", {"alert_threshold": 5, "limit": 10, "woof": "woof"})
        for threshold, limit in [(5, 10**10), (10**10, 10**12)]:
            with raises_yt_error("Use format"):
                set(f"//sys/users/u/@{attr}", {"alert_threshold": threshold, "limit": limit})

        with raises_yt_error("misconfiguration"):
            set(f"//sys/users/u/@{attr}", {"alert_threshold": 10, "limit": 5})
        for threshold, limit in [(-1, 1), (1, -1), (-1, -1)]:
            with raises_yt_error("cannot be negative"):
                set(f"//sys/users/u/@{attr}", {"alert_threshold": threshold, "limit": limit}, force=True)
        set(f"//sys/users/u/@{attr}", {"alert_threshold": 5, "limit": 10})
        for it in ["alert_threshold", "limit"]:
            with raises_yt_error("cannot be negative"):
                set(f"//sys/users/u/@{attr}/{it}", -1, force=True)

        def has_alert(pattern):
            return any(bool(re.search(pattern, alert["message"], re.IGNORECASE)) for alert in get("//sys/@master_alerts"))

        set("//sys/@config/transaction_manager/active_transaction_count_limit", 5)
        set("//sys/@config/transaction_manager/active_transaction_count_alert_threshold", 10)
        wait(lambda: has_alert(r"alert_?threshold\w* is greater than \w*limit"))

    @authors("ivpiskarev")
    def test_active_transaction_count_metrics(self):
        # To force all transactions to live on a single cell.
        parent_tx = start_transaction(authenticated_user="root", timeout=10**6)
        cell_tag = get(f"#{parent_tx}/@native_cell_tag")

        def start_tx(**kwargs):
            return start_transaction(tx=parent_tx, **kwargs)

        create_user("u")
        user_id = get("//sys/users/u/@id")

        if cell_tag == 10:
            profiler = profiler_factory().at_primary_master(get_active_primary_master_leader_address(self))
        else:
            profiler = profiler_factory().at_secondary_master(cell_tag, ls(f"//sys/secondary_masters/{cell_tag}")[0])

        def check(count, tags):
            values = profiler.gauge("transaction_server/active_transaction_count", fixed_tags=tags).get_all()
            expected_values = [{"tags": tags, "value": float(count)}]
            return all(value in values for value in expected_values)

        tx1 = start_tx(authenticated_user="u")
        wait(lambda: check(1, {"user": "u", "user_id": user_id}))
        tx2 = start_tx(authenticated_user="u")
        wait(lambda: check(2, {"user": "u", "user_id": user_id}))
        commit_transaction(tx1)
        wait(lambda: check(1, {"user": "u", "user_id": user_id}))
        commit_transaction(tx2)
        # Not waiting for check(0, ...), because user's active_transaction_count is not reported when it is zero.

        for i, sweep_period in enumerate([50_000, None, 10, None]):
            if sweep_period is not None:
                set("//sys/@config/object_manager/gc_sweep_period", sweep_period)
            name = f"u_{i}"
            create_user(name)
            user_id = get(f"//sys/users/{name}/@id")
            txs = [start_tx(authenticated_user=name) for _ in range(3)]
            wait(lambda: check(len(txs), {"user": name, "user_id": user_id}))
            remove(f"//sys/users/{name}")
            while len(txs):
                wait(lambda: check(len(txs), {"user": "<unknown>", "user_id": user_id}))
                (commit_transaction, abort_transaction)[len(txs) % 2](txs.pop(0))

        commit_transaction(parent_tx)
        set("//sys/@config/object_manager/gc_sweep_period", 10)


class TestMasterTransactionsMulticell(TestMasterTransactions):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 3
    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["chunk_host", "cypress_node_host"]},
    }

    def _assert_native_content_revision_matches(self, path, tx="0-0-0-0"):
        content_revision = get(path + "/@content_revision", tx=tx)
        native_content_revision = get(path + "/@native_content_revision", tx=tx)
        assert content_revision == native_content_revision

    @authors("shakurov")
    @pytest.mark.parametrize("commit_order", [[1, 3, 2], [3, 1, 2], [3, 2, 1]])
    def test_native_content_revision(self, commit_order):
        create("table", "//tmp/t", attributes={"external_cell_tag": 12})
        self._assert_native_content_revision_matches("//tmp/t")

        write_table("//tmp/t", {"a": "b"})

        self._assert_native_content_revision_matches("//tmp/t")

        tx1 = start_transaction(timeout=120000)
        write_table("<append=%true>//tmp/t", {"a": "b"}, tx=tx1)
        self._assert_native_content_revision_matches("//tmp/t")
        self._assert_native_content_revision_matches("//tmp/t", tx1)

        tx2 = start_transaction(timeout=120000)
        write_table("<append=%true>//tmp/t", {"a": "b"}, tx=tx2)
        self._assert_native_content_revision_matches("//tmp/t")
        self._assert_native_content_revision_matches("//tmp/t", tx1)
        self._assert_native_content_revision_matches("//tmp/t", tx2)

        tx3 = start_transaction(tx=tx2, timeout=120000)
        write_table("<append=%true>//tmp/t", {"a": "b"}, tx=tx3)
        self._assert_native_content_revision_matches("//tmp/t")
        self._assert_native_content_revision_matches("//tmp/t", tx1)
        self._assert_native_content_revision_matches("//tmp/t", tx2)
        self._assert_native_content_revision_matches("//tmp/t", tx3)

        def pick_tx(n):
            return {1: tx1, 2: tx2, 3: tx3}[n]

        committed_txs = builtins.set()

        def assert_on_commit():
            for tx in [tx for tx in ["0-0-0-0", tx1, tx2, tx3] if tx not in committed_txs]:
                self._assert_native_content_revision_matches("//tmp/t", tx)

        for tx_num in commit_order:
            tx_to_commit = pick_tx(tx_num)
            commit_transaction(tx_to_commit)
            committed_txs.add(tx_to_commit)
            assert_on_commit()

    @authors("shakurov")
    @with_portals_dir
    def test_native_content_revision_copy(self):
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 13})

        create("table", "//tmp/t", attributes={"external_cell_tag": 12})
        self._assert_native_content_revision_matches("//tmp/t")

        copy("//tmp/t", "//tmp/t_copy")
        self._assert_native_content_revision_matches("//tmp/t_copy")
        copy("//tmp/t", "//portals/p/t_copy")
        self._assert_native_content_revision_matches("//portals/p/t_copy")

        tx = start_transaction()
        write_table("<append=%true>//tmp/t", {"a": "b"}, tx=tx)

        copy("//tmp/t", "//tmp/t_copy_tx", tx=tx)
        self._assert_native_content_revision_matches("//tmp/t_copy_tx", tx=tx)
        copy("//tmp/t", "//portals/p/t_copy_tx", tx=tx)
        self._assert_native_content_revision_matches("//portals/p/t_copy_tx", tx=tx)

        commit_transaction(tx)

        self._assert_native_content_revision_matches("//tmp/t_copy_tx")
        self._assert_native_content_revision_matches("//portals/p/t_copy_tx")


class TestMasterTransactionsShardedTx(TestMasterTransactionsMulticell):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 5
    NUM_TEST_PARTITIONS = 4
    ENABLE_TMP_PORTAL = True
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["cypress_node_host"]},
        "14": {"roles": ["transaction_coordinator"]},
        "15": {"roles": ["transaction_coordinator"]},
    }

    @authors("kvk1920")
    def test_transaction_permission_on_participant(self):
        create_user("cannot_abort_tx")
        tx = start_transaction(replicate_to_master_cell_tags=[11], authenticated_user="cannot_abort_tx")
        set(
            f"//sys/foreign_transactions/{tx}/@acl",
            [make_ace("deny", "cannot_abort_tx", "write")],
            driver=get_driver(1))
        abort_transaction(tx, authenticated_user="cannot_abort_tx")

    @authors("kvk1920")
    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_external_transaction_finish_order_order(self, finish_tx):
        table_id = create("table", "//tmp/t", attributes={"external_cell_tag": 12})
        topmost_tx = start_transaction()
        outer_tx = start_transaction(tx=topmost_tx)
        inner_tx = start_transaction(tx=outer_tx)
        lock("//tmp/t", mode="exclusive", tx=inner_tx)["lock_id"]
        outer_lock = lock("//tmp/t", mode="exclusive", tx=outer_tx, waitable=True)["lock_id"]
        finish_tx(outer_tx)

        if finish_tx is commit_transaction:
            assert get(f"#{outer_lock}/@state") == "acquired"
            assert outer_lock in get(f"#{topmost_tx}/@lock_ids").get("11", {})
            assert table_id in get(f"#{topmost_tx}/@locked_node_ids").get("11", {})
        else:
            gc_collect()
            assert not exists(f"#{outer_lock}")
            assert table_id not in get(f"#{topmost_tx}/@locked_node_ids").get("11", {})

    @authors("shakurov")
    def test_prerequisite_transactions_on_commit2(self):
        # Currently there's no way to force particular transaction
        # coordinator cell (which is by design, BTW). So this test
        # will sometimes succeed trivially. But it definitely must
        # NOT be flaky!
        for _ in range(4):
            tx_a = start_transaction()
            tx_b = start_transaction()
            commit_transaction(tx_a, prerequisite_transaction_ids=[tx_b])

    def _create_portal_to_cell(self, cell_tag):
        portal_path = "//portals/p{}".format(cell_tag)
        create("portal_entrance", portal_path, attributes={"exit_cell_tag": cell_tag})
        # Force the newly created portal to go into the resolve caches
        # (on the entrance side). This way, the following requests
        # (that may happen to be transactional) won't provoke tx
        # replication to the entrance cell.
        set(portal_path + "/@some_attr", "some_value")
        return portal_path

    def _replicate_tx_to_cell(self, tx, cell_tag, mode):
        portal_path = self._create_portal_to_cell(cell_tag)
        if mode == "r":
            get(portal_path + "/@id", tx=tx)
        elif mode == "w":
            create("table", portal_path + "/" + tx, tx=tx)
        elif mode == "rs":
            exists(portal_path + "/@qqq", prerequisite_transaction_ids=[tx])
        elif mode == "ws":
            create("table", portal_path + "/" + tx, prerequisite_transaction_ids=[tx])

    @authors("shakurov")
    @pytest.mark.parametrize("replication_mode", ["r", "w", "rs", "ws"])
    @with_portals_dir
    def test_lazy_tx_replication(self, replication_mode):
        tx = start_transaction()
        assert get("#" + tx + "/@replicated_to_cell_tags") == []

        self._replicate_tx_to_cell(tx, 13, replication_mode)
        assert get("#" + tx + "/@replicated_to_cell_tags") == [13]

    @authors("shakurov")
    @with_portals_dir
    def test_parent_tx_replication(self):
        tx1 = start_transaction()
        tx2 = start_transaction(tx=tx1)

        assert get("#" + tx1 + "/@replicated_to_cell_tags") == []

        self._replicate_tx_to_cell(tx2, 13, "r")

        # TODO(kvk1920): fix mirrored Cypress tx replication.
        wait(lambda: get("#" + tx1 + "/@replicated_to_cell_tags") == [13])

    @authors("shakurov")
    @pytest.mark.parametrize("replication_mode", ["r", "w"])
    @with_portals_dir
    def test_tx_and_multiple_prerequisite_replication(self, replication_mode):
        tx1 = start_transaction()
        tx2 = start_transaction()
        tx3 = start_transaction()

        assert get("#" + tx1 + "/@replicated_to_cell_tags") == []
        assert get("#" + tx2 + "/@replicated_to_cell_tags") == []
        assert get("#" + tx3 + "/@replicated_to_cell_tags") == []

        portal_path = self._create_portal_to_cell(13)
        if replication_mode == "r":
            get(portal_path + "/@id", tx=tx1, prerequisite_transaction_ids=[tx2, tx3])
        else:
            assert replication_mode == "w"
            create(
                "table",
                portal_path + "/t",
                tx=tx1,
                prerequisite_transaction_ids=[tx2, tx3],
            )

    @authors("shakurov")
    def test_cannot_start_tx_with_conflicting_parent_and_prerequisite(self):
        tx1 = start_transaction()
        tx2 = start_transaction()
        tx1_cell_tag = get("#" + tx1 + "/@native_cell_tag")
        tx2_cell_tag = get("#" + tx2 + "/@native_cell_tag")

        # Sometimes this test will succeed trivially. But it must never flap.
        if tx1_cell_tag != tx2_cell_tag:
            with raises_yt_error("Both parent and prerequisite transactions specified"):
                start_transaction(tx=tx1, prerequisite_transaction_ids=[tx2])

    @authors("shakurov")
    def test_cannot_start_tx_with_conflicting_prerequisites(self):
        tx1 = start_transaction()
        tx2 = start_transaction()
        tx1_cell_tag = get("#" + tx1 + "/@native_cell_tag")
        tx2_cell_tag = get("#" + tx2 + "/@native_cell_tag")

        # Sometimes this test will succeed trivially. But it must never flap.
        if tx1_cell_tag != tx2_cell_tag:
            with raises_yt_error("Multiple prerequisite transactions from different cells specified"):
                start_transaction(prerequisite_transaction_ids=[tx1, tx2])

    @authors("shakurov")
    def test_object_prerequisite_transactions(self):
        create_group("g")

        tx = start_transaction(timeout=60000)
        assert get("#" + tx + "/@replicated_to_cell_tags") == []

        add_member("root", "g", prerequisite_transaction_ids=[tx])

        assert "g" in get("//sys/users/root/@member_of")
        for cell_tag in range(self.NUM_SECONDARY_MASTER_CELLS + 1):
            assert "g" in get("//sys/users/root/@member_of", driver=get_driver(cell_tag))

        assert get("#" + tx + "/@replicated_to_cell_tags") == [10]

        remove_member("root", "g", prerequisite_transaction_ids=[tx])

        assert "g" not in get("//sys/users/root/@member_of")
        for cell_tag in range(self.NUM_SECONDARY_MASTER_CELLS + 1):
            assert "g" not in get("//sys/users/root/@member_of", driver=get_driver(cell_tag))

        assert get("#" + tx + "/@replicated_to_cell_tags") == [10]

    @authors("shakurov")
    @with_portals_dir
    def test_boomerang_mutation_portal_forwarding(self):
        create("portal_entrance", "//portals/p", attributes={"exit_cell_tag": 13})

        assert not get("//portals/p/@resolve_cached")

        tx = start_transaction()
        # Must succeed.
        create("map_node", "//portals/p/d", tx=tx)

    @authors("shakurov")
    def test_ex_transaction_coordinator_cell_role(self):
        tx = start_transaction()
        tx_cell_tag = get(f"#{tx}/@native_cell_tag")

        set(f"//sys/@config/multicell_manager/cell_descriptors/{tx_cell_tag}/roles",
            ["ex_transaction_coordinator"])

        create("table", "//tmp/qqq", tx=tx)
        assert exists("//tmp/qqq", tx=tx)

        commit_transaction(tx)

        assert exists("//tmp/qqq")

    @authors("h0pless")
    @with_portals_dir
    def test_foreign_transaction_map(self):
        with pytest.raises(YtError, match="Error parsing GUID"):
            get("//sys/foreign_transactions/1---4")

        tx = start_transaction()
        tx_cell_tag = get(f"#{tx}/@native_cell_tag")
        assert tx not in ls("//sys/foreign_transactions", driver=get_driver(3))
        assert tx not in ls("//sys/foreign_transactions", driver=get_driver(tx_cell_tag - 10))

        self._replicate_tx_to_cell(tx, 13, "r")
        wait(lambda: tx in ls("//sys/foreign_transactions", driver=get_driver(3)))

        commit_transaction(tx)
        wait(lambda: tx not in ls("//sys/foreign_transactions", driver=get_driver(3)))

    @authors("ivpiskarev")
    def test_active_transaction_count_limit_sharded_tx(self):
        cell_tags = [14, 15]

        def set_and_wait(path, value, **kwargs):
            set(path, value, **kwargs)
            for cell_tag in cell_tags:
                wait(lambda: get(path, driver=get_driver(cell_tag - 10)) == value)

        def gen_txs(cell_tags):
            txs = []
            txs_cell_tags = []
            while not all(tag in txs_cell_tags for tag in cell_tags):
                assert len(txs) <= 10
                txs += [start_transaction()]
                txs_cell_tags += [get(f"#{txs[-1]}/@native_cell_tag")]
            result = []
            for tag in cell_tags:
                ind = txs_cell_tags.index(tag)
                result += [txs.pop(ind)]
                txs_cell_tags.pop(ind)
            for tx in txs:
                abort_transaction(tx)
            return result

        def check(user, limit):
            parent_txs = gen_txs(cell_tags)
            txs = []
            for it in range(2):
                for i in range(limit):
                    txs += [start_transaction(tx=parent_txs[it], authenticated_user=user)]
                with raises_yt_error("Active transaction count limit exceeded"):
                    start_transaction(tx=parent_txs[it], authenticated_user=user)
            for i, tx in enumerate(txs):
                create("table", f"//tmp/t_{i}", tx=tx, authenticated_user=user)
            for tx in txs:
                commit_transaction(tx, authenticated_user=user)
            for tx in parent_txs:
                commit_transaction(tx)
            for i in range(len(txs)):
                remove(f"//tmp/t_{i}")

        create_user("u")

        set_and_wait("//sys/@config/transaction_manager/active_transaction_count_limit", 2)
        set_and_wait("//sys/@config/transaction_manager/enforce_active_transaction_count_limit", True)
        check("u", 2)
        for limit in [3, 2, 1]:
            set_and_wait("//sys/users/u/@active_transaction_count_alert_threshold_and_limit_override",
                         {"alert_threshold": 10, "limit": limit}, force=True)
            check("u", limit)
        remove("//sys/users/u/@active_transaction_count_alert_threshold_and_limit_override")
        for cell_tag in cell_tags:
            wait(lambda: not exists("//sys/users/u/@active_transaction_count_alert_threshold_and_limit_override", driver=get_driver(cell_tag - 10)))
        check("u", 2)


@authors("kvk1920")
class TestMasterTransactionsMirroredTx(TestMasterTransactionsShardedTx):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    NUM_TEST_PARTITIONS = 6

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "14": {"roles": ["transaction_coordinator"]},
        "15": {"roles": ["transaction_coordinator"]},
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "sequoia_manager": {
            "enable_ground_update_queues": True,
        },
    }

    @authors("kvk1920")
    def test_doomed_transactions_contention(self):
        deadline = datetime.now(timezone.utc) + timedelta(seconds=4)
        txs = []
        for _ in range(10):
            if txs:
                tx = start_transaction(tx=txs[-1], deadline=datetime_to_string(deadline))
            else:
                tx = start_transaction(deadline=datetime_to_string(deadline))
            txs.append(tx)

        wait(lambda: all(self.transaction_expired(tx) for tx in txs))

    @authors("kvk1920")
    def test_expiration_during_ground_unavailability(self):
        tx = start_transaction(timeout=10000)
        start_time = datetime.now()
        set("//sys/@config/transaction_manager/transaction_finisher/alert_on_too_many_retries", False)
        with Restarter(self.ground_envs[0], NODES_SERVICE):
            sleep(12 - (datetime.now() - start_time).total_seconds())
            assert exists(f"#{tx}")
        wait(lambda: not exists(f"#{tx}"))
        set("//sys/@config/transaction_manager/transaction_finisher/alert_on_too_many_retries", True)

    def _get_cell_id(self, cell_tag):
        def cell_tag_from_id(cell_id):
            return int(cell_id.split("-")[2], base=16) >> 16

        static_master_config = self.Env.configs["master"][0]
        for entry in [static_master_config["primary_master"]] + static_master_config["secondary_masters"]:
            if cell_tag_from_id(entry["cell_id"]) == cell_tag:
                return entry["cell_id"]
        assert False, f"No master cell with cell tag {cell_tag}"

    @authors("kvk1920")
    def test_transaction_finish_after_lease_revocation(self):
        set("//sys/@config/transaction_manager/testing/throw_on_lease_revocation", True)
        set("//sys/@config/transaction_manager/transaction_finisher/scan_period", 50)

        tx = start_transaction()
        set("//tmp/i", 123)
        set("//tmp/i", 321, tx=tx)

        # Issue leases.
        try:
            create("rootstock", "//rootstock")
            set("//rootstock/i", 123, prerequisite_transaction_ids=[tx])
        finally:
            remove("//rootstock", force=True)

        sequoia_node_host_cell_id = self._get_cell_id(13)
        assert sequoia_node_host_cell_id in get(f"#{tx}/@lease_cell_ids")

        with raises_yt_error("Testing error"):
            commit_transaction(tx)

        wait(lambda: not exists(f"#{tx}"))
        assert get("//tmp/i") == 321

    @authors("kvk1920")
    def test_commit_snapshot_lock_with_guqm_pause(self):
        create("file", "//tmp/file")
        write_file("//tmp/file", b"some_data")

        set("//sys/@config/ground_update_queue_manager/queues/sequoia", {"pause_flush": True})

        try:
            # TODO(shakurov): replace ignore_result with suppress_guqm_sync once it's implemented.
            link("//tmp/file", "//tmp/link", ignore_result=True)

            tx = start_transaction()

            lock("//tmp/file", mode="snapshot", tx=tx)
            lock("//tmp/link&", mode="snapshot", tx=tx)
            lock("//tmp", mode="snapshot", tx=tx)

            remove("//tmp/file")
            commit_transaction(tx)
        finally:
            set("//sys/@config/ground_update_queue_manager/queues/sequoia", {"pause_flush": False})


##################################################################


class TestMasterTransactionsRpcProxy(TestMasterTransactions):
    ENABLE_MULTIDAEMON = True
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True


##################################################################


class TestCypressTransactionExternalization(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    ENABLE_TMP_PORTAL = False
    NUM_MASTERS = 3

    NUM_SECONDARY_MASTER_CELLS = 2
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "transaction_coordinator"]},
        "12": {"roles": ["cypress_node_host", "chunk_host"]},
    }

    @authors("kvk1920")
    def test_replication_via_hive(self):
        create("portal_entrance", "//tmp/p", attributes={"exit_cell_tag": 11})

        # Create table on coordinator to force tx replication instead of
        # externalization.
        create("table", "//tmp/p/t", attributes={"external_cell_tag": 12})
        content = [{"key": "a", "value": 1}, {"key": "b", "value": 2}]
        write_table("//tmp/p/t", content)

        tx1 = start_transaction()
        lock("//tmp/p/t", mode="exclusive", tx=tx1)

        tx2 = start_transaction()
        lock_id = lock("//tmp/p/t", mode="exclusive", tx=tx2, waitable=True)["lock_id"]
        assert get(f"#{lock_id}/@state") == "pending"

        # Tx should be externalized instead of replication.
        assert 12 in get(f"#{tx1}/@externalized_to_cell_tags")
        assert not get(f"#{tx1}/@replicated_to_cell_tags")

        # This replcia shouldn't be in Sequoia table since it's materialized via
        # Hive instead of 2PC.
        if self.ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA:
            assert 12 not in select_cypress_transaction_replicas(tx1)

        abort_transaction(tx1)

        assert get(f"#{lock_id}/@state") == "acquired"

        # tx2 should be replicated via Hive.
        assert 12 in get(f"#{tx2}/@externalized_to_cell_tags")
        assert get(f"#{tx2}/@replicated_to_cell_tags") == []
        if self.ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA:
            assert 12 not in select_cypress_transaction_replicas(tx2)

        # Shouldn't crash.
        gc_collect()

    @authors("kvk1920")
    def test_transaction_resource_usage(self):
        create("portal_entrance", "//tmp/p11", attributes={"exit_cell_tag": 11})
        create("portal_entrance", "//tmp/p12", attributes={"exit_cell_tag": 12})

        tx = start_transaction()

        create("map_node", "//tmp/p12/m", tx=tx)

        # //tmp/p12 (branched) + //tmp/p12/m (created)
        assert get(f"#{tx}/@resource_usage")["tmp"]["node_count"] == 2
        assert get(f"#{tx}/@multicell_resource_usage")["12"]["tmp"]["node_count"] == 2

        create("table", "//tmp/p11/t", attributes={"external_cell_tag": 12}, tx=tx)

        # + created table on native cell 11 + created table on external cell 12
        assert get(f"#{tx}/@resource_usage")["tmp"]["node_count"] == 4
        assert get(f"#{tx}/@multicell_resource_usage")["11"]["tmp"]["node_count"] == 1
        assert get(f"#{tx}/@multicell_resource_usage")["12"]["tmp"]["node_count"] == 3

        commit_transaction(tx)

        gc_collect()

    @authors("kvk1920")
    def test_replication_and_externalization_conflict(self):
        create("portal_entrance", "//tmp/p11", attributes={"exit_cell_tag": 11})
        create("portal_entrance", "//tmp/p12", attributes={"exit_cell_tag": 12})

        create("table", "//tmp/p11/t", attributes={"external_cell_tag": 12})
        content = [{"key": "a", "value": 1}, {"key": "b", "value": 2}]
        write_table("//tmp/p11/t", content)

        create("map_node", "//tmp/p12/m")

        tx1 = start_transaction()
        lock("//tmp/p12/m", mode="exclusive", tx=tx1)
        lock("//tmp/p11/t", mode="exclusive", tx=tx1)

        tx2 = start_transaction()

        lock_id_m = lock("//tmp/p12/m", mode="exclusive", tx=tx2, waitable=True)["lock_id"]
        assert get(f"#{lock_id_m}/@state") == "pending"

        assert 12 not in get(f"#{tx2}/@externalized_to_cell_tags")

        lock_id_t = lock("//tmp/p11/t", mode="exclusive", tx=tx2, waitable=True)["lock_id"]
        assert get(f"#{lock_id_t}/@state") == "pending"

        if self.ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA:
            assert 12 in select_cypress_transaction_replicas(tx1)
        assert 12 in get(f"#{tx1}/@replicated_to_cell_tags")
        assert 12 in get(f"#{tx1}/@externalized_to_cell_tags")

        if self.ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA:
            assert 12 in select_cypress_transaction_replicas(tx2)
        assert 12 in get(f"#{tx2}/@replicated_to_cell_tags")
        assert 12 in get(f"#{tx2}/@externalized_to_cell_tags")

        abort_transaction(tx1)
        assert get(f"#{lock_id_t}/@state") == "acquired"
        assert get(f"#{lock_id_m}/@state") == "acquired"

        abort_transaction(tx2)

        # Shouldn't crash.
        gc_collect()


@authors("kvk1920")
class TestCypressTransactionExternalizationMirroredTx(TestCypressTransactionExternalization):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
