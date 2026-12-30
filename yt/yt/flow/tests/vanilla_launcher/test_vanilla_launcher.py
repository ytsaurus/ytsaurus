from yt.common import wait
from yt.recipe.basic.lib import get_yt_clusters

import pytest
import yatest.common

from contextlib import ExitStack


@pytest.mark.authors(["artemmashin"])
def test_operation_follows_user_transaction() -> None:
    cluster = get_yt_clusters().primary_cluster
    client = cluster.get_yt_client()
    transaction = client.Transaction(timeout=60000, ping=True)
    with ExitStack() as cleanup:
        cleanup.callback(transaction.abort)

        result = yatest.common.execute(
            [
                yatest.common.binary_path("yt/yt/flow/tests/vanilla_launcher/launcher/launcher"),
                "--cluster", cluster.get_proxy_address(),
                "--transaction-id", transaction.transaction_id,
            ],
            timeout=120,
        )
        operation_id = result.std_out.decode().strip()
        cleanup.callback(client.abort_operation, operation_id)

        wait(
            lambda: "brief_spec" in client.get_operation(operation_id, attributes=["brief_spec"]),
            timeout=120,
        )

        brief_spec = client.get_operation(operation_id, attributes=["brief_spec"])["brief_spec"]
        assert brief_spec["user_transaction_id"] == transaction.transaction_id

        wait(
            lambda: client.get_operation(operation_id, attributes=["state"])["state"] == "running",
            timeout=120,
        )

        transaction.abort()

        wait(
            lambda: client.get_operation(operation_id, attributes=["state"])["state"] == "aborted",
            timeout=120,
        )
