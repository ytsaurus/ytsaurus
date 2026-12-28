"""Export the Ground tables used by the Sequoia reconstructor."""

from contextlib import ExitStack
from copy import deepcopy
import logging
import time
import uuid

import yt.wrapper as yt

from .app import SequoiaTool
from .utils import create_operation_client, log_dry_run, wait_for_operation


logger = logging.getLogger(__name__)

BACKUP_ROOT = "//sys/admin/snapshots/sequoia"
_FLUSH_TIMEOUT_SECONDS = 25 * 60
_FLUSH_POLL_PERIOD_SECONDS = 30

# Physical outputs of the Sequoia reconstructor.
RECONSTRUCTION_TABLES = (
    "acls",
    "child_forks",
    "child_nodes",
    "dependent_transactions",
    "node_forks",
    "node_id_to_path",
    "node_snapshots",
    "path_forks",
    "path_to_node_id",
    "transaction_descendants",
    "transaction_replicas",
    "transactions",
)


def _pin_unmounted_tables(client: yt.YtClient, source_root: str) -> dict[str, str]:
    sources = {}
    for name in RECONSTRUCTION_TABLES:
        path = yt.ypath_join(source_root, name)
        attributes = client.get(path + "/@", attributes=["id", "tablet_state"])
        state = attributes["tablet_state"]
        if state != "unmounted":
            raise ValueError(f"Expected {path} to be unmounted, got {state}")

        source = f"#{attributes['id']}"
        client.lock(source, mode="snapshot")
        # The unflushed timestamp comes from the master that owns the chunks.
        # Require its reply before announcing that the source can be remounted.
        client.get(source + "/@unflushed_timestamp")
        sources[name] = source
    return sources


def _pin_mounted_tables(client: yt.YtClient, source_root: str, timestamp: int) -> dict[str, str]:
    pending = {name: yt.ypath_join(source_root, name) for name in RECONSTRUCTION_TABLES}
    sources = {}
    deadline = time.monotonic() + _FLUSH_TIMEOUT_SECONDS
    logger.info("Waiting for Ground tables to flush through %s", timestamp)
    while pending:
        for name, path in list(pending.items()):
            if client.get(path + "/@unflushed_timestamp") <= timestamp:
                continue

            # Pin each table as it flushes. Merge checks the timestamp against the locked input.
            lock = client.lock(path, mode="snapshot")
            sources[name] = f"#{lock['node_id']}"
            del pending[name]

        if pending:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Ground tables did not flush through {timestamp}: {', '.join(pending)}")
            time.sleep(min(remaining, _FLUSH_POLL_PERIOD_SECONDS))
    return sources


def _start_static_table_export(
    client: yt.YtClient,
    source: str,
    destination: str,
    timestamp: int | None = None,
) -> yt.Operation:
    """Start a Merge from a locked node whose chunks cover the requested timestamp."""
    source_schema = client.get(source + "/@schema")
    schema = deepcopy(source_schema)
    # Keep stored key values, including hashes, exactly as read from Ground.
    for column in schema:
        if "expression" in column:
            del column["expression"]
            column.pop("materialized", None)
    client.create("table", destination, attributes={
        "schema": schema,
        "source_schema": source_schema,
    })
    input_path = yt.TablePath(source)
    if timestamp is not None:
        input_path.attributes["timestamp"] = timestamp
    return client.run_merge(
        input_path,
        destination,
        mode="ordered",
        sync=False,
        spec={
            "enable_dynamic_store_read": False,
            "schema_inference_mode": "from_output",
        },
    )


def backup_ground(
    app: SequoiaTool,
    ground_reign: int | None,
    destination: str | None = None,
    capture: dict | None = None,
    expiration_time: str | None = None,
) -> str:
    """Publish sorted static Ground tables, optionally as of a paired cutoff."""
    source_root = (
        app.config_provider.get_ground_config().sequoia_root_cypress_path
    )
    if destination is None:
        destination = yt.ypath_join(BACKUP_ROOT, str(uuid.uuid4()))

    if app.options.dry_run:
        log_dry_run(
            f"Would export {', '.join(RECONSTRUCTION_TABLES)} "
            f"from {source_root} to sorted static tables in {destination}",
            logger,
        )
        return destination

    attributes = {"ground_reign": ground_reign, "source_root": source_root}
    if expiration_time is not None:
        attributes["expiration_time"] = expiration_time
    timestamp = None
    if capture is not None:
        timestamp = capture["ground_timestamp"]
        attributes["capture"] = capture

    client = app.ground_client
    with client.Transaction():
        client.create("map_node", destination, recursive=True, attributes=attributes)
        if capture is None:
            sources = _pin_unmounted_tables(client, source_root)
            logger.info("All snapshot locks are acquired. Tables can now be remounted.")
        else:
            sources = _pin_mounted_tables(client, source_root, timestamp)

        with ExitStack() as exports:
            for name, source in sources.items():
                operation = _start_static_table_export(
                    create_operation_client(client), source,
                    yt.ypath_join(destination, name), timestamp,
                )
                exports.enter_context(wait_for_operation(operation))
    return destination
