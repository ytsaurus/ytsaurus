"""Compare the reconstructed Sequoia tables on main with a static Ground backup."""

from contextlib import ExitStack
import logging
import uuid

import yt.wrapper as yt
import yt.yson as yson

from .app import SequoiaTool
from .backup import RECONSTRUCTION_TABLES
from .utils import create_operation_client, log_dry_run, wait_for_operation


logger = logging.getLogger(__name__)

_DIFFERENCE_SCHEMA = [
    {"name": "key", "type": "any"},
    {"name": "kind", "type": "string"},
    {"name": "expected", "type": "any"},
    {"name": "actual", "type": "any"},
    {"name": "expected_count", "type": "int64"},
    {"name": "actual_count", "type": "int64"},
]

QUEUE_TABLES = ("acls", "node_id_to_path", "path_to_node_id")

COMPARISONS_ROOT = "//sys/admin/snapshots/sequoia_comparisons"


def _canonical(row):
    if row is None:
        return None

    # Table readers can omit null columns. Binary YSON preserves scalar types
    # and list order.
    null = yson.YsonEntity()
    values = {name: value for name, value in row.items() if value != null}
    return yson.dumps(
        values, yson_format="binary", encoding=None, sort_keys=True
    )


@yt.with_context
def _compare_rows(key, rows, context):
    inputs = [None, None, None]
    counts = [0, 0, 0]
    for row in rows:
        index = context.table_index
        inputs[index] = row
        counts[index] += 1

    if max(counts) > 1:
        yield {
            b"key": dict(key),
            b"kind": b"duplicate",
            b"expected_count": counts[0],
            b"actual_count": max(counts[1], counts[2]),
        }
        return

    expected, actual, delta = inputs
    if delta is not None:
        actual = dict(delta)
        if actual.pop(b"action") == b"delete":
            actual = None

    if _canonical(expected) == _canonical(actual):
        return
    if actual is None:
        kind = b"missing"
    elif expected is None:
        kind = b"extra"
    else:
        kind = b"changed"

    yield {
        b"key": dict(key),
        b"kind": kind,
        b"expected": expected,
        b"actual": actual,
    }


def compare_tables(
    app: SequoiaTool,
    backup_root: str,
    reconstructed_root: str,
    output_root: str,
    pool: str | None,
    apply_queue_deltas: bool,
) -> dict[str, int]:
    """Write the Ground tables, differences and summary into an existing directory."""
    client = app.remote_client
    ground_dir = yt.ypath_join(output_root, "ground")
    differences_dir = yt.ypath_join(output_root, "differences")
    client.create("map_node", ground_dir)
    client.create("map_node", differences_dir)
    client.set(output_root + "/@apply_queue_deltas", apply_queue_deltas)

    ground_cluster = app.config_provider.get_ground_config().cluster
    spec = {"pool": pool} if pool else {}
    reduce_inputs = {}
    with ExitStack() as copies:
        for name in RECONSTRUCTION_TABLES:
            logger.info("Copying %s from Ground", name)
            source = yt.ypath_join(backup_root, name)
            expected = yt.ypath_join(reconstructed_root, name)
            actual = yt.ypath_join(ground_dir, name)
            table_client = create_operation_client(client)
            copy = table_client.run_remote_copy(
                source, actual,
                cluster_name=ground_cluster,
                spec=spec,
                sync=False,
            )
            copies.enter_context(wait_for_operation(copy))
            reduce_inputs[name] = (table_client, expected, actual)

    with ExitStack() as reductions:
        for name, (table_client, expected, actual) in reduce_inputs.items():
            logger.info("Comparing %s", name)
            differences = yt.ypath_join(differences_dir, name)
            inputs = [expected, actual]
            if apply_queue_deltas and name in QUEUE_TABLES:
                inputs.append(expected + "_delta")
            client.create(
                "table", differences, attributes={"schema": _DIFFERENCE_SCHEMA}
            )
            operation = table_client.run_reduce(
                _compare_rows, inputs, differences,
                reduce_by=client.get(actual + "/@sorted_by"),
                enable_key_guarantee=True,
                format=yt.YsonFormat(encoding=None),
                spec={**spec, "reducer": {"enable_input_table_index": True}},
                sync=False,
            )
            reductions.enter_context(wait_for_operation(operation))

    counts = {
        name: client.get(yt.ypath_join(differences_dir, name) + "/@row_count")
        for name in RECONSTRUCTION_TABLES
    }
    client.set(output_root + "/@summary", counts)
    return counts


def compare_ground(
    app: SequoiaTool,
    backup_root: str,
    reconstructed_root: str,
    output_root: str | None,
    pool: str | None,
    apply_queue_deltas: bool = False,
) -> dict[str, int]:
    if output_root is None:
        output_root = yt.ypath_join(COMPARISONS_ROOT, str(uuid.uuid4()))

    logger.info("Comparison output: %s", output_root)

    if app.options.dry_run:
        overlay = "apply pending queue updates and " if apply_queue_deltas else ""
        log_dry_run(
            f"Would copy {backup_root} to {output_root}, then "
            f"{overlay}compare it with {reconstructed_root}",
            logger,
        )
        return {}

    app.remote_client.create("map_node", output_root, recursive=True)
    return compare_tables(app, backup_root, reconstructed_root, output_root, pool, apply_queue_deltas)
