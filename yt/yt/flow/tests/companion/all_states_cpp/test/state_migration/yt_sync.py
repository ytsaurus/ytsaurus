from yt.yt.flow.library.python.integration_test_base.yt_sync_preset import (
    run_yt_sync as run_yt_sync_preset,
)


def run_yt_sync(
    cluster: str,
    folder: str,
    streams: dict,
    *,
    tablet_cell_bundle: str,
    primary_medium: str,
) -> None:
    """Create the migration pipeline, its queues and the input queue consumer."""
    queue_columns = [
        {"name": "$timestamp", "type": "uint64"},
        {"name": "$cumulative_data_weight", "type": "int64"},
    ]
    run_yt_sync_preset(
        cluster,
        folder,
        tablet_cell_bundle=tablet_cell_bundle,
        primary_medium=primary_medium,
        add_input_queue_and_consumer=True,
        input_queue_schema=[*streams["input"]["schema"], *queue_columns],
        add_output_queue=True,
        output_queue_schema=[*streams["output"]["schema"], *queue_columns],
    )
