from yt.yt_sync.core.constants import QUEUE_META_COLUMNS
from yt.yt_sync.runner import StagesSpec, run_yt_sync_easy_mode


def make_queue(columns):
    return {
        "default": {
            "$merge_presets": ["builtin:table_preset"],
            "schema": [*columns, *QUEUE_META_COLUMNS],
            "clusters": {
                "_all_data_clusters": {
                    "attributes": {"tablet_count": 1, "commit_ordering": "strong"},
                },
            },
        },
    }


def run_yt_sync(cluster, folder):
    output_columns = [
        {"name": "id", "type": "int64"},
        {"name": "text", "type": "string"},
    ]
    stages_spec = StagesSpec(
        tables={
            "input_queue": make_queue([*output_columns, {"name": "traceparent", "type": "string"}]),
            "output_queue": make_queue(output_columns),
        },
        consumers={
            "consumer": {
                "default": {
                    "$merge_presets": ["builtin:consumer_preset"],
                    "in_stage_queues": {"input_queue": {"vital": True}},
                },
            },
        },
        pipelines={
            "pipeline": {
                "default": {
                    "$merge_presets": ["builtin:pipeline_preset"],
                    "monitoring_project": "",
                    "monitoring_cluster": "",
                },
            },
        },
        stages={
            "default": {},
            "test": {
                "folder": folder,
                "presets": {
                    "builtin:storage_preset": {"clusters": {cluster: {"attributes": {"primary_medium": "default"}}}},
                    "builtin:table_preset": {"clusters": {cluster: {"attributes": {"tablet_cell_bundle": "default"}}}},
                },
            },
        },
    )
    run_yt_sync_easy_mode(
        name="message_tracing",
        stages_spec=stages_spec,
        args=["--scenario", "ensure", "--parallel-factor", "0", "--commit"],
        exit_on_finish=False,
        setup_logging=False,
    )
