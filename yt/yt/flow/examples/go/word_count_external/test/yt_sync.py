from yt.yt_sync.runner import StagesSpec, run_yt_sync_easy_mode

# The external state of the "counter" computation: keyed exactly by its group_by_schema.
WORD_COUNTS_SCHEMA = [
    {"name": "hash", "type": "uint64", "expression": "farm_hash(word)", "sort_order": "ascending"},
    {"name": "word", "type": "string", "sort_order": "ascending"},
    {"name": "count", "type": "int64"},
]

SKIPPED_WORDS_SCHEMA = [
    {"name": "word", "type": "string", "sort_order": "ascending"},
    {"name": "length", "type": "int64"},
]


def run_yt_sync(cluster, folder, queue_tablet_count):
    tables = {
        "input_queue": {
            "default": {
                "$merge_presets": ["builtin:table_preset"],
                "schema": [
                    {"name": "word", "type": "string"},
                    {"name": "$timestamp", "type": "uint64"},
                    {"name": "$cumulative_data_weight", "type": "int64"},
                ],
                "clusters": {
                    "_all_data_clusters": {"attributes": {"tablet_count": queue_tablet_count}},
                },
            },
        },
        "word_counts": {
            "default": {
                "$merge_presets": ["builtin:table_preset"],
                "schema": WORD_COUNTS_SCHEMA,
                "clusters": {
                    "_all_data_clusters": {"attributes": {"tablet_count": 1}},
                },
            },
        },
        "skipped_words": {
            "default": {
                "$merge_presets": ["builtin:table_preset"],
                "schema": SKIPPED_WORDS_SCHEMA,
                "clusters": {
                    "_all_data_clusters": {"attributes": {"tablet_count": 1}},
                },
            },
        },
    }

    consumers = {
        "consumer": {
            "default": {
                "$merge_presets": ["builtin:consumer_preset"],
                "in_stage_queues": {"input_queue": {"vital": True}},
            },
        },
    }

    pipelines = {
        "pipeline": {
            "default": {
                "$merge_presets": ["builtin:pipeline_preset"],
                "monitoring_project": "",
                "monitoring_cluster": "",
            },
        },
    }

    stages = {
        "default": {},
        "test": {
            "folder": folder,
            "presets": {
                "builtin:storage_preset": {"clusters": {cluster: {"attributes": {"primary_medium": "default"}}}},
                "builtin:table_preset": {"clusters": {cluster: {"attributes": {"tablet_cell_bundle": "default"}}}},
            },
        },
    }

    stages_spec = StagesSpec(
        stages=stages,
        tables=tables,
        consumers=consumers,
        pipelines=pipelines,
    )

    run_yt_sync_easy_mode(
        name="word_count_external",
        stages_spec=stages_spec,
        args=["--scenario", "ensure", "--parallel-factor", "0", "--commit"],
        exit_on_finish=False,
    )
