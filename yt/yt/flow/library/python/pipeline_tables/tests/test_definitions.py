from library.python import resource
import yt.yson as yson

from yt.yt.flow.library.python.pipeline_tables import PIPELINE_FILES
from yt.yt.flow.library.python.pipeline_tables import PIPELINE_NODES
from yt.yt.flow.library.python.pipeline_tables import PIPELINE_QUEUES
from yt.yt.flow.library.python.pipeline_tables import PIPELINE_TABLES
from yt.yt.flow.library.python.pipeline_tables import definitions as definitions_module
from yt.yt.flow.library.python.pipeline_tables.definitions import _DEFINITIONS
from yt.yt.flow.library.python.pipeline_tables.definitions import _get_pipeline_table_definitions
from yt.yt.flow.library.python.pipeline_tables.definitions import _RESOURCE_KEY
from yt.yt.flow.library.python.pipeline_tables.presets import PIPELINE_NODES_PRESET
from yt.yt.flow.library.python.pipeline_tables.presets import PIPELINE_TABLES_PRESET


def test_source_tree_fallback_matches_resource(monkeypatch, tmp_path):
    module_path = tmp_path / "library/python/pipeline_tables/definitions.py"
    source_path = tmp_path / "library/pipeline_tables/definitions.yson"
    source_path.parent.mkdir(parents=True)
    source_path.write_bytes(resource.find(_RESOURCE_KEY))

    monkeypatch.setattr(definitions_module, "_resource", None)
    monkeypatch.setattr(definitions_module, "__file__", module_path)

    assert definitions_module._load_definitions() == _DEFINITIONS


def test_resource_builds_independent_full_and_legacy_views():
    definitions = yson.loads(resource.find(_RESOURCE_KEY))
    table_definitions, queue_definitions = _get_pipeline_table_definitions()

    assert PIPELINE_FILES == []
    assert PIPELINE_NODES == definitions["nodes"]
    assert PIPELINE_NODES["logs"]["type"] == "map_node"
    assert PIPELINE_NODES["logs"]["attributes"]["yt_logs_format_version"] == 1
    for name, descriptor in PIPELINE_NODES.items():
        preset = PIPELINE_NODES_PRESET[name]
        preset_attributes = preset["clusters"]["_all_clusters"]["attributes"]
        assert preset["type"] == descriptor["type"]
        assert preset_attributes == descriptor["attributes"]
        assert preset_attributes is not descriptor["attributes"]
        assert descriptor["attributes"] is not _DEFINITIONS["nodes"][name]["attributes"]
    for section_name, exported, full_definitions in (
        ("tables", PIPELINE_TABLES, table_definitions),
        ("queues", PIPELINE_QUEUES, queue_definitions),
    ):
        section = definitions[section_name]
        assert set(exported) == set(section)
        for name, descriptor in section.items():
            schema = exported[str(name)]["schema"]
            assert set(exported[str(name)]) == {"schema"}
            assert schema == descriptor["schema"]
            assert schema.attributes == descriptor["schema"].attributes
            assert full_definitions[str(name)] == descriptor
            assert full_definitions[str(name)]["schema"] is not _DEFINITIONS[section_name][name]["schema"]
            assert full_definitions[str(name)]["attributes"] is not _DEFINITIONS[section_name][name]["attributes"]
            assert schema is not full_definitions[str(name)]["schema"]

    raw_column = _DEFINITIONS["tables"]["input_messages"]["schema"][0]
    full_column = table_definitions["input_messages"]["schema"][0]
    legacy_column = PIPELINE_TABLES["input_messages"]["schema"][0]
    assert raw_column is not full_column
    assert raw_column is not legacy_column
    assert full_column is not legacy_column

    original_group = raw_column["group"]
    full_column["group"] = "changed"
    assert raw_column["group"] == original_group
    assert legacy_column["group"] == original_group
    full_column["group"] = original_group

    legacy_column["group"] = "changed"
    assert raw_column["group"] == original_group
    assert full_column["group"] == original_group
    legacy_column["group"] = original_group

    raw_mount_config = _DEFINITIONS["tables"]["input_messages"]["attributes"]["mount_config"]
    full_mount_config = table_definitions["input_messages"]["attributes"]["mount_config"]
    assert raw_mount_config is not full_mount_config

    original_row_merger = raw_mount_config["row_merger_type"]
    full_mount_config["row_merger_type"] = "changed"
    assert raw_mount_config["row_merger_type"] == original_row_merger
    full_mount_config["row_merger_type"] = original_row_merger


def test_failed_messages_schema_and_preset():
    assert set(PIPELINE_TABLES_PRESET) == set(PIPELINE_TABLES)
    schema = PIPELINE_TABLES["failed_messages"]["schema"]
    assert [column["name"] for column in schema if "sort_order" in column] == [
        "computation_id",
        "message_id",
        "stream_id",
        "key",
    ]
    assert all(column["sort_order"] == "ascending" for column in schema[:4])
    column_types = {column["name"]: column["type"] for column in schema}
    assert column_types["key"] == "any"
    assert column_types["stream_spec_id"] == "int64"
    assert "schema" not in column_types
    assert column_types["flow_core_version"] == "string"
    assert column_types["replay_at"] == "uint64"
    assert column_types["replay_attempts"] == "uint64"
    assert "replayed_at" not in column_types
    preset = PIPELINE_TABLES_PRESET["failed_messages"]
    assert preset["$merge_presets"] == ["builtin:pipeline_sorted_table_preset"]
    attributes = preset["clusters"]["_all_data_clusters"]["attributes"]
    assert attributes["dynamic"]
    assert "max_data_ttl" not in attributes.get("mount_config", {})


def test_repaired_messages_use_the_same_identity_and_stream_spec_reference():
    failed = PIPELINE_TABLES["failed_messages"]["schema"]
    repaired = PIPELINE_TABLES["repaired_messages"]["schema"]
    assert [column["name"] for column in repaired if "sort_order" in column] == [
        "computation_id",
        "key",
        "stream_id",
        "message_id",
    ]
    assert {column["name"]: column for column in repaired[:4]} == {column["name"]: column for column in failed[:4]}
    assert {column["name"] for column in repaired} == {
        "computation_id",
        "stream_id",
        "key",
        "message_id",
        "payload",
        "stream_spec_id",
        "event_timestamp",
    }
    assert PIPELINE_TABLES_PRESET["repaired_messages"]["$merge_presets"] == ["builtin:pipeline_sorted_table_preset"]
