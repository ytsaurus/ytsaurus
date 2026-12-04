import yt.wrapper as yt

import pytest

import os


@pytest.fixture
def client():
    return yt.YtClient(
        proxy=os.environ["YT_PROXY"],
        config={"enable_token": False, "proxy": {"enable_proxy_discovery": False}},
    )


def test_table_roundtrip(client):
    assert os.environ["YT_PROXY"] == os.environ["YT_PROXY_PRIMARY"]
    client.write_table("//tmp/recipe_roundtrip", [{"value": "native recipe"}])
    assert list(client.read_table("//tmp/recipe_roundtrip")) == [{"value": "native recipe"}]


def test_map_operation(client):
    client.write_table("//tmp/recipe_input", [{"value": "map job"}])
    client.run_map(
        "/bin/cat",
        "//tmp/recipe_input",
        "//tmp/recipe_output",
        format=yt.YsonFormat(),
        spec={"max_failed_job_count": 1},
    )
    assert list(client.read_table("//tmp/recipe_output")) == [{"value": "map job"}]


def test_map_with_empty_filtered_input(client):
    client.create("table", "//tmp/recipe_empty_input", attributes={
        "schema": [{"name": "a", "type": "int64"}],
    })
    client.write_table("//tmp/recipe_empty_input", [{"a": 0}])
    operation = client.run_map(
        "/bin/cat",
        "//tmp/recipe_empty_input",
        "//tmp/recipe_empty_output",
        format=yt.DsvFormat(),
        spec={
            "input_query": "a where a > 0",
            "input_query_filter_options": {"enable_chunk_filter": False},
            "max_failed_job_count": 1,
            "time_limit": 60000,
        },
    )
    assert operation.get_progress()["completed"] == 1
    assert list(client.read_table("//tmp/recipe_empty_output")) == []


def test_dynamic_table_snapshot(client):
    create_dynamic_table(client)
    client.insert_rows("//tmp/recipe_dynamic", [{"key": "row", "value": "before"}])
    timestamp = client.generate_timestamp()
    client.insert_rows("//tmp/recipe_dynamic", [{"key": "row", "value": "after"}])
    rows = client.lookup_rows("//tmp/recipe_dynamic", [{"key": "row"}], timestamp=timestamp)
    assert list(rows) == [{"key": "row", "value": "before"}]


def create_dynamic_table(client):
    if not client.list("//sys/tablet_cells"):
        client.create("tablet_cell")
    client.create("table", "//tmp/recipe_dynamic", attributes={"dynamic": True, "schema": schema()})
    client.mount_table("//tmp/recipe_dynamic", sync=True)


def schema():
    return [
        {"name": "key", "type": "string", "sort_order": "ascending"},
        {"name": "value", "type": "string"},
    ]
