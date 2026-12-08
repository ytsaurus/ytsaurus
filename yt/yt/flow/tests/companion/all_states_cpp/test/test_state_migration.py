import yt.yson as yson

from yt.common import wait
from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config
from yt.yt.flow.library.python.integration_test_base.yt_flow_cpp_base import (
    FlowTestCppCompanionBase,
)

from yatest.common import binary_path, context, source_path

import pytest

from .state_migration.yt_sync import run_yt_sync

BINARY_DIR = "yt/yt/flow/tests/companion/all_states_cpp"
PIPELINE_CONFIG_PATH = source_path(f"{context.project_path}/state_migration/pipeline.yson")
COUNTER_ID = "state-migration-counter"
MAP_COUNTER_ID = "state-migration-map-counter"


def _set_counter_host(counter, companion):
    if companion:
        counter["computation_class_name"] = "NYT::NFlow::NCompanion::TTransformCompanionComputation"
        counter["parameters"] = {"internal_states": ["count"]}
        counter["required_resource_ids"] = {
            "CompanionManager": {"worker": True, "controller": False},
        }
    else:
        counter["computation_class_name"] = "NYT::NFlow::TProcessFunctionComputation"
        counter.pop("parameters", None)
        counter.pop("required_resource_ids", None)


class TestStateMigration(FlowTestCppCompanionBase):
    FLOW_BINARY_PATH = binary_path(f"{BINARY_DIR}/runner/runner")
    CPP_COMPANION_BINARY = binary_path(f"{BINARY_DIR}/companion/companion")

    def _prepare_pipeline_config(self, computation_id, start_in_companion):
        config = get_yson_config(PIPELINE_CONFIG_PATH)
        computations = config["spec"]["computations"]
        counter = computations[COUNTER_ID]
        if computation_id == MAP_COUNTER_ID:
            computations[computation_id] = computations.pop(COUNTER_ID)
            dynamic_computations = config["dynamic_spec"]["computations"]
            dynamic_computations[computation_id] = dynamic_computations.pop(COUNTER_ID)
            counter["processing_function"] = "NYT::NFlow::NCompanionTest::TStateMigrationMapCounter"
        if start_in_companion:
            _set_counter_host(counter, companion=True)

        cluster_path = f"<cluster={self.primary_cluster_name}>{self.work_yt_path}"
        source = computations["reader"]["source_streams"]["queue"]["parameters"]
        source["queue_path"] = f"{cluster_path}/input_queue"
        source["consumer_path"] = f"{cluster_path}/consumer"
        counter["sinks"]["queue"]["parameters"]["queue_path"] = f"{self.work_yt_path}/output_queue"
        self.patch_config(config)
        return config

    @pytest.mark.authors(["sergeypozdeev"])
    @pytest.mark.parametrize(
        ("start_in_companion", "map_state"),
        [
            pytest.param(False, False, id="native_to_companion"),
            pytest.param(True, False, id="companion_to_native"),
            pytest.param(False, True, id="native_map_to_companion"),
        ],
    )
    def test_internal_state_host_switch_requires_migration(
        self,
        start_in_companion: bool,
        map_state: bool,
    ) -> None:
        """Check the persisted counter when the same key is processed by the other host."""
        computation_id = MAP_COUNTER_ID if map_state else COUNTER_ID
        config = self._prepare_pipeline_config(computation_id, start_in_companion)
        run_yt_sync(
            self.primary_cluster_name,
            self.work_yt_path,
            config["spec"]["streams"],
            tablet_cell_bundle=self.tablet_cell_bundle,
            primary_medium=self.primary_medium,
        )
        input_queue = f"{self.work_yt_path}/input_queue"
        output_queue = f"{self.work_yt_path}/output_queue"
        states_table = f"{self.pipeline_path}/states"
        config_path = self.dump_config_to_log_dir(config, "state_migration.yson")

        def read_outputs():
            rows = self.client.select_rows(f"count FROM [{output_queue}]")
            return sorted(row["count"] for row in rows)

        with self.start_flow_process_federation(pipeline_binary_args={"--config": config_path}):
            self.client.insert_rows(input_queue, [{"key": "same"}, {"key": "same"}])
            wait(lambda: read_outputs() == [1, 2], timeout=90)
            self.client.stop_pipeline(self.pipeline_path)
            self.wait_pipeline_state("stopped")

            table_id = self.client.get(f"{states_table}/@id")
            (state_before,) = self.read_internal_key_states(computation_id)
            assert state_before["name"] == "/count"
            assert state_before["key"][-1] == "same"
            state = state_before["state"]
            if start_in_companion:
                assert yson.loads(yson.get_bytes(state["payload"])) == 2
            elif map_state:
                assert state == {"count": 2}
            else:
                assert state == 2

            spec = self.client.get_pipeline_spec(self.pipeline_path)["spec"]
            _set_counter_host(spec["computations"][computation_id], not start_in_companion)
            self.client.set_pipeline_spec(self.pipeline_path, spec)
            self.client.insert_rows(input_queue, [{"key": "same"}])
            self.client.start_pipeline(self.pipeline_path)
            if map_state:
                # The wrapper accepts the old map but has no payload for the function.
                wait(lambda: read_outputs() == [1, 1, 2], timeout=90)
                self.client.stop_pipeline(self.pipeline_path)
                self.wait_pipeline_state("stopped")

                (state_after,) = self.read_internal_key_states(computation_id)
                assert state_after["name"] == state_before["name"]
                assert state_after["key"] == state_before["key"]
                assert yson.loads(yson.get_bytes(state_after["state"]["payload"])) == {"count": 1}
            else:
                error = 'actual "begin_map"' if start_in_companion else 'Cannot parse "map"'

                def counter_has_parse_error():
                    description = self.client.flow_execute(
                        self.pipeline_path,
                        flow_command="describe-computation",
                        flow_argument={"computation_id": computation_id},
                    )
                    for message in description.get("messages", []):
                        error_text = str(message.get("error", {}))
                        if "Cannot parse" in error_text and error in error_text:
                            return True
                    return False

                wait(counter_has_parse_error, timeout=90, ignore_exceptions=True)
                assert read_outputs() == [1, 2]
                assert self.read_internal_key_states(computation_id) == [state_before]

            assert self.client.get(f"{states_table}/@id") == table_id
