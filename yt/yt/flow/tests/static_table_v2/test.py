import datetime
import logging
import typing

import pytest
import yatest.common
import yt.wrapper
from yt.common import wait
from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config
from yt.yt.flow.library.python.integration_test_base.yt_flow_base import FlowTestBase

from .yt_sync import run_yt_sync

##################################################################

PIPELINE_SWIFT_CONFIG_PATH = yatest.common.source_path(
    f"{yatest.common.context.project_path}/pipeline/pipeline_swift.yson"
)
PIPELINE_TRANSFORM_CONFIG_PATH = yatest.common.source_path(
    f"{yatest.common.context.project_path}/pipeline/pipeline_transform.yson"
)

if yatest.common.context.sanitize is not None:
    EVENT_COUNT = 200
else:
    EVENT_COUNT = 1000


class TableInfo:
    def __init__(self, alias, create_time, event_count, input_dir):
        self.alias = alias
        self.create_time = create_time
        self.path = input_dir + "/" + datetime.datetime.utcfromtimestamp(create_time).isoformat()

        self.input_data = []
        for i in range(event_count):
            self.input_data.append(
                {
                    "data": f"payload_{alias}_{i:05}",
                }
            )

        self.expected_output = [{"data": row["data"], "event_time": create_time} for row in self.input_data]


@yt.wrapper.yt_dataclass
class InnerScope:
    data: str


@yt.wrapper.yt_dataclass
class CompositeStruct:
    data: InnerScope


@yt.wrapper.yt_dataclass
class StrictOptionalRow:
    data: typing.Optional[InnerScope] = None


class StrictCompositeTableInfo:
    def __init__(self, alias, create_time, event_count, input_dir):
        self.alias = alias
        self.create_time = create_time
        self.path = input_dir + "/" + datetime.datetime.utcfromtimestamp(create_time).isoformat()
        self.input_data = []
        for i in range(event_count):
            self.input_data.append(
                CompositeStruct(
                    data=InnerScope(
                        data=f"payload_{alias}_{i:05}",
                    ),
                )
            )
        self.expected_output = [{"data": row.data.data, "event_time": create_time} for row in self.input_data]


class WeakCompositeTableInfo:
    def __init__(self, alias, create_time, event_count, input_dir):
        self.alias = alias
        self.create_time = create_time
        self.path = input_dir + "/" + datetime.datetime.utcfromtimestamp(create_time).isoformat()
        self.input_data = []
        for i in range(event_count):
            self.input_data.append(
                {
                    "data": {
                        "data": f"payload_{alias}_{i:05}",
                    }
                }
            )
        self.expected_output = [{"data": row["data"]["data"], "event_time": create_time} for row in self.input_data]


class StrictOptionalTableInfo:
    def __init__(self, alias, create_time, event_count, input_dir, null_pattern="non_null_first"):
        self.alias = alias
        self.create_time = create_time
        self.path = input_dir + "/" + datetime.datetime.utcfromtimestamp(create_time).isoformat()
        self.input_data = []
        for i in range(event_count):
            is_null = {
                "non_null_first": i % 2 != 0,
                "null_first": i % 2 == 0,
                "all_null": True,
            }[null_pattern]
            self.input_data.append(
                StrictOptionalRow(
                    data=None if is_null else InnerScope(data=f"payload_{alias}_{i:05}"),
                )
            )
        self.expected_output = [
            {"data": row.data.data, "event_time": create_time} for row in self.input_data if row.data is not None
        ]


class StrictYsonTableInfo:
    # YSON values written as String into a V1 any column
    SCHEMA = [{"name": "data", "type": "any"}]

    def __init__(self, alias, create_time, event_count, input_dir):
        self.alias = alias
        self.create_time = create_time
        self.path = input_dir + "/" + datetime.datetime.utcfromtimestamp(create_time).isoformat()
        self.input_data = []
        for i in range(event_count):
            self.input_data.append(
                {
                    "data": yt.yson.dumps(
                        {
                            "data": f"payload_{alias}_{i:05}",
                        },
                    ),
                }
            )
        self.expected_output = [
            {"data": yt.yson.loads(row["data"]).get("data"), "event_time": create_time} for row in self.input_data
        ]


class WeakOptionalTableInfo:
    def __init__(self, alias, create_time, event_count, input_dir, null_pattern="non_null_first"):
        self.alias = alias
        self.create_time = create_time
        self.path = input_dir + "/" + datetime.datetime.utcfromtimestamp(create_time).isoformat()
        self.input_data = []
        for i in range(event_count):
            is_null = {
                "non_null_first": i % 2 != 0,
                "null_first": i % 2 == 0,
                "all_null": True,
            }[null_pattern]
            self.input_data.append(
                {
                    "data": None if is_null else f"payload_{alias}_{i:05}",
                }
            )
        self.expected_output = [
            {"data": row["data"], "event_time": create_time} for row in self.input_data if row["data"] is not None
        ]


##################################################################


class Test(FlowTestBase):
    FLOW_BINARY_PATH = yatest.common.binary_path(f"{yatest.common.context.project_path}/pipeline/pipeline")

    def setup_method(self, method):
        super(Test, self).setup_method(method)
        self.input_dir = self.work_yt_path + "/input"
        self.client.create("map_node", self.input_dir)
        self.first_input_table = TableInfo("first", int(1.5e9), EVENT_COUNT, self.input_dir)
        self.second_input_table = TableInfo("second", int(1.6e9), EVENT_COUNT, self.input_dir)
        self.strict_composite_input_table = StrictCompositeTableInfo(
            "strict_composite", int(1.5e9), EVENT_COUNT, self.input_dir
        )
        self.weak_composite_input_table = WeakCompositeTableInfo(
            "weak_composite", int(1.5e9), EVENT_COUNT, self.input_dir
        )
        self.output_queue = self.work_yt_path + "/output_queue"

    def get_output(self):
        return sorted(self.client.select_rows(f"data, event_time from [{self.output_queue}]"), key=lambda x: x["data"])

    def get_ordered_output(self):
        return list(
            self.client.select_rows(
                f"data, event_time FROM [{self.output_queue}] ORDER BY [$tablet_index], [$row_index] LIMIT 1000000"
            )
        )

    def prepare_input_table(self, input_table):
        self.prepare_input_table_on(self.client, input_table)

    def prepare_strict_composite_input_table(self, input_table):
        try:
            self.client.write_table_structured(input_table.path, CompositeStruct, input_table.input_data)
        except Exception as e:
            raise Exception(f"Failed to prepare strict composite input table {input_table.path}") from e

    def prepare_strict_optional_input_table(self, input_table):
        try:
            self.client.write_table_structured(input_table.path, StrictOptionalRow, input_table.input_data)
        except Exception as e:
            raise Exception(f"Failed to prepare strict optional input table {input_table.path}") from e

    def prepare_strict_yson_input_table(self, input_table):
        with self.client.Transaction():
            try:
                self.client.create("table", input_table.path, attributes={"schema": input_table.SCHEMA})
                self.client.write_table(input_table.path, input_table.input_data)
            except Exception as e:
                raise Exception(f"Failed to prepare strict yson input table {input_table.path}") from e

    def prepare_input_table_on(self, client, input_table):
        with client.Transaction():
            try:
                client.create("table", input_table.path)
                client.write_table(input_table.path, input_table.input_data)
            except Exception as e:
                raise Exception(f"Failed to prepare input table {input_table.path}") from e

    def prepare_pipeline_config(
        self,
        pipeline_type: str,
        process_two_tables: bool = False,
        process_directory: bool = False,
        finite: bool = True,
        desired_table_process_time: datetime.timedelta = datetime.timedelta(seconds=1),
        add_bad_source: bool = False,
        clusters: list[str] | None = None,
        planned_timestamp_override: str = "disabled",
    ):
        config_path, sink_computation = {
            "swift": (PIPELINE_SWIFT_CONFIG_PATH, "reader"),
            "transform": (PIPELINE_TRANSFORM_CONFIG_PATH, "writer"),
        }[pipeline_type]
        pipeline_config = get_yson_config(config_path)

        source_parameters = pipeline_config["spec"]["computations"]["reader"]["source_streams"]["table"]["parameters"]
        source_parameters["finite"] = finite
        source_parameters["planned_timestamp_override"] = planned_timestamp_override
        if clusters is not None:
            clusters_str = ";".join(clusters)
            source_parameters["tables_path"] = f"<clusters=[{clusters_str}]>{self.input_dir}"
        elif process_directory:
            source_parameters["tables_path"] = f"<cluster=primary>{self.input_dir}"
        else:
            tables = [f"<cluster=primary>{self.first_input_table.path}"]
            if process_two_tables:
                tables.append(f"<cluster=primary>{self.second_input_table.path}")
            source_parameters["tables"] = tables

        pipeline_config["spec"]["computations"][sink_computation]["sinks"]["queue"]["parameters"].update(
            {
                "queue_path": f"<cluster=primary>{self.output_queue}",
            }
        )

        dynamic_parameters = {
            "desired_table_process_time": desired_table_process_time.total_seconds() * 1000,
        }
        pipeline_config["dynamic_spec"]["computations"]["reader"]["source_streams"]["table"]["parameters"].update(
            dynamic_parameters
        )

        reader_empty_spec = pipeline_config["spec"]["computations"].get("reader_empty")
        if reader_empty_spec:
            empty_source_parameters = reader_empty_spec["source_streams"]["table"]["parameters"]
            empty_source_parameters["finite"] = finite
            empty_source_parameters["planned_timestamp_override"] = planned_timestamp_override
            if add_bad_source:
                assert not process_two_tables and pipeline_type == "swift"
                empty_source_parameters["tables"] = [f"<cluster=primary>{self.first_input_table.path}_bad"]

        self.patch_config(pipeline_config)

        return self.dump_config_to_log_dir(pipeline_config, "pipeline.yson")

    def update_source_dynamic_parameters(self, **updates):
        dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
        parameters = dynamic_spec["spec"]["computations"]["reader"]["source_streams"]["table"]["parameters"]
        for name, value in updates.items():
            if value is None:
                parameters.pop(name, None)
            else:
                parameters[name] = value
        self.client.set_pipeline_dynamic_spec(
            self.pipeline_path,
            dynamic_spec["spec"],
            expected_version=dynamic_spec["version"],
        )

    def get_source_controller_state(self):
        computations = self.client.get_flow_view(
            self.pipeline_path,
            view_path="/state/job_manager_state/computations",
            cache=False,
        )
        state = computations["reader"]["/sources/table/v0"]
        if isinstance(state, (bytes, str)):
            return yt.yson.loads(state)
        return state

    def wait_source_state(self, predicate):
        result = {}

        def check():
            state = self.get_source_controller_state()
            if not predicate(state):
                return False
            result["state"] = state
            return True

        wait(check, timeout=180, ignore_exceptions=True)
        return result["state"]

    @pytest.mark.authors(["pechatnov"])
    @pytest.mark.parametrize(
        ("workers_count", "controllers_count", "problems", "pipeline_type"),
        [
            pytest.param(
                1,
                1,
                False,
                "swift",
                id="swift_1c_1w_stable",
            ),
            pytest.param(4, 2, True, "swift", id="swift_2c_4w_unstable"),
            pytest.param(4, 2, True, "transform", id="transform_2c_4w_unstable"),
        ],
    )
    def test_one_input_table(self, workers_count, controllers_count, problems, pipeline_type):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_input_table(self.first_input_table)
        pipeline_config_path = self.prepare_pipeline_config(pipeline_type=pipeline_type)
        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": pipeline_config_path},
            workers_count=workers_count,
            controllers_count=controllers_count,
            problems=problems,
        ):
            self.wait_pipeline_state("completed", timeout=180)
            assert self.get_output() == self.first_input_table.expected_output
            assert len(list(self.client.select_rows(f"* FROM [{self.pipeline_path}/states] LIMIT 10000"))) == 0

            def check_partitions_cleaned():
                rows = list(
                    self.client.select_rows(
                        f"* FROM [{self.pipeline_path}/flow_state] "
                        'WHERE state_name = "layout_partitions" AND value IS NOT NULL '
                        "LIMIT 10000"
                    )
                )
                return len(rows) == 0

            # Partitions of source computation must be cleaned and partitions of transform must not.
            if pipeline_type != "transform":
                wait(check_partitions_cleaned, timeout=180)

    @pytest.mark.authors(["pechatnov"])
    def test_two_input_tables(self):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_input_table(self.first_input_table)
        self.prepare_input_table(self.second_input_table)
        pipeline_config_path = self.prepare_pipeline_config(pipeline_type="swift", process_two_tables=True)
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            self.wait_pipeline_state("completed", timeout=180)
            assert self.get_output() == self.first_input_table.expected_output + self.second_input_table.expected_output

    @pytest.mark.authors(["pechatnov"])
    def test_table_directory(self):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_input_table(self.first_input_table)
        pipeline_config_path = self.prepare_pipeline_config(pipeline_type="swift", process_directory=True, finite=False)
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            wait(lambda: len(self.get_output()) == EVENT_COUNT, timeout=180)

            logging.info("First table is read")

            self.prepare_input_table(self.second_input_table)
            wait(lambda: len(self.get_output()) == EVENT_COUNT * 2, timeout=180)

            assert self.get_output() == self.first_input_table.expected_output + self.second_input_table.expected_output

    @pytest.mark.authors(["pechatnov"])
    def test_throttling(self):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_input_table(self.first_input_table)
        pipeline_config_path = self.prepare_pipeline_config(
            pipeline_type="swift", desired_table_process_time=datetime.timedelta(minutes=5)
        )
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            wait(lambda: len(self.get_output()) > 0, timeout=180)

            assert self.client.get_pipeline_state(self.pipeline_path) != "completed"

            dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
            dynamic_spec["spec"]["computations"]["reader"]["source_streams"]["table"]["parameters"][
                "desired_table_process_time"
            ] = "1s"
            self.client.set_pipeline_dynamic_spec(
                self.pipeline_path, dynamic_spec["spec"], expected_version=dynamic_spec["version"]
            )

            self.wait_pipeline_state("completed", timeout=180)

            assert self.get_output() == self.first_input_table.expected_output

    @pytest.mark.authors(["pechatnov"])
    def test_removing_table(self):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_input_table(self.first_input_table)
        pipeline_config_path = self.prepare_pipeline_config(
            pipeline_type="swift", process_directory=True, desired_table_process_time=datetime.timedelta(minutes=5)
        )
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}) as federation:
            wait(lambda: len(self.get_output()) > 0, timeout=180)

            self.client.remove(self.first_input_table.path)

            federation.workers[0].restart()  # Now partition can not be completed.

            assert self.client.get_pipeline_state(self.pipeline_path) != "completed"

            dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
            dynamic_spec["spec"]["computations"]["reader"]["source_streams"]["table"]["parameters"][
                "desired_table_process_time"
            ] = "1s"
            self.client.set_pipeline_dynamic_spec(
                self.pipeline_path, dynamic_spec["spec"], expected_version=dynamic_spec["version"]
            )

            self.wait_pipeline_state("completed", timeout=180)

            assert len(self.get_output()) != EVENT_COUNT
            assert len(list(self.client.select_rows(f"* FROM [{self.pipeline_path}/states] LIMIT 10000"))) == 0

    @pytest.mark.authors(["pechatnov"])
    def test_restart_table(self):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_input_table(self.first_input_table)
        pipeline_config_path = self.prepare_pipeline_config(
            pipeline_type="swift", process_directory=True, desired_table_process_time=datetime.timedelta(minutes=5)
        )
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            wait(lambda: len(self.get_output()) > 0, timeout=180)

            assert self.client.get_pipeline_state(self.pipeline_path) != "completed"

            dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
            dynamic_spec["spec"]["computations"]["reader"]["source_streams"]["table"]["parameters"].update(
                {
                    "desired_table_process_time": "5s",
                    "restart_instant": datetime.datetime.now(datetime.UTC).isoformat(),
                }
            )
            self.client.set_pipeline_dynamic_spec(
                self.pipeline_path, dynamic_spec["spec"], expected_version=dynamic_spec["version"]
            )

            self.wait_pipeline_state("completed", timeout=40)

            assert len(self.get_output()) > EVENT_COUNT
            assert len(list(self.client.select_rows(f"* FROM [{self.pipeline_path}/states] LIMIT 10000"))) == 0

    @pytest.mark.authors(["pechatnov"])
    def test_restart_instant_replays_before_visible_greater_table(self):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_input_table(self.first_input_table)
        third_input_table = TableInfo("third", int(1.7e9), EVENT_COUNT, self.input_dir)
        pipeline_config_path = self.prepare_pipeline_config(
            pipeline_type="swift",
            process_directory=True,
            finite=False,
            desired_table_process_time=datetime.timedelta(minutes=1),
        )
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            wait(lambda: self.get_output() == self.first_input_table.expected_output, timeout=180)
            self.prepare_input_table(self.second_input_table)
            self.prepare_input_table(third_input_table)
            wait(lambda: EVENT_COUNT < len(self.get_output()) < 2 * EVENT_COUNT, timeout=180)
            before_restart = self.get_source_controller_state()
            assert before_restart["distributing_table"]["event_timestamp"] == self.second_input_table.create_time
            old_era = before_restart["era"]

            self.update_source_dynamic_parameters(restart_instant=datetime.datetime.now(datetime.UTC).isoformat())
            self.wait_source_state(lambda state: state["era"] > old_era)
            self.update_source_dynamic_parameters(desired_table_process_time="1s")
            wait(
                lambda: sum(row["data"].startswith("payload_third_") for row in self.get_output()) == EVENT_COUNT,
                timeout=180,
            )

            output = self.get_ordered_output()
            first_row = self.first_input_table.expected_output[0]
            replay_starts = [index for index, row in enumerate(output) if row == first_row]
            assert len(replay_starts) == 2
            assert output[:EVENT_COUNT] == self.first_input_table.expected_output
            assert output[replay_starts[1] :] == (
                self.first_input_table.expected_output
                + self.second_input_table.expected_output
                + third_input_table.expected_output
            )
            assert [
                row for row in output if row["data"].startswith("payload_third_")
            ] == third_input_table.expected_output

    @pytest.mark.authors(["pechatnov"])
    def test_extra_bad_source(self):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_input_table(self.first_input_table)
        pipeline_config_path = self.prepare_pipeline_config(pipeline_type="swift", add_bad_source=True)
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            wait(lambda: self.get_output() == self.first_input_table.expected_output, timeout=180)
            assert self.client.get_pipeline_state(self.pipeline_path) != "completed"

    @pytest.mark.authors(["mosgor"])
    def test_strict_composite_table_rows(self):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_strict_composite_input_table(self.strict_composite_input_table)
        pipeline_config_path = self.prepare_pipeline_config(pipeline_type="swift")
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            self.wait_pipeline_state("completed", timeout=180)
            assert self.get_output() == self.strict_composite_input_table.expected_output

    @pytest.mark.authors(["mosgor"])
    def test_weak_composite_table_rows(self):
        run_yt_sync("primary", self.work_yt_path)
        self.prepare_input_table(self.weak_composite_input_table)
        pipeline_config_path = self.prepare_pipeline_config(pipeline_type="swift")
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            self.wait_pipeline_state("completed", timeout=180)
            assert self.get_output() == self.weak_composite_input_table.expected_output

    @pytest.mark.authors(["mosgor"])
    @pytest.mark.parametrize(
        "null_pattern",
        [
            "non_null_first",
            "null_first",
            "all_null",
        ],
    )
    def test_strict_optional_column(self, null_pattern):
        run_yt_sync("primary", self.work_yt_path)
        table_info = StrictOptionalTableInfo("strict_optional", int(1.5e9), EVENT_COUNT, self.input_dir, null_pattern)
        self.prepare_strict_optional_input_table(table_info)
        self.first_input_table = table_info
        pipeline_config_path = self.prepare_pipeline_config(pipeline_type="swift")
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            self.wait_pipeline_state("completed", timeout=180)
            assert self.get_output() == table_info.expected_output

    @pytest.mark.authors(["mosgor"])
    @pytest.mark.parametrize(
        "null_pattern",
        [
            "non_null_first",
            "null_first",
            "all_null",
        ],
    )
    def test_weak_optional_column(self, null_pattern):
        run_yt_sync("primary", self.work_yt_path)
        table_info = WeakOptionalTableInfo("weak_optional", int(1.5e9), EVENT_COUNT, self.input_dir, null_pattern)
        self.prepare_input_table(table_info)
        self.first_input_table = table_info
        pipeline_config_path = self.prepare_pipeline_config(pipeline_type="swift")
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            self.wait_pipeline_state("completed", timeout=180)
            assert self.get_output() == table_info.expected_output

    @pytest.mark.authors(["mosgor"])
    def test_strict_yson_table(self):
        run_yt_sync("primary", self.work_yt_path)
        table_info = StrictYsonTableInfo("strict_yson", int(1.5e9), EVENT_COUNT, self.input_dir)
        self.prepare_strict_yson_input_table(table_info)
        self.first_input_table = table_info
        pipeline_config_path = self.prepare_pipeline_config(pipeline_type="swift")
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            self.wait_pipeline_state("completed", timeout=180)
            assert self.get_output() == table_info.expected_output

    @pytest.mark.authors(["htual"])
    def test_multi_cluster_reads_replica_once(self):
        # The same directory holds an identical replica of the table on two clusters. The source
        # (TablesPath with clusters=[...]) must read each logical table exactly once: the per-cluster
        # listings are merged and deduplicated by name, so the output never doubles.
        replica_cluster = self.remote_cluster_names[0]
        replica_client = self.cluster_name_to_client[replica_cluster]

        run_yt_sync("primary", self.work_yt_path)
        replica_client.create("map_node", self.input_dir)
        self.prepare_input_table_on(self.client, self.first_input_table)
        self.prepare_input_table_on(replica_client, self.first_input_table)

        pipeline_config_path = self.prepare_pipeline_config(
            pipeline_type="swift",
            clusters=["primary", replica_cluster],
            finite=True,
        )
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            self.wait_pipeline_state("completed", timeout=180)
            # Exactly once: no missing, corrupted, extra or duplicated rows.
            assert self.get_output() == self.first_input_table.expected_output
            assert len(list(self.client.select_rows(f"* FROM [{self.pipeline_path}/states] LIMIT 10000"))) == 0

    @pytest.mark.authors(["htual"])
    def test_multi_cluster_reads_tables_from_both_clusters(self):
        # Two distinct tables live on different clusters (neither replicated). The multi-cluster source
        # must read the union — each table once — in event-timestamp order.
        replica_cluster = self.remote_cluster_names[0]
        replica_client = self.cluster_name_to_client[replica_cluster]

        run_yt_sync("primary", self.work_yt_path)
        replica_client.create("map_node", self.input_dir)
        self.prepare_input_table_on(self.client, self.first_input_table)  # earlier event timestamp
        self.prepare_input_table_on(replica_client, self.second_input_table)  # later event timestamp

        pipeline_config_path = self.prepare_pipeline_config(
            pipeline_type="swift",
            clusters=["primary", replica_cluster],
            finite=True,
        )
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            self.wait_pipeline_state("completed", timeout=180)
            assert self.get_output() == self.first_input_table.expected_output + self.second_input_table.expected_output
            assert len(list(self.client.select_rows(f"* FROM [{self.pipeline_path}/states] LIMIT 10000"))) == 0

    @pytest.mark.authors(["mikari"])
    def test_planned_timestamps_survive_restart_and_replica_roundtrip(self):
        replica_cluster = self.remote_cluster_names[0]
        replica_client = self.cluster_name_to_client[replica_cluster]
        run_yt_sync("primary", self.work_yt_path)
        replica_client.create("map_node", self.input_dir)
        self.prepare_input_table(self.first_input_table)
        replica = TableInfo("replica", self.first_input_table.create_time, EVENT_COUNT, self.input_dir)
        pipeline_config_path = self.prepare_pipeline_config(
            pipeline_type="swift",
            clusters=["primary", replica_cluster],
            finite=False,
            desired_table_process_time=datetime.timedelta(minutes=5),
            planned_timestamp_override="both",
        )
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}) as federation:
            wait(lambda: len(self.get_output()) > 0, timeout=180)
            initial = self.get_source_controller_state()["distributing_table"]
            initial_schedule = initial["read_state"]
            initial_timestamp = min(row["event_time"] for row in self.get_output())
            wait(lambda: self.get_processing_watermark() >= initial_timestamp, timeout=180)
            before_restart_watermark = self.get_processing_watermark()

            federation.controllers[0].restart()
            federation.workers[0].restart()
            restored = self.wait_source_state(
                lambda state: state["distributing_table"]["read_state"] == initial_schedule
            )["distributing_table"]
            assert restored["read_state"] == initial_schedule
            assert self.get_processing_watermark() >= before_restart_watermark

            self.prepare_input_table_on(replica_client, replica)
            saved_path = self.work_yt_path + "/saved_input"
            switch_time = int(datetime.datetime.now(datetime.UTC).timestamp())
            self.client.move(self.first_input_table.path, saved_path)
            switched = self.wait_source_state(
                lambda state: state["distributing_table"]["path"].attributes["cluster"] == replica_cluster
            )["distributing_table"]
            assert all(plan["planned_timestamp"] >= switch_time for plan in switched["read_state"]["ranges"].values())
            assert all(timestamp >= switch_time for timestamp in switched["read_state"]["free_slot_timestamps"])
            wait(lambda: any(row["data"].startswith("payload_replica_") for row in self.get_output()), timeout=180)
            assert all(
                row["event_time"] >= switch_time
                for row in self.get_output()
                if row["data"].startswith("payload_replica_")
            )
            before_return_watermark = self.get_processing_watermark()

            return_time = int(datetime.datetime.now(datetime.UTC).timestamp())
            self.client.move(saved_path, self.first_input_table.path)
            replica_client.remove(replica.path)
            resumed = self.wait_source_state(
                lambda state: state["distributing_table"]["path"].attributes["cluster"] == "primary"
            )["distributing_table"]
            assert all(plan["planned_timestamp"] >= return_time for plan in resumed["read_state"]["ranges"].values())
            assert all(timestamp >= return_time for timestamp in resumed["read_state"]["free_slot_timestamps"])
            wait(
                lambda: any(
                    row["data"].startswith("payload_first_") and row["event_time"] >= return_time
                    for row in self.get_output()
                ),
                timeout=180,
            )
            assert self.get_processing_watermark() >= before_return_watermark
            self.update_source_dynamic_parameters(desired_table_process_time="1s")
            expected_data = {row["data"] for row in self.first_input_table.expected_output}
            wait(lambda: expected_data <= {row["data"] for row in self.get_output()}, timeout=180)

    @pytest.mark.authors(["htual"])
    def test_multi_cluster_failover(self):
        # The active cluster loses the table mid-read; an identical replica is available on the other
        # cluster only. The source must fail over to it, deliver every row, and reclaim the ranges it
        # abandoned on the active cluster (no leaked source key state — asserted via empty /states).
        replica_cluster = self.remote_cluster_names[0]
        replica_client = self.cluster_name_to_client[replica_cluster]

        run_yt_sync("primary", self.work_yt_path)
        replica_client.create("map_node", self.input_dir)
        # Initially only the primary cluster (first listed, hence active) holds the table.
        self.prepare_input_table_on(self.client, self.first_input_table)

        pipeline_config_path = self.prepare_pipeline_config(
            pipeline_type="swift",
            clusters=["primary", replica_cluster],
            finite=True,
            # Throttle so the table is only partially processed before we trigger failover.
            desired_table_process_time=datetime.timedelta(minutes=5),
        )
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            wait(lambda: len(self.get_output()) > 0, timeout=180)
            assert len(self.get_output()) < EVENT_COUNT

            # Replica appears before we drop the active copy, so the table is never absent everywhere.
            self.prepare_input_table_on(replica_client, self.first_input_table)
            self.client.remove(self.first_input_table.path)

            # Speed reading up so the failed-over table finishes and the pipeline can complete.
            dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
            dynamic_spec["spec"]["computations"]["reader"]["source_streams"]["table"]["parameters"][
                "desired_table_process_time"
            ] = "1s"
            self.client.set_pipeline_dynamic_spec(
                self.pipeline_path, dynamic_spec["spec"], expected_version=dynamic_spec["version"]
            )

            self.wait_pipeline_state("completed", timeout=180)
            # Failover re-reads the tail, so duplicates are allowed, but every row must be present.
            expected_data = {row["data"] for row in self.first_input_table.expected_output}
            assert {row["data"] for row in self.get_output()} == expected_data
            assert len(self.get_output()) >= EVENT_COUNT
            assert len(list(self.client.select_rows(f"* FROM [{self.pipeline_path}/states] LIMIT 10000"))) == 0

    @pytest.mark.authors(["htual"])
    def test_multi_cluster_rereads_recreated_table_on_active_cluster(self):
        # On the active cluster the table is deleted and re-created under the same name but with
        # different data (a new object id). The source must detect the recreation, reread from scratch,
        # deliver the new data, and reclaim the abandoned ranges of the old object (empty /states).
        replica_cluster = self.remote_cluster_names[0]
        replica_client = self.cluster_name_to_client[replica_cluster]

        run_yt_sync("primary", self.work_yt_path)
        replica_client.create("map_node", self.input_dir)

        # Same create_time → same directory name/path; different alias → different payload.
        original = TableInfo("original", int(1.5e9), EVENT_COUNT, self.input_dir)
        recreated = TableInfo("recreated", int(1.5e9), EVENT_COUNT, self.input_dir)
        assert original.path == recreated.path
        self.prepare_input_table_on(self.client, original)

        pipeline_config_path = self.prepare_pipeline_config(
            pipeline_type="swift",
            clusters=["primary", replica_cluster],
            finite=True,
            desired_table_process_time=datetime.timedelta(minutes=5),
        )
        with self.start_flow_process_federation(pipeline_binary_args={"--config": pipeline_config_path}):
            wait(lambda: len(self.get_output()) > 0, timeout=180)
            assert len(self.get_output()) < EVENT_COUNT

            # Delete → create under the same name yields a new object id (physically a different table).
            self.client.remove(original.path)
            self.prepare_input_table_on(self.client, recreated)

            dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
            dynamic_spec["spec"]["computations"]["reader"]["source_streams"]["table"]["parameters"][
                "desired_table_process_time"
            ] = "1s"
            self.client.set_pipeline_dynamic_spec(
                self.pipeline_path, dynamic_spec["spec"], expected_version=dynamic_spec["version"]
            )

            self.wait_pipeline_state("completed", timeout=180)
            # Every row of the recreated table must be delivered (full reread of the new object).
            output_data = {row["data"] for row in self.get_output()}
            assert {row["data"] for row in recreated.expected_output} <= output_data
            assert len(list(self.client.select_rows(f"* FROM [{self.pipeline_path}/states] LIMIT 10000"))) == 0
