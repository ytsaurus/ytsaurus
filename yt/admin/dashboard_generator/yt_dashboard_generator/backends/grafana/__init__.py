from ...dashboard import Dashboard
from ...helpers import break_long_lines_in_multiline_cell, pretty_print_fixed_indent, monitoring_to_grafana_unit
from ...postprocessors import DollarTemplateTagPostprocessor
from ...sensor import Sensor, MultiSensor, Text, Title
from ...serializer import SerializerBase
from ...specific_sensors.monitoring import MonitoringExpr, PlainMonitoringExpr
from ...specific_tags.tags import BackendTag, Regex
from ...taggable import SystemFields, NotEquals, SensorTemplate

import lark

from dataclasses import dataclass
import enum
import logging
import requests


logger = logging.getLogger(__name__)

##################################################################

GrafanaTag = BackendTag.make_new("GrafanaTag")


@dataclass
class PrometheusDiscoverValues:
    label: str
    match: str


class GrafanaSystemTags(enum.Enum):
    Rate = enum.auto()
    MultipleSensors = enum.auto()
    NameLabel = enum.auto()


# rate() drops __name__, so several sensors matched by one selector would become indistinguishable.
# The name is copied into this label beforehand to survive the aggregation.
SensorNameLabel = "name"


class GrafanaTextboxDashboardParameter:
    def __init__(self, default_value=None, default_for_ui=None, discover_values: PrometheusDiscoverValues | None = None):
        self.dict = {
            "type": "textbox",
        }
        if default_value is not None:
            option = {
                "selected": True,
                "text": default_value,
                "value": default_value,
            }
            self.dict.update({
                "options": [option],
                "current": option,
                "query": default_value,
                "hide": 0,
                "skipUrlSync": False,
                "allFormat": "glob",
            })
        if default_for_ui is not None:
            self.dict["default_for_ui"] = default_for_ui
        if discover_values is not None:
            self.dict["discover_values"] = {
                "label": discover_values.label,
                "match": discover_values.match,
            }


##################################################################


class GrafanaProxy():
    def __init__(self, base_url, api_key):
        self.base_url = base_url
        self.api_key = api_key

    def _prepare_headers(self):
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

    def fetch_dashboard(self, dashboard_id):
        logger.info("Fetching current dashboard from grafana")
        rsp = requests.get(
            f"{self.base_url}/api/dashboards/uid/{dashboard_id}",
            headers=self._prepare_headers())
        res = rsp.json()
        if "dashboard" not in res:
            pretty_print_fixed_indent(rsp.json())
            exit(1)
        return res

    def submit_dashboard(self, serialized_dashboard, dashboard_id, folder_uid):
        try:
            current = self.fetch_dashboard(dashboard_id)
            current_dashboard = current["dashboard"]
            logger.info("Current version of uploaded dashboard: %s", current_dashboard["version"])
        except BaseException:
            current = {}
            current_dashboard = {}

        request = serialized_dashboard
        if dashboard_id is not None:
            request["uid"] = dashboard_id
        request.setdefault("title", current_dashboard.get("title", "Unnamed dashboard"))
        request.setdefault("templating", current_dashboard.get("templating", {}))
        request.setdefault("tags", current_dashboard.get("tags", []))
        request["version"] = current_dashboard.get("version", 1)

        request = {"dashboard": request}
        if folder_uid is not None:
            request["folderUid"] = folder_uid
        elif "meta" in current and "folderUid" in current["meta"]:
            request["folderUid"] = current["meta"]["folderUid"]

        logger.info("Submitting new dashboard to grafana")
        rsp = requests.post(
            f"{self.base_url}/api/dashboards/db",
            json=request,
            headers=self._prepare_headers())
        pretty_print_fixed_indent(rsp.json())


##################################################################

class ExprFuncSerializer:
    @staticmethod
    def serialize_arg(arg):
        if isinstance(arg, list):
            serialized_elements = [
                ExprFuncSerializer.serialize_arg(item) for item in arg
            ]
            return ", ".join(serialized_elements)
        if isinstance(arg, str):
            return arg.replace("\"", "")

        return str(arg)

    @staticmethod
    def alias_expr_builder(serializer, expression):
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[1])
        other_tags[SystemFields.LegendFormat] = expression.args[2]
        return query_parts, other_tags

    @staticmethod
    def topk_expr_builder(serializer, expression):
        """
        There is this https://www.robustperception.io/graph-top-n-time-series-in-grafana/ trick, but it is a bit complicated for now.
        """
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[2])
        return f"(topk({expression.args[1]}, {query_parts}))", other_tags

    @staticmethod
    def bottomk_expr_builder(serializer, expression):
        """
        There is this https://www.robustperception.io/graph-top-n-time-series-in-grafana/ trick, but it is a bit complicated for now.
        """
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[2])
        return f"(bottomk({expression.args[1]}, {query_parts}))", other_tags

    @staticmethod
    def moving_avg(serializer, expression):
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[1])
        return f"(avg_over_time(({query_parts})[{expression.args[2]}:]))", other_tags

    @staticmethod
    def derivative(serializer, expression):
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[1])
        return f"(deriv(({query_parts})[$__rate_interval:]))", other_tags

    @staticmethod
    def sign(serializer, expression):
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[1])
        return f"(sgn({query_parts}))", other_tags

    @staticmethod
    def drop_below(serializer, expression):
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[1])
        return f"({query_parts} >= {expression.args[2]})", other_tags

    @staticmethod
    def drop_above(serializer, expression):
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[1])
        return f"({query_parts} <= {expression.args[2]})", other_tags

    @staticmethod
    def series_avg(serializer, expression):
        return ExprFuncSerializer._series_func(serializer, expression, "avg")

    @staticmethod
    def series_max(serializer, expression):
        return ExprFuncSerializer._series_func(serializer, expression, "max")

    @staticmethod
    def series_min(serializer, expression):
        return ExprFuncSerializer._series_func(serializer, expression, "min")

    @staticmethod
    def series_sum(serializer, expression):
        return ExprFuncSerializer._series_func(serializer, expression, "sum")

    @staticmethod
    def series_percentile(serializer, expression):
        percentile = expression.args[1]
        if not isinstance(percentile, (int, float)):
            raise NotImplementedError(
                f"Function series_percentile expects a single percentile, got {percentile}. "
                f"Expression: {expression}, expression type: {type(expression)}"
            )
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[-1])
        return f"quantile({percentile / 100:g}, {query_parts})", other_tags

    @staticmethod
    def _series_func(serializer, expression, func):
        query_parts, other_tags = serializer._prepare_expr_query(expression.args[-1])
        args = ""
        if len(expression.args) > 2:
            labels = expression.args[1]
            if isinstance(labels, list):
                name_label = other_tags.get(GrafanaSystemTags.NameLabel, "__name__")
                labels = [
                    f'"{name_label}"' if ExprFuncSerializer.serialize_arg(label) == "sensor" else label
                    for label in labels
                ]
            args = ExprFuncSerializer.serialize_arg(labels)
        return f"{func} by({args}) ({query_parts})", other_tags


##################################################################


class GrafanaSerializerBase(SerializerBase):
    def __init__(self, tag_postprocessor=None):
        super().__init__()
        self.tag_postprocessor = tag_postprocessor
        self.template_tag_postprocessor = DollarTemplateTagPostprocessor()

    def _glob_to_regex(self, glob):
        regex = []
        for i, c in enumerate(glob):
            if c == "*" and (i == 0 or glob[i - 1] != "."):
                regex.append(".")
            regex.append(c)
        return "".join(regex)

    def _prepare_bin_op_expr_query(self, expression):
        assert (
            expression.args[0] in "+-*/|"
        ), f"Binary operation {expression.args[0]} is not supported. Expression: {expression}, expression type: {type(expression)}"
        left_query, left_tags = self._prepare_expr_query(expression.args[1])
        right_query, right_tags = self._prepare_expr_query(expression.args[2])
        left_tags.update(right_tags)

        operator_mapping = {"|": "or"}

        binary_operator = operator_mapping.get(expression.args[0], expression.args[0])

        return f"({left_query}) {binary_operator} ({right_query})", left_tags

    def _prepare_func_expr_query(self, expression):
        builders = {
            "alias": lambda expression: ExprFuncSerializer.alias_expr_builder(self, expression),
            "constant_line": lambda expression: (str(expression.args[1]), {}),
            "top_avg": lambda expression: ExprFuncSerializer.topk_expr_builder(self, expression),
            "top_max": lambda expression: ExprFuncSerializer.topk_expr_builder(self, expression),
            "top_min": lambda expression: ExprFuncSerializer.topk_expr_builder(self, expression),
            "bottom_min": lambda expression: ExprFuncSerializer.bottomk_expr_builder(self, expression),
            "moving_avg": lambda expression: ExprFuncSerializer.moving_avg(self, expression),
            "derivative": lambda expression: ExprFuncSerializer.derivative(self, expression),
            "sign": lambda expression: ExprFuncSerializer.sign(self, expression),
            "drop_below": lambda expression: ExprFuncSerializer.drop_below(self, expression),
            "drop_above": lambda expression: ExprFuncSerializer.drop_above(self, expression),
            "series_avg": lambda expression: ExprFuncSerializer.series_avg(self, expression),
            "series_max": lambda expression: ExprFuncSerializer.series_max(self, expression),
            "series_min": lambda expression: ExprFuncSerializer.series_min(self, expression),
            "series_sum": lambda expression: ExprFuncSerializer.series_sum(self, expression),
            "series_percentile": lambda expression: ExprFuncSerializer.series_percentile(self, expression),
        }
        builder = builders.get(expression.args[0])
        if builder is None:
            raise NotImplementedError(
                f"Function {expression.args[0]} is not supported. Expression: {expression}, expression type: {type(expression)}"
            )
        return builder(expression)

    def _prepare_expr_query(self, expression):
        if issubclass(type(expression), int):
            return expression, {}
        if issubclass(type(expression), str):
            return expression, {}
        if issubclass(type(expression), float):
            return expression, {}
        if issubclass(type(expression), Sensor):
            query_parts, other_tags = self._prepare_sensor_query(expression)
            query = f"{{{', '.join(query_parts)}}}"
            if GrafanaSystemTags.Rate in other_tags:  # cthulhu fhtagn
                if GrafanaSystemTags.MultipleSensors in other_tags:
                    query = (
                        f'rate(label_replace({query}, "{SensorNameLabel}", "$1", "__name__", "(.*)")'
                        f'[$__rate_interval:])')
                    other_tags[GrafanaSystemTags.NameLabel] = SensorNameLabel
                else:
                    query = f'rate({query}[$__rate_interval])'
            return query, other_tags
        assert issubclass(
            type(expression), MonitoringExpr
        ), f"Expression can be either Sensor or MonitoringExpression. Expression: {expression}, expression type: {type(expression)}"
        if issubclass(type(expression), PlainMonitoringExpr):
            raise NotImplementedError(
                f"Plain monitoring expression {expression.serialize()!r} cannot be "
                "translated to a Grafana/Prometheus query"
            )
        # Gaps are filled only in the displayed series, so functions and operators would still get them as input.
        if (
            expression.node_type != MonitoringExpr.NodeType.Terminal
            and expression.args[0] != "alias"
            and any(arg.get_tags().get(SystemFields.NanAsZero) for arg in expression.args if hasattr(arg, "get_tags"))
        ):
            raise NotImplementedError(
                f"Tag nan_as_zero is not supported inside {expression.args[0]}. "
                f"Expression: {expression}, expression type: {type(expression)}"
            )
        if expression.node_type == MonitoringExpr.NodeType.BinaryOp:
            return self._prepare_bin_op_expr_query(expression)
        if expression.node_type == MonitoringExpr.NodeType.Terminal:
            return self._prepare_expr_query(expression.args[0])
        if expression.node_type == MonitoringExpr.NodeType.Func:
            return self._prepare_func_expr_query(expression)
        assert False, f"This should be unreachable. Expression: {expression}, expression type: {type(expression)}"

    def _prepare_sensor_query(self, sensor):
        if not issubclass(type(sensor), Sensor):
            raise Exception(f"Cannot serialize cell content of type {type(sensor)}")

        tags = list(sensor.get_tags().items())
        sensor_name = sensor.sensor

        if self.tag_postprocessor is not None:
            tags, _ = self.tag_postprocessor.postprocess(tags, sensor_name)

        tags, _ = self.template_tag_postprocessor.postprocess(tags, sensor_name)

        string_tags = []
        other_tags = {}
        for k, v in tags:
            if k == sensor.sensor_tag_name:
                continue

            if isinstance(k, str):
                string_tags.append((k, v))
            elif isinstance(k, GrafanaTag):
                string_tags.append((str(k), v))
            else:
                other_tags[k] = v

        query_parts = []
        for k, v in string_tags:
            negate = False
            regex = False
            while not isinstance(v, str):
                if v == SystemFields.All:
                    v = ".+"
                    regex = True
                elif v == SystemFields.Aggr:
                    v = ""
                elif isinstance(v, NotEquals):
                    v = v.value
                    negate = True
                elif isinstance(v, Regex):
                    v = v.value
                    regex = True
                else:
                    assert False, f"Could not dispatch tag `{k}` with value `{v}` of type `{type(v)}`"

            if not regex:
                v = self._glob_to_regex(v)

            if k == "__name__" and ("|" in v or ".*" in v or ".+" in v):
                other_tags[GrafanaSystemTags.MultipleSensors] = True

            if negate:
                query_parts.append(f'{k}!~"{v}"')
            else:
                query_parts.append(f'{k}=~"{v}"')

        return (query_parts, other_tags)


class GrafanaDictSerializer(GrafanaSerializerBase):
    BOARD_WIDTH = 24
    DEFAULT_ROW_HEIGHT = 6

    def __init__(self, datasource, tag_postprocessor=None):
        self.datasource = datasource
        super().__init__(tag_postprocessor)
        self.vertical_offset = 0
        self.panels = []
        self.default_row_height = self.DEFAULT_ROW_HEIGHT
        self.row_heights = []

    def on_options(self, options):
        self.__dict__.update(options.get("grafana", {}))

    def on_cell_content(self, content):
        if issubclass(type(content), Text):
            return {
                "type": "text",
                "options": {
                    "content": content.text.strip().replace("<EOLN>", "<br>"),
                    "mode": "markdown",
                },
            }

        if issubclass(type(content), Title):
            return {
                "type": "text",
                "options": {
                    "content": "<h2>{}</h2>".format(content.title),
                    "mode": "markdown",
                },
            }

        sensors = []
        if issubclass(type(content), Sensor) or issubclass(type(content), MonitoringExpr):
            sensors = [content]
        elif issubclass(type(content), MultiSensor):
            sensors = content.sensors
        else:
            raise Exception(f"Cannot serialize cell content of type {type(content)}")

        try:
            stack = False
            targets = []
            series_list = []
            ref_id_counter = ord('A')
            for sensor in sensors:
                query, other_tags = self._prepare_expr_query(sensor)
                if SystemFields.QueryTransformation in other_tags:
                    query = other_tags[SystemFields.QueryTransformation].format(query=query)
                # TODO: Support different stacking options for different sensors.
                if SystemFields.Stack in other_tags:
                    stack = other_tags[SystemFields.Stack]

                axis = other_tags.get(SystemFields.Axis, SystemFields.LeftAxis)
                unit = None
                if SystemFields.Unit in other_tags:
                    unit_value, unit_axis = other_tags[SystemFields.Unit]
                    if unit_axis == axis:
                        unit = unit_value

                min_value, max_value = None, None
                if SystemFields.Range in other_tags:
                    min_val, max_val, range_axis = other_tags[SystemFields.Range]
                    if range_axis == axis:
                        min_value, max_value = min_val, max_val

                target = {
                    "datasource": self.datasource,
                    "expr": query,
                    "refId": chr(ref_id_counter),
                }
                if SystemFields.LegendFormat in other_tags:
                    value = other_tags[SystemFields.LegendFormat]
                    value = value.replace(SensorTemplate, "{{__name__}}")
                    target["legendFormat"] = value

                targets.append(target)
                sensor_stack_override = other_tags.get(SystemFields.SensorStackOverride, None)

                series_info = {
                    "refId": target["refId"],
                    "axis": axis,
                    "unit": unit,
                    "min": min_value,
                    "max": max_value,
                    "nan_as_zero": other_tags.get(SystemFields.NanAsZero, False),
                    "sensor_stack_override": sensor_stack_override,
                }
                series_list.append(series_info)
                ref_id_counter += 1
        except NotImplementedError as e:
            logger.warning(e)
            return {
                "type": "text",
                "options": {
                    "content": "<h2>Not Supported</h2>",
                    "mode": "markdown",
                },
            }

        fieldConfig = {
            "defaults": {
                "unit": "short",
                "custom": {}
            },
            "overrides": []
        }

        for series_info in series_list:
            properties = []
            if series_info["axis"] == SystemFields.RightAxis:
                properties.append({"id": "custom.axisPlacement", "value": "right"})

            if series_info["unit"] is not None:
                properties.append({"id": "unit", "value": monitoring_to_grafana_unit(series_info["unit"])})
            if series_info["min"] is not None:
                properties.append({"id": "min", "value": series_info["min"]})
            if series_info["max"] is not None:
                properties.append({"id": "max", "value": series_info["max"]})
            if series_info["nan_as_zero"]:
                # Grafana turns missing points of a time series into nulls and draws nulls as "noValue".
                properties.append({"id": "noValue", "value": "0"})

            if series_info["sensor_stack_override"] is not None:
                stack_mode = "normal" if series_info["sensor_stack_override"] else "none"
                properties.append({
                    "id": "custom.stacking",
                    "value": {
                        "mode": stack_mode
                    }
                })
                if not series_info["sensor_stack_override"]:
                    properties.append({
                        "id": "custom.fillOpacity",
                        "value": 0,
                    })

            if properties:
                override = {
                    "matcher": {"id": "byFrameRefID", "options": series_info["refId"]},
                    "properties": properties
                }
                fieldConfig["overrides"].append(override)

        if stack:
            fieldConfig["defaults"]["custom"].update({
                "stacking": {
                    "group": "A",
                    "mode": "normal",
                },
                "fillOpacity": 100,
            })

        result = {
            "datasource": self.datasource,
            "type": "timeseries",
            "targets": targets,
            "fieldConfig": fieldConfig,
        }

        return result

    def on_cell(self, cell, content):
        content["title"] = cell.title

        if content["type"] == "text":
            return content

        custom_settings = content["fieldConfig"]["defaults"]["custom"]
        if cell.yaxis_to_label:
            if SystemFields.LeftAxis in cell.yaxis_to_label:
                custom_settings["axisLabel"] = cell.yaxis_to_label[SystemFields.LeftAxis]
            for override in content["fieldConfig"].get("overrides", []):
                for prop in override.get("properties", []):
                    if prop["id"] == "custom.axisPlacement" and prop["value"] == "right":
                        if SystemFields.RightAxis in cell.yaxis_to_label:
                            override["properties"].append({
                                "id": "custom.axisLabel",
                                "value": cell.yaxis_to_label[SystemFields.RightAxis]
                            })

        # By default, the legend in grafana is displayed.
        if "hideFrom" not in custom_settings:
            custom_settings["hideFrom"] = {}
        custom_settings["hideFrom"]["legend"] = not cell.display_legend

        return content

    def on_row(self, row, cells):
        self.row_heights.append(row.height)
        return cells

    def on_rowset(self, rowset, rows):
        assert len(rows) == len(self.row_heights)

        max_len = max(len(row) for row in rows)
        width = self.BOARD_WIDTH // max_len

        if rowset.expandable:
            row_header = {
                "gridPos": {
                    "h": 1,
                    "w": self.BOARD_WIDTH,
                    "x": 0,
                    "y": self.vertical_offset
                },
                "type": "row",
            }
            if rowset.name is not None:
                row_header["title"] = rowset.name
            self.panels.append(row_header)
            self.vertical_offset += 1

        def _get_grid_pos(i, x_shift, height):
            return dict(x=x_shift + i * width, y=self.vertical_offset, w=width, h=height)

        for row, specified_height in zip(rows, self.row_heights):
            row_height = specified_height if specified_height is not None else self.default_row_height
            x_shift = (self.BOARD_WIDTH - len(row) * width) // 2
            for i, cell in enumerate(row):
                cell["gridPos"] = _get_grid_pos(i, x_shift, row_height)
                self.panels.append(cell)
            self.vertical_offset += row_height

        self.row_heights = []

        return rows

    def dashboard_parameters_to_dict(self, parameters):
        result = []
        for parameter in parameters:
            if parameter["backends"] and "grafana" not in parameter["backends"]:
                continue
            dct = {
                "name": parameter["name"],
                "label": parameter["title"],
            }
            for arg in parameter.get("args", []):
                if isinstance(arg, GrafanaTextboxDashboardParameter):
                    dct.update(arg.dict)
            result.append(dct)
        return result

    def on_dashboard(self, dashboard: Dashboard, rowsets):
        result = {
            "panels": self.panels,
        }
        if dashboard.title is not None:
            result["title"] = dashboard.title
        if dashboard.dashboard_tags is not None:
            result["tags"] = dashboard.dashboard_tags
        if dashboard.parameters is not None:
            result["templating"] = {
                "list": self.dashboard_parameters_to_dict(dashboard.parameters)
            }
        elif self.template_tag_postprocessor.template_keys:
            keys = set()
            for k in self.template_tag_postprocessor.template_keys:
                if isinstance(k, str):
                    keys.add(k)
                elif isinstance(k, GrafanaTag):
                    keys.add(k.value)
            keys = sorted(keys)
            result["templating"] = {
                "list": [{
                    "name": k,
                    "label": k.capitalize().replace("_", " "),
                    **GrafanaTextboxDashboardParameter().dict,
                } for k in keys]
            }
        if len(dashboard.permissions) > 0:
            result["templating"]["permissions"] = []
            for permission in dashboard.permissions:
                permission_to_add = {
                    "permission": permission.permission,
                    "path": permission.path,
                    "cluster": permission.cluster,
                }
                if permission.ignore_paths is not None:
                    permission_to_add["ignorePaths"] = permission.ignore_paths
                result["templating"]["permissions"].append(permission_to_add)

        return result


# TODO: Change it to be similar to MonitoringDebugSerializer.
class GrafanaDebugSerializer(GrafanaSerializerBase):
    def __init__(self, tag_postprocessor=None):
        super().__init__(tag_postprocessor)

    def on_cell_content(self, content):
        if issubclass(type(content), Text):
            return break_long_lines_in_multiline_cell(content.text)

        if issubclass(type(content), Title):
            return break_long_lines_in_multiline_cell(content.title)

        query_parts, other_tags = self._prepare_expr_query(content)
        _, name = self.tag_postprocessor.postprocess(content.get_tags().items(), content.sensor)

        if other_tags.get(GrafanaSystemTags.Rate, False):
            query_parts.append("$rate=True")

        minValue, maxValue, axis = other_tags.get(SystemFields.Range, (None, None, None))
        if axis is not None and axis != SystemFields.LeftAxis:
            raise Exception("Grafana dashboard generator supports only left axis")
        if minValue is not None:
            query_parts.append(f"$min={minValue}")
        if maxValue is not None:
            query_parts.append(f"$max={maxValue}")

        if other_tags.get(SystemFields.Stack, False):
            query_parts.append("$stack=True")

        data = "\n".join(query_parts)
        return break_long_lines_in_multiline_cell(data)

    def on_row(self, row, cells):
        return cells


class GrafanaDashboardParser():
    def parse(self, panels, diff_format=False):
        rows = []
        last_y = -1

        for cell in panels:
            current_y = cell["gridPos"]["y"]
            if current_y != last_y:
                rows.append(([], []) if diff_format else [])
                last_y = current_y

            if cell["type"] != "timeseries":
                continue

            title, data = self._cell_from_json(cell)
            if diff_format:
                rows[-1][0].append(title)
                rows[-1][1].append(data)
            else:
                rows[-1].append(break_long_lines_in_multiline_cell(data))
        return rows

    def _cell_from_json(self, json):
        """Returns: (name, cell)"""
        grammar = lark.Lark(r'''
            %ignore " "

            start: expr | rate
            rate: "rate(" expr "[$__rate_interval])"
            !_op: "=" | "=~" | "!=" | "!~"
            label: /[\w]+/ _op (/"[^"]+"/| /""/)

            expr: "{" label ("," label) * "}"
        ''')

        class Visitor(lark.Visitor):
            def __init__(self):
                self.tags = []
                self.name = None

            def label(self, x):
                assert len(x.children) == 3
                lhs, op, rhs = map(str, x.children)
                if lhs == "__name__":
                    self.name = rhs
                self.tags.append(lhs + op + rhs)

            def rate(self, x):
                self.tags.append("$rate=True")

        assert len(json["targets"]) == 1
        expr = json["targets"][0]["expr"]
        visitor = Visitor()
        visitor.visit(grammar.parse(expr))
        tags = visitor.tags
        assert visitor.name is not None

        config = json.get("fieldConfig", {}).get("defaults", {})
        if "min" in config:
            tags.append(f'$min={config["min"]}')
        if "max" in config:
            tags.append(f'$max={config["max"]}')
        if config.get("custom", {}).get("stacking", {}).get("mode") == "normal":
            tags.append("$stack=True")

        return (visitor.name, "\n".join(visitor.tags))
