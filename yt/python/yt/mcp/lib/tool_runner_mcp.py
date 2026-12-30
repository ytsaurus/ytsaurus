import json
import logging
import os
import typing

from mcp.server.fastmcp import FastMCP, Context
from mcp.types import TextContent, ToolAnnotations
from mcp.server.fastmcp.utilities.func_metadata import ArgModelBase
from pydantic import Field, create_model
from pydantic.fields import _Unset
from typing import Annotated, Optional, Union, List, Dict, Any

import yt.wrapper as yt
from yt.wrapper.response_stream import EmptyResponseStream, ResponseStream

import yt.mcp as yt_mcp


class YTToolRunnerMCP:
    _PUBLIC_CLUSTERS = ()
    _DISALLOWED_CLUSTERS: set = set()

    def helper_get_public_clusters(self, delimeter: Optional[str] = None, template: Optional[str] = None) -> Union[List[str], str]:
        if delimeter:
            if template:
                return delimeter.join(map(lambda s: template.format(s), self._PUBLIC_CLUSTERS))
            else:
                return delimeter.join(self._PUBLIC_CLUSTERS)
        elif template:
            return ", ".join(map(lambda s: template.format(s), self._PUBLIC_CLUSTERS))
        else:
            return self._PUBLIC_CLUSTERS

    def helper_get_disallowed_clusters(self) -> List[str]:
        return list(self._DISALLOWED_CLUSTERS)

    def helper_check_cluster_allowed(self, cluster: str):
        if cluster and cluster.strip().lower() in self._DISALLOWED_CLUSTERS:
            raise ValueError(
                "Access to cluster '{}' is forbidden by MCP server policy.".format(cluster)
            )

    def helper_get_yt_client(self, cluster, request_context: Context) -> yt.YtClient:
        self.helper_check_cluster_allowed(cluster)
        if self._yt_token:
            yt_client = yt.YtClient(cluster, token=self._yt_token)
        else:
            yt_client = yt.YtClient(cluster)
        return yt_client

    def __init__(self, name=None):
        self._name = name or "YTMCPServer"
        self._tools: List["yt_mcp.lib.tools.helpers.YTToolBase"] = []
        self._logger = logging.getLogger(__name__)
        self._yt_token = None
        self._rw_mode = False

    def configure_server(self, rw_mode=False):
        self._rw_mode = rw_mode

    def configure_disallowed_clusters_from_env(self, disabled_clusters: Optional[List[str]] = None):
        result = set()
        if disabled_clusters is not None:
            result.update(c.strip().lower() for c in disabled_clusters if c.strip())
        raw = os.environ.get("YT_MCP_DISALLOWED_CLUSTERS", "")
        if raw.strip():
            result.update(c.strip().lower() for c in raw.split(",") if c.strip())
        self._DISALLOWED_CLUSTERS = result

    def attach_tools(self, tools: List["yt_mcp.lib.tools.helpers.YTToolBase"], variants: List[Dict[str, Any]] = None):
        for tool in tools:
            tool.set_runner(self)

            cloned_tools = tool._clone_by_variants()
            if variants:
                for variant in variants:
                    if variant:
                        tool_description, _ = tool._get_tool_description()
                        cloned_tools.extend(tool._clone_by_dict(variant["tools"][tool_description.name]))

            if cloned_tools:
                self._tools.extend(cloned_tools)
            else:
                self._tools.append(tool)

    def configure_yt(self, token_file=None):
        if os.environ.get("MCP_YT_TOKEN"):
            self._yt_token = os.environ["MCP_YT_TOKEN"]
            self._logger.debug("Use YT token from env MCP_YT_TOKEN")
        elif token_file:
            with open(token_file, "r") as fh:
                self._yt_token = fh.read().strip()
                self._logger.debug(f"Use YT token from file {token_file}")
        else:
            self._logger.debug("Use YT token from YT client (default)")

    def configure_logging(self, level, file_name):
        logging.basicConfig(
            filename=file_name,
            level=level,
            format="%(asctime)s - %(levelname)s - %(name)s - %(message)s",
        )

    def return_text(self, text):
        return TextContent(type="text", text=text)

    def return_table(self, rows, *, total_rows, limit, offset):
        return {"total_rows": total_rows, "limit": limit, "offset": offset, "table_content": list(rows)}

    @staticmethod
    def _structured_rows(data):
        if isinstance(data, yt.yson.yson_types.YsonList):
            for item in data:
                row = yt.yson.convert.yson_to_json(item)
                if isinstance(row, dict) and "$value" in row and "$attributes" in row:
                    row = {"item_value": row["$value"], "item_attributes": row["$attributes"]}
                yield row
        else:
            yield from data

    def return_structured(self, data, *, metadata=None):
        if isinstance(data, (ResponseStream, EmptyResponseStream)):
            data = data.read().decode("utf-8", errors="replace")
        elif isinstance(data, (yt.format.RowsIterator, typing.Iterator, yt.yson.yson_types.YsonList)):
            data = list(self._structured_rows(data))
        if metadata is not None:
            data = {"meta": metadata, "rows": data}
        return TextContent(type="text", text=json.dumps(data, default=repr))

    def _add_tool_to_mcp(self, mcp: FastMCP, tool: "yt.mcp.lib.tools.helpers.YTToolBase"):
        tool_description, tool_params = tool._get_tool_description()

        def handler(context: Context, *args, **kwargs):
            return tool.on_handle_request(request_context=context, *args, **kwargs)

        mcp.add_tool(
            fn=handler,
            name=tool_description.name,
            description=tool_description.description,
        )

        args_fields = {}
        for param in tool_params:
            field = Field(
                default=param.default,
                name=param.name,
                description=param.description or _Unset,
                examples=param.examples or _Unset,
            )
            args_fields[param.name] = Annotated[param.field_type or str, field]

        args_model = create_model(
            f"Tool{tool_description.name.capitalize()}Arguments",
            __base__=ArgModelBase,
            **args_fields
        )

        mcp_tool = mcp._tool_manager.get_tool(tool_description.name)
        mcp_tool.fn_metadata.arg_model = args_model
        mcp_tool.parameters = args_model.model_json_schema()

        if tool._is_mutable():
            mcp_tool.annotations = ToolAnnotations(readOnlyHint=False, destructiveHint=True)
        else:
            mcp_tool.annotations = ToolAnnotations(readOnlyHint=True, destructiveHint=False)

    def start(self, transport="stdio"):
        mcp = FastMCP(self._name, log_level="ERROR")

        for tool in self._tools:
            self._add_tool_to_mcp(mcp, tool)

        mcp.run(transport)
