from yt.mcp.lib.tool_runner_mcp import YTToolRunnerMCP
from yt.mcp.lib.server import get_tools_groups

import argparse
import logging


_DEFAULT_GROUPS = ["common", "account", "admin", "flow"]


def get_app_args():
    parser = argparse.ArgumentParser(
        prog='YT MCP server',
    )
    parser.add_argument("--server-transport", type=str, default="stdio", choices=["stdio", "sse"])
    parser.add_argument("--log-file", type=str, default=None)
    parser.add_argument("--log-level", type=str, default="ERROR", choices=["INFO", "ERROR", "DEBUG"])
    parser.add_argument("--yt-token-file", type=str, default=None, help="Path to yt auth token")

    parser.add_argument(
        "--rw-mode", action="store_true", default=False,
        help=(
            "Enable write query operations and mutating tools (marked with _MUTABLE). "
            "WARNING: allows data mutations - default: read-only. "
            "Forbidden write paths are configurable via env MCP_YT_WRITE_FORBIDDEN_PREFIXES "
            "(default: //sys,//logs)."
        ),
    )
    parser.add_argument("--show-tools", action="store_true", default=False, help="Show tools and exit")
    parser.add_argument("--tools-common", action="store_const", const="common", default=None, help="Enable common tools")
    parser.add_argument("--tools-account", action="store_const", const="account", default=None, help="Enable account tools")
    parser.add_argument("--tools-admin", action="store_const", const="admin", default=None, help="Enable admin tools")
    parser.add_argument("--tools-flow", action="store_const", const="flow", default=None, help="Enable YT Flow tools")
    parser.add_argument("--tools-query-tracker", action="store_const", const="query_tracker", default=None, help="Enable query tracker tools (not included by default)")

    args = parser.parse_args()

    return args


def main():

    app_args = get_app_args()

    mcp_runner = YTToolRunnerMCP()

    mcp_runner.configure_logging(
        level=logging.getLevelName(app_args.log_level),
        file_name=app_args.log_file,
    )

    mcp_runner.configure_yt(
        token_file=app_args.yt_token_file,
    )

    mcp_runner.configure_server(rw_mode=app_args.rw_mode)
    mcp_runner.configure_disallowed_clusters_from_env()

    tools_groups = get_tools_groups()

    tools = []
    for group in [app_args.tools_common, app_args.tools_account, app_args.tools_admin, app_args.tools_query_tracker, app_args.tools_flow]:
        if group:
            tools.extend(tools_groups[group])
    if not tools:
        for group in _DEFAULT_GROUPS:
            tools.extend(tools_groups[group])

    # Filter out mutating tools unless --rw-mode is set (default = read-only).
    if not app_args.rw_mode:
        tools = [t for t in tools if not getattr(t, "_MUTABLE", False)]

    mcp_runner.attach_tools(tools)

    if app_args.show_tools:
        print("Tools:")
        for tool in mcp_runner._tools:
            print(f"- {tool._get_tool_description()[0].name} ({tool.__class__.__name__})")
        exit()

    mcp_runner.start(
        transport=app_args.server_transport,
    )


if __name__ == "__main__":
    main()
