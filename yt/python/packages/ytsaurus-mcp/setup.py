PACKAGE_NAME = "ytsaurus-mcp"

MAJOR_VERSION = "0.1"


def main():
    from yt_setup.helpers import get_package_version

    from setuptools import setup

    version = get_package_version(MAJOR_VERSION)

    setup(
        name=PACKAGE_NAME,
        version=version,
        python_requires=">=3.10",
        entry_points={
            "console_scripts": [
                "mcp_yt_server = yt.mcp.bin.mcp_yt_server:main"
            ],
        },
        packages=["yt.mcp", "yt.mcp.lib", "yt.mcp.bin", "yt.mcp.lib.tools"],

        author="YTsaurus",
        author_email="dev@ytsaurus.tech",
        license="Apache 2.0",
        description="MCP server for YTsaurus client.",
        keywords="yt ytsaurus mcp server python client",

        long_description="Implements some YTsaurus methods via MCP",

        install_requires=[
            # mcp 2 replaced FastMCP with MCPServer.
            "mcp >= 1.7.1, < 2",
            "pydantic >= 2.10.4",
            "ytsaurus-client",
        ],
    )


if __name__ == "__main__":
    main()
