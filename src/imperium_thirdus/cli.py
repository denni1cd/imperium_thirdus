"""Command-line entry point for the local MCP server."""

from __future__ import annotations

import argparse
from pathlib import Path

from .mcp_server import create_server, default_data_dir


def main() -> None:
    parser = argparse.ArgumentParser(prog="imperium-thirdus")
    parser.add_argument("command", choices=["mcp-stdio"])
    parser.add_argument("--data-dir", type=Path, default=default_data_dir())
    args = parser.parse_args()
    create_server(args.data_dir).run(transport="stdio")


if __name__ == "__main__":
    main()
