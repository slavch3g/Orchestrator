"""Official MCP SDK boundary, deliberately unmounted until authenticated in LLM-15."""

from mcp.server import MCPServer


def create_mcp_server() -> MCPServer:
    return MCPServer("Orchestrator")
