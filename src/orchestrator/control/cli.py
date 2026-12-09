"""Loopback-only local HTTP development entry point."""

import uvicorn


def main() -> None:
    uvicorn.run("orchestrator.control.http:create_app", factory=True, host="127.0.0.1", port=8000)
