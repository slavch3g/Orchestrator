"""Liveness only. No database access, job dispatch or approval API."""

from fastapi import FastAPI

from orchestrator.domain.health import Health


def create_app() -> FastAPI:
    app = FastAPI(title="Orchestrator", version="0.1.0")

    @app.get("/healthz", response_model=Health)
    def health() -> Health:
        return Health()

    return app
