"""Explicit authenticated hosted API factory; no default wiring or activation."""

from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import SecretStr

from orchestrator.application.control import (
    ControlDenied,
    ControlSafety,
    ControlService,
    ReplayDenied,
    WorkerRequirements,
)
from orchestrator.application.model_routing import RoutingConfigurationSource
from orchestrator.control.auth import BearerAuthenticator
from orchestrator.domain.control import (
    ControlCommand,
    ControlEvent,
    ControlReply,
    ControlSnapshot,
    Principal,
)
from orchestrator.settings import PrivateDatabaseSettings


def create_hosted_app(service: ControlService, auth: BearerAuthenticator) -> FastAPI:
    app = FastAPI(
        title="Orchestrator authenticated control", docs_url=None, redoc_url=None, openapi_url=None
    )

    def principal(request: Request) -> Principal:
        if request.url.scheme != "https":
            raise HTTPException(400, "HTTPS required")
        header = request.headers.get("authorization", "")
        scheme, _, value = header.partition(" ")
        if scheme.lower() != "bearer" or not value or " " in value:
            raise HTTPException(401, "authentication required")
        try:
            return auth.authenticate(SecretStr(value))
        except ControlDenied:
            raise HTTPException(401, "authentication required") from None

    @app.exception_handler(ControlDenied)
    async def denied(request: Request, error: ControlDenied) -> JSONResponse:
        return JSONResponse(
            status_code=409 if isinstance(error, ReplayDenied) else 403,
            content={"detail": "command denied"},
        )

    @app.exception_handler(RequestValidationError)
    async def invalid(request: Request, error: RequestValidationError) -> JSONResponse:
        return JSONResponse(status_code=422, content={"detail": "invalid command"})

    @app.post("/v1/commands", response_model=ControlReply)
    def command(body: ControlCommand, request: Request) -> ControlReply:
        return service.execute(principal(request), body)

    @app.get("/v1/batches/{batch_id}", response_model=ControlSnapshot)
    def status(batch_id: UUID, request: Request) -> ControlSnapshot:
        return service.status(principal(request), batch_id)

    @app.get("/v1/batches/{batch_id}/evidence", response_model=tuple[ControlEvent, ...])
    def evidence(batch_id: UUID, request: Request) -> tuple[ControlEvent, ...]:
        return service.evidence(principal(request), batch_id)

    return app


def create_private_control_app(
    settings: "PrivateDatabaseSettings",
    auth: BearerAuthenticator,
    safety: "ControlSafety",
    routing_configuration: RoutingConfigurationSource | None = None,
    worker_requirements: WorkerRequirements | None = None,
) -> FastAPI:
    """Explicit server-only assembly; no migrations or worker/provider activation."""
    from collections.abc import AsyncIterator
    from contextlib import asynccontextmanager

    from orchestrator.persistence.control_events import PostgresControlStore
    from orchestrator.persistence.database import create_database_engine
    from orchestrator.persistence.routing import PostgresRoutingAuthority

    private = PrivateDatabaseSettings(database_url=settings.database_url, _env_file=None)
    engine = create_database_engine(private)
    service = ControlService(
        PostgresControlStore(engine),
        auth,
        safety,
        PostgresRoutingAuthority(engine).current_time,
        routing_configuration,
        worker_requirements,
    )
    app = create_hosted_app(service, auth)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            engine.dispose()

    app.router.lifespan_context = lifespan
    return app
