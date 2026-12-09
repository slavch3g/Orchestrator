"""Public liveness response; contains no execution state or configuration."""

from typing import Literal

from pydantic import BaseModel, ConfigDict


class Health(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal[1] = 1
    service: Literal["orchestrator"] = "orchestrator"
    status: Literal["ok"] = "ok"
