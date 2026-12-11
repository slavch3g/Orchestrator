"""Reviewed built-in policy catalog. New policy content requires a code review."""

from importlib.resources import files

from pydantic import ValidationError

from orchestrator.domain.policy import EngineeringPolicy, PolicyRejected

APPROVED_POLICY_HASH = "16728423d2197960f23404a23e6df50d11e0fea9b0daea8172393cf3507776be"


def validate_policy(policy: EngineeringPolicy) -> EngineeringPolicy:
    try:
        result = EngineeringPolicy.model_validate(policy.model_dump(warnings="none"))
        if result.digest != APPROVED_POLICY_HASH:
            raise PolicyRejected("policy_content_not_in_reviewed_catalog")
        return result
    except (ValidationError, TypeError, ValueError, AttributeError):
        raise PolicyRejected("invalid_or_weakened_engineering_policy") from None


def load_policy() -> EngineeringPolicy:
    try:
        data = files(__package__).joinpath("playbook-6.json").read_text(encoding="utf-8")
        return validate_policy(EngineeringPolicy.model_validate_json(data))
    except (OSError, ValidationError):
        raise PolicyRejected("approved_engineering_policy_unavailable") from None
