import pytest

from tests.unit.test_model_routing import configured, router


@pytest.mark.parametrize("tier", ["low", "medium", "high", "xhigh"])
def test_ordinary_reasoning_levels_inside_approved_envelope_remain_model_eligible(
    tier: str,
) -> None:
    config = configured()
    model = config.catalog.models[0].model_copy(update={"tier": tier, "reasoning": tier})
    facts = config.tasks[0].model_copy(
        update={"complexity": "routine", "work_type": "documentation"}
    )
    config = config.model_copy(
        update={
            "tasks": (facts,),
            "catalog": config.catalog.model_copy(update={"models": (model,)}),
        }
    )
    service, _, _, _, req = router(config)
    result = service.route(req)
    assert result.constrained_candidate and result.constrained_candidate.reasoning == tier
    assert result.candidates[0].envelope_eligible
    assert result.selected_profile is None  # Model permission never supplies funding permission.


def test_missing_duration_is_not_assumed_to_be_zero() -> None:
    config = configured()
    models = tuple(
        model.model_copy(
            update={
                "roles": tuple(r.model_copy(update={"duration_minutes": None}) for r in model.roles)
            }
        )
        for model in config.catalog.models
    )
    config = config.model_copy(
        update={"catalog": config.catalog.model_copy(update={"models": models})}
    )
    service, _, _, _, req = router(config)
    result = service.route(req)
    assert result.constrained_candidate is None
    assert all("duration_unknown" in c.reasons for c in result.candidates)


def test_rev_floor_is_independent_of_dev_and_still_applies_under_quota_pressure() -> None:
    config = configured()
    economy = config.catalog.models[1]
    economy = economy.model_copy(
        update={
            "roles": tuple(
                r.model_copy(update={"quality": 89}) if r.role == "REV" else r
                for r in economy.roles
            )
        }
    )
    config = config.model_copy(
        update={
            "catalog": config.catalog.model_copy(
                update={"models": (config.catalog.models[0], economy)}
            )
        }
    )
    service, auth, _, resources, req = router(config)
    assert auth.manifest
    dev_permission = auth.manifest.tasks[0]
    auth.manifest = auth.manifest.model_copy(
        update={"tasks": (dev_permission, dev_permission.model_copy(update={"role": "REV"}))}
    )
    req = req.model_copy(update={"role": "REV", "manifest_hash": auth.manifest.digest})
    resources.used = 92.0
    result = service.route(req)
    assert result.constrained_candidate is None
    assert [c.profile.id for c in result.candidates] == ["preferred"]
