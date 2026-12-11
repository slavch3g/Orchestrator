"""Deterministic exact-candidate and route gates, outside model instructions."""

from datetime import datetime
from pathlib import Path

from orchestrator.domain.github import (
    CIRun,
    CredentialScope,
    GitHubGrant,
    PullRequest,
    ReviewEvidence,
    RoutePlan,
    SquashEvidence,
)
from orchestrator.domain.intake import ORCHESTRATOR_PROJECT, ORCHESTRATOR_REPOSITORY

REQUIRED_JOBS = frozenset({"quality", "tests (3.12.16)", "tests (3.15)"})


class GitHubRejected(ValueError):
    """No consequential operation is eligible; preserve checkpoint and evidence."""


def fresh(observed: datetime, now: datetime) -> None:
    if (
        now.tzinfo is None
        or now.utcoffset() is None
        or not 0 <= (now - observed).total_seconds() <= 60
    ):
        raise GitHubRejected("missing/stale/future GitHub observation")


def validate_route(route: RoutePlan, identifier: str) -> None:
    if (
        route.head_branch in {"main", "develop"}
        or route.base_branch == "main"
        or route.kind == "release"
    ):
        raise GitHubRejected("permanent/release writes unsupported in restricted pilot")
    if route.head_branch == route.base_branch:
        raise GitHubRejected("source and target must differ")
    if route.kind == "flat" and route.task_kind == "nested":
        raise GitHubRejected("nested tasks cannot be flattened")
    if route.kind == "flat" and (route.parent_branch is not None or route.parent_issue is not None):
        raise GitHubRejected("flat route cannot carry nested parent scope")
    if route.mode == "autonomous" and (
        route.kind != "flat"
        or route.risk != "low"
        or route.task_kind != "ordinary"
        or route.parent_branch is not None
        or route.parent_issue is not None
    ):
        raise GitHubRejected("unsupported nested or exceptional autonomous route")
    if route.kind != "batch" and not route.head_branch.startswith(identifier.lower() + "-"):
        raise GitHubRejected("source branch must bind exact issue")
    upstream = route.base_branch == "develop" or route.base_branch.startswith("batch/")
    if route.kind == "flat" and not upstream:
        raise GitHubRejected("flat route must target approved develop/batch")
    if route.kind == "child" and (
        route.mode != "supervised"
        or route.parent_issue is None
        or route.parent_issue.identifier == identifier
        or route.parent_branch is None
        or not route.parent_branch.startswith(route.parent_issue.identifier.lower() + "-")
        or route.parent_branch != route.base_branch
        or route.upstream_branch is None
        or not (route.upstream_branch == "develop" or route.upstream_branch.startswith("batch/"))
        or route.parent_branch in {"main", "develop"}
    ):
        raise GitHubRejected("manual child requires explicit parent/upstream provenance")
    if route.kind in {"parent", "batch"}:
        if route.mode != "supervised" or not all(
            (
                route.all_children_integrated,
                route.full_regression_passed,
                route.final_independent_review,
            )
        ):
            raise GitHubRejected("final parent/batch integration gates incomplete")
        if route.kind == "parent" and (
            route.head_branch != route.parent_branch
            or route.base_branch != route.upstream_branch
            or not upstream
        ):
            raise GitHubRejected("parent must target its approved upstream")
        if route.kind == "batch" and (
            not route.head_branch.startswith("batch/") or route.base_branch != "develop"
        ):
            raise GitHubRejected("batch route mismatch")


def validate_grant(grant: GitHubGrant, action: str, now: datetime) -> None:
    if now.tzinfo is None or now.utcoffset() is None:
        raise GitHubRejected("timezone-aware current time required")
    if (
        grant.project_id != ORCHESTRATOR_PROJECT
        or grant.repository != ORCHESTRATOR_REPOSITORY
        or action not in grant.actions
        or not grant.valid_from <= now < grant.expires_at
        or (action != "recover" and not grant.content_authorization_current)
        or not Path(grant.worktree).is_absolute()
        or not 0 < (grant.expires_at - grant.valid_from).total_seconds() <= 1800
    ):
        raise GitHubRejected("missing/current scoped GitHub authority required")
    validate_route(grant.route, grant.identity.identifier)
    if action == "squash" and grant.actor_role not in {"REV", "CONTROL"}:
        raise GitHubRejected("DEV cannot self-integrate")


def validate_credentials(
    scope: CredentialScope, grant: GitHubGrant, action: str, now: datetime
) -> None:
    fresh(scope.observed_at, now)
    required = {"metadata:read", "contents:read", "pull_requests:read"}
    if action == "open_pr":
        required.add("pull_requests:write")
    if action in {"squash", "cleanup"}:
        required.add("contents:write")
    if action == "squash":
        required.add("pull_requests:write")
    if (
        scope.repository != grant.repository
        or scope.subject != grant.credential_subject
        or not scope.repository_only
        or not scope.expires_at > now
        or not required <= scope.permissions
    ):
        raise GitHubRejected("credentials are not current and scoped to approved repository/action")


def validate_pr(pr: PullRequest, grant: GitHubGrant, now: datetime) -> None:
    fresh(pr.observed_at, now)
    if (
        pr.repository != grant.repository
        or pr.head_repository != grant.repository
        or (grant.pr_number is not None and pr.number != grant.pr_number)
        or (pr.head_branch, pr.base_branch, pr.head_sha, pr.base_sha)
        != (grant.route.head_branch, grant.route.base_branch, grant.head_sha, grant.base_sha)
        or (grant.route_revision is not None and pr.route_revision != grant.route_revision)
    ):
        raise GitHubRejected("PR repository/target/head/base/route mismatch")


def validate_checks(
    runs: tuple[CIRun, ...], review: ReviewEvidence, pr: PullRequest, now: datetime
) -> None:
    expected = (pr.repository, pr.number, pr.head_branch, pr.base_branch, pr.route_revision)
    if (
        review.repository,
        review.pr_number,
        review.head_branch,
        review.base_branch,
        review.route_revision,
    ) != expected:
        raise GitHubRejected("stale review route")
    fresh(review.observed_at, now)
    if (
        not review.independent
        or review.verdict != "PASS"
        or not pr.route_changed_at <= review.reviewed_at <= now
    ):
        raise GitHubRejected("current independent REV PASS required")
    for record, role in ((review.dev, "DEV"), (review.rev, "REV")):
        if (
            record.role != role
            or record.operation != "attempt"
            or record.outcome != "passed"
            or record.candidate_sha != pr.head_sha
            or record.base_sha != pr.base_sha
        ):
            raise GitHubRejected("exact passed DEV/REV records required")
    if review.dev.attempt_id == review.rev.attempt_id:
        raise GitHubRejected("review cannot be the DEV attempt")
    if {r.event for r in runs} != {"push", "pull_request"} or len(runs) != 2:
        raise GitHubRejected("fresh push and parent-target PR CI required")
    for run in runs:
        fresh(run.observed_at, now)
        if (
            run.repository,
            run.pr_number,
            run.head_branch,
            run.base_branch,
            run.route_revision,
        ) != expected or (run.head_sha, run.base_sha) != (pr.head_sha, pr.base_sha):
            raise GitHubRejected("stale CI route/head/base")
        names = [j.name for j in run.jobs]
        if (
            len(names) != len(set(names))
            or not REQUIRED_JOBS <= set(names)
            or any(j.status != "completed" or j.conclusion != "success" for j in run.jobs)
            or not pr.route_changed_at <= run.completed_at <= now
            or (run.event == "pull_request" and not run.route_guard_passed)
        ):
            raise GitHubRejected("required exact-head CI/route gates incomplete")


def validate_squash(evidence: SquashEvidence, pr: PullRequest, now: datetime) -> None:
    fresh(evidence.observed_at, now)
    if (
        (
            evidence.repository,
            evidence.pr_number,
            evidence.source_branch,
            evidence.target_branch,
            evidence.head_sha,
            evidence.base_sha,
            evidence.merge_sha,
        )
        != (
            pr.repository,
            pr.number,
            pr.head_branch,
            pr.base_branch,
            pr.head_sha,
            pr.base_sha,
            pr.merge_sha,
        )
        or evidence.merge_parent_sha != pr.base_sha
        or evidence.head_tree_sha != evidence.merge_tree_sha
        or not evidence.target_contains_merge
    ):
        raise GitHubRejected("squash content/parent/target provenance mismatch")
