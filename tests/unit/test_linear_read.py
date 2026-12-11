from copy import deepcopy
from uuid import UUID, uuid4

import pytest

from orchestrator.domain.intake import ORCHESTRATOR_PROJECT
from orchestrator.integrations.linear_intake import IntakeRejected
from orchestrator.integrations.linear_read import GraphQLLinearReadClient


def wire_issue() -> dict[str, object]:
    return {
        "id": str(UUID(int=54)),
        "identifier": "LLM-54",
        "title": "Scoped intake",
        "description": None,
        "createdAt": "2026-12-10T10:00:00Z",
        "archivedAt": None,
        "project": {"id": str(ORCHESTRATOR_PROJECT)},
        "state": {"name": "Backlog", "type": "backlog"},
        "parent": None,
        "children": {"nodes": [], "pageInfo": {"hasNextPage": False, "endCursor": None}},
        "inverseRelations": {
            "nodes": [
                {"type": "blocks", "issue": {"id": str(UUID(int=7)), "identifier": "LLM-7"}},
                {"type": "related", "issue": {"id": str(UUID(int=11)), "identifier": "LLM-11"}},
            ],
            "pageInfo": {"hasNextPage": False, "endCursor": None},
        },
    }


class Transport:
    def __init__(self, response: object) -> None:
        self.response = response
        self.calls: list[tuple[str, dict[str, object]]] = []

    def query(self, document: str, variables: dict[str, object]) -> object:
        assert document.lstrip().startswith("query ")
        assert "mutation" not in document
        self.calls.append((document, variables))
        return deepcopy(self.response)


def test_native_response_maps_only_incoming_blockers_and_nullable_description() -> None:
    transport = Transport({"data": {"issue": wire_issue()}})
    result = GraphQLLinearReadClient(transport).issue(UUID(int=54))
    assert result is not None
    assert result.identity.identifier == "LLM-54"
    assert result.description == ""
    assert [item.identifier for item in result.dependencies] == ["LLM-7"]
    assert transport.calls[0][1] == {"id": str(UUID(int=54))}
    assert "inverseRelations" in transport.calls[0][0]
    assert "includeArchived: true" in transport.calls[0][0]


@pytest.mark.parametrize(
    "field", ["inverseRelations", "children", "project", "parent", "createdAt", "archivedAt"]
)
def test_missing_security_relevant_fields_are_not_defaulted(field: str) -> None:
    value = wire_issue()
    del value[field]
    with pytest.raises(IntakeRejected, match="invalid or incomplete"):
        GraphQLLinearReadClient(Transport({"data": {"issue": value}})).issue(UUID(int=54))


@pytest.mark.parametrize("field", ["inverseRelations", "children"])
def test_truncated_relationships_are_rejected(field: str) -> None:
    value = wire_issue()
    value[field] = {"nodes": [], "pageInfo": {"hasNextPage": True, "endCursor": "more"}}
    with pytest.raises(IntakeRejected, match="incomplete Linear relationship"):
        GraphQLLinearReadClient(Transport({"data": {"issue": value}})).issue(UUID(int=54))


@pytest.mark.parametrize(
    "response",
    [
        {"errors": [{"message": "source-private-diagnostic"}]},
        {"data": {"issue": wire_issue()}, "errors": [{"message": "source-private-diagnostic"}]},
        {"data": None},
        {"data": {"issue": {"description": "source-private-diagnostic"}}},
    ],
)
def test_graphql_partial_errors_are_denied_without_source_leak(response: object) -> None:
    with pytest.raises(IntakeRejected) as caught:
        GraphQLLinearReadClient(Transport(response)).issue(UUID(int=54))
    assert "source-private-diagnostic" not in str(caught.value)


@pytest.mark.parametrize("project", [None, {"id": str(uuid4())}])
def test_native_cross_project_response_is_rejected(project: object) -> None:
    value = wire_issue()
    value["project"] = project
    with pytest.raises(IntakeRejected, match="project mismatch"):
        GraphQLLinearReadClient(Transport({"data": {"issue": value}})).issue(UUID(int=54))


def test_unknown_native_issue_is_none_and_backlog_is_scoped_and_paginated() -> None:
    assert GraphQLLinearReadClient(Transport({"data": {"issue": None}})).issue(UUID(int=54)) is None
    transport = Transport(
        {
            "data": {
                "issues": {
                    "nodes": [wire_issue()],
                    "pageInfo": {"hasNextPage": True, "endCursor": "next"},
                }
            }
        }
    )
    client = GraphQLLinearReadClient(transport)
    page = client.backlog(ORCHESTRATOR_PROJECT, first=2, after="prior")
    assert page.next_cursor == "next"
    document, variables = transport.calls[0]
    assert variables == {"project": str(ORCHESTRATOR_PROJECT), "first": 2, "after": "prior"}
    assert 'type: { eq: "backlog" }' in document
    assert "project: { id: { eq: $project } }" in document
    with pytest.raises(IntakeRejected):
        client.backlog(uuid4(), first=2, after=None)
    assert len(transport.calls) == 1


@pytest.mark.parametrize(
    "page_info",
    [
        {"hasNextPage": True, "endCursor": None},
        {"hasNextPage": True, "endCursor": "prior"},
        {"hasNextPage": True, "endCursor": ""},
        {"hasNextPage": "false", "endCursor": None},
    ],
)
def test_invalid_backlog_pagination_fails_closed(page_info: object) -> None:
    transport = Transport({"data": {"issues": {"nodes": [], "pageInfo": page_info}}})
    with pytest.raises(IntakeRejected):
        GraphQLLinearReadClient(transport).backlog(ORCHESTRATOR_PROJECT, first=2, after="prior")
