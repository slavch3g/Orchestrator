"""Linear GraphQL read queries and strict normalization, with injected transport."""

from typing import Protocol
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError

from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    BacklogPage,
    IssueIdentity,
    LinearIssue,
)
from orchestrator.integrations.linear_intake import IntakeRejected

# Only fixed queries are sent. Transport authentication/HTTP lifecycle is owned
# by the caller; no mutation, approval or credential acquisition is exposed here.
_FIELDS = """
  id identifier title description createdAt archivedAt
  project { id } state { name type } parent { id }
  children(first: 250, includeArchived: true) {
    nodes { id } pageInfo { hasNextPage endCursor }
  }
  inverseRelations(first: 250) {
    nodes { type issue { id identifier } }
    pageInfo { hasNextPage endCursor }
  }
"""
_ISSUE_QUERY = "query IntakeIssue($id: String!) { issue(id: $id) { " + _FIELDS + " } }"
_BACKLOG_QUERY = (
    """
query IntakeBacklog($project: ID!, $first: Int!, $after: String) {
  issues(first: $first, after: $after,
    filter: { project: { id: { eq: $project } }, state: { type: { eq: "backlog" } } }) {
    nodes { """
    + _FIELDS
    + """ }
    pageInfo { hasNextPage endCursor }
  }
}
"""
)


class LinearQueryTransport(Protocol):
    def query(self, document: str, variables: dict[str, object]) -> object: ...


class _WireModel(BaseModel):
    model_config = ConfigDict(extra="ignore", hide_input_in_errors=True)


class _Id(_WireModel):
    id: UUID


class _State(_WireModel):
    name: str
    type: str


class _PageInfo(_WireModel):
    has_next: bool = Field(alias="hasNextPage", strict=True)
    end_cursor: str | None = Field(alias="endCursor", max_length=1000)


class _Connection[T](_WireModel):
    nodes: tuple[T, ...] = Field(max_length=250)
    page_info: _PageInfo = Field(alias="pageInfo")


class _Relation(_WireModel):
    type: str
    issue: IssueIdentity


class _Issue(_WireModel):
    id: UUID
    identifier: str
    title: str
    description: str | None
    created_at: AwareDatetime = Field(alias="createdAt")
    archived_at: AwareDatetime | None = Field(alias="archivedAt")
    project: _Id | None
    state: _State
    parent: _Id | None
    children: _Connection[_Id]
    inverse_relations: _Connection[_Relation] = Field(alias="inverseRelations")

    def normalized(self) -> LinearIssue:
        if self.project is None or self.project.id != ORCHESTRATOR_PROJECT:
            raise IntakeRejected("Linear response project mismatch")
        if self.children.page_info.has_next or self.inverse_relations.page_info.has_next:
            raise IntakeRejected("incomplete Linear relationship page")
        return LinearIssue(
            identity=IssueIdentity(id=self.id, identifier=self.identifier),
            project_id=self.project.id,
            title=self.title,
            description=self.description or "",
            created_at=self.created_at,
            state=self.state.name,
            state_type=self.state.type,
            archived=self.archived_at is not None,
            parent_id=self.parent.id if self.parent else None,
            child_ids=tuple(child.id for child in self.children.nodes),
            dependencies=tuple(
                relation.issue
                for relation in self.inverse_relations.nodes
                if relation.type == "blocks"
            ),
        )


class _IssueData(_WireModel):
    issue: _Issue | None


class _IssueResponse(_WireModel):
    data: _IssueData
    errors: tuple[object, ...] = ()


class _BacklogData(_WireModel):
    issues: _Connection[_Issue]


class _BacklogResponse(_WireModel):
    data: _BacklogData
    errors: tuple[object, ...] = ()


class GraphQLLinearReadClient:
    """Normalize complete read responses; never silently truncate dependencies."""

    def __init__(self, transport: LinearQueryTransport) -> None:
        self._transport = transport

    def issue(self, issue_id: UUID) -> LinearIssue | None:
        try:
            response = _IssueResponse.model_validate(
                self._transport.query(_ISSUE_QUERY, {"id": str(issue_id)})
            )
            if response.errors:
                raise IntakeRejected("Linear query errors")
            return response.data.issue.normalized() if response.data.issue else None
        except ValidationError:
            raise IntakeRejected("invalid or incomplete Linear issue response") from None

    def backlog(self, project_id: UUID, *, first: int, after: str | None) -> BacklogPage:
        if project_id != ORCHESTRATOR_PROJECT:
            raise IntakeRejected("unsupported backlog project")
        if type(first) is not int or not 1 <= first <= 100:
            raise IntakeRejected("backlog page limit must be 1..100")
        if after is not None and not 1 <= len(after) <= 1000:
            raise IntakeRejected("invalid backlog cursor")
        try:
            response = _BacklogResponse.model_validate(
                self._transport.query(
                    _BACKLOG_QUERY,
                    {"project": str(project_id), "first": first, "after": after},
                )
            )
            if response.errors:
                raise IntakeRejected("Linear query errors")
            page = response.data.issues
            if len(page.nodes) > first:
                raise IntakeRejected("oversized Linear backlog page")
            if page.page_info.has_next and (
                not page.page_info.end_cursor or page.page_info.end_cursor == after
            ):
                raise IntakeRejected("invalid Linear backlog continuation")
            return BacklogPage(
                issues=tuple(item.normalized() for item in page.nodes),
                next_cursor=page.page_info.end_cursor if page.page_info.has_next else None,
            )
        except ValidationError:
            raise IntakeRejected("invalid or incomplete Linear backlog response") from None
