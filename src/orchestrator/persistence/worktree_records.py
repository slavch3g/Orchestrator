"""Private local control records, outside every agent worktree. No agent write API."""

import fcntl
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TypeVar
from uuid import UUID

from pydantic import BaseModel, ValidationError

from orchestrator.domain.handoffs import HandoffRejected

T = TypeVar("T", bound=BaseModel)
KINDS = {"worktrees", "sessions", "dev", "reviews", "interruptions", "submissions"}


def safe_directory(path: Path) -> Path:
    if not path.is_absolute() or ".." in path.parts:
        raise HandoffRejected("absolute_canonical_root_required")
    if any(p.is_symlink() for p in (path, *path.parents)) or path.resolve() != path:
        raise HandoffRejected("symlink_root_rejected")
    return path


class FileWorktreeRecords:
    """Trusted control only, analogous to internal approval-store writes.

    Owner permissions and sandbox separation, not a provenance string/hash, keep
    agent output out. These records are not a replacement for current DB authority.
    """

    def __init__(self, root: Path) -> None:
        self.root = safe_directory(root)
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if root.stat().st_uid != os.geteuid() or root.stat().st_mode & 0o077:
            raise HandoffRejected("control_root_must_be_owner_private")
        for kind in KINDS:
            folder = safe_directory(root / kind)
            folder.mkdir(mode=0o700, exist_ok=True)

    @contextmanager
    def lock(self) -> Iterator[None]:
        descriptor = os.open(self.root / ".lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise HandoffRejected("worktree_control_busy") from None
            yield
        finally:
            os.close(descriptor)

    def _folder(self, kind: str) -> Path:
        if kind not in KINDS:
            raise HandoffRejected("unknown_control_record_kind")
        return safe_directory(self.root / kind)

    def write(self, kind: str, identity: UUID, record: BaseModel) -> None:
        """Caller holds lock. Exclusive append-only record; never overwrite/recover by reset."""
        if not isinstance(identity, UUID):
            raise HandoffRejected("control_record_UUID_required")
        folder = self._folder(kind)
        try:
            descriptor = os.open(
                folder / f"{identity}.json",
                os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
                0o600,
            )
            with os.fdopen(descriptor, "w") as stream:
                stream.write(record.model_dump_json())
                stream.flush()
                os.fsync(stream.fileno())
            directory = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except OSError:
            raise HandoffRejected("record_exists_or_write_unknown_preserve_and_reconcile") from None

    def read(self, kind: str, identity: UUID, model: type[T]) -> T:
        if not isinstance(identity, UUID):
            raise HandoffRejected("control_record_UUID_required")
        try:
            descriptor = os.open(
                self._folder(kind) / f"{identity}.json", os.O_RDONLY | os.O_NOFOLLOW
            )
            with os.fdopen(descriptor) as stream:
                return model.model_validate_json(stream.read())
        except (OSError, ValidationError):
            raise HandoffRejected("trusted_control_record_unavailable") from None

    def all(self, kind: str, model: type[T]) -> tuple[T, ...]:
        try:
            return tuple(
                self.read(kind, UUID(p.stem), model) for p in self._folder(kind).glob("*.json")
            )
        except ValueError:
            raise HandoffRejected("invalid_control_record_identity") from None
