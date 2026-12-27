"""The MCP tools while ``[knowledge]`` is enabled: guards per caller, and the knowledge reports."""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field

from ncp.consistency.errors import ConsistencyError, InvalidInput
from ncp.consistency.state import digest
from ncp.integration import service
from ncp.integration.service import KnowledgeService
from ncp.integration.visibility import ReadGuard
from ncp.principals import Principal
from ncp.types import SubconsciousChunk

# Parts of a write's answer that depend on chunks the caller named and might not be allowed to read.
_ABOUT_OTHER_CHUNKS = frozenset({
    "dissent_recorded", "edges_inferred", "edges_written", "supersede_refused", "supersede_refused_reason",
    "superseded", "trust_demoted", "trust_demoted_chunk_ids", "trust_demoted_reason",
})


@dataclass(slots=True)
class _Read:
    """``{chunk_id: revision}`` of what was shown, and whether that began with a context."""

    since_post: dict[str, str] = field(default_factory=dict)
    posted: dict[str, str] = field(default_factory=dict)
    context: bool = False
    posted_context: bool = False


class ProtectedReads:
    """Guards for tool calls, and what each caller was shown.

    A later hold reaches a turn or memo only through the chunks it rests on.
    Callers can forget one, so the server keeps what it showed them since their
    last posted turn. One caller is one principal in one pipeline; its
    concurrent turns share the list. What was shown by another process, or
    before a restart, is not known: such a turn is stored without sources, and
    guarded reads leave it out.
    """

    def __init__(self, knowledge: KnowledgeService, principal: Callable[[], Principal | None]) -> None:
        self._knowledge = knowledge
        self._principal = principal
        self._shown: dict[tuple[str, str], _Read] = {}
        self._lock = threading.Lock()

    def guard(self, pipeline_id: object) -> ReadGuard:
        """For the authenticated principal, or the configured one where the transport has none (stdio)."""
        caller = self._principal()
        return self._knowledge.guard(pipeline_id, None if caller is None else caller.name)

    def show(self, guard: ReadGuard, sources: Mapping[str, str], *, context: bool = False) -> None:
        with self._lock:
            read = self._shown.setdefault(_key(guard), _Read())
            for chunk_id, revision in sources.items():
                # The oldest revision stays: if the text changed in between, the turn saw both.
                read.since_post.setdefault(chunk_id, revision)
            read.context = read.context or context

    def show_chunks(self, guard: ReadGuard, chunks: Iterable[SubconsciousChunk]) -> None:
        self.show(guard, guard.store().sources_of_chunks(chunks))

    def sources(self, guard: ReadGuard, *, after_post: bool = False) -> dict[str, str] | None:
        """What the caller's turn rests on, or None if that is not known.

        ``after_post`` is for something recorded about the turn just posted.
        """
        with self._lock:
            read = self._shown.get(_key(guard), _Read())
            if after_post and read.posted_context:
                return {**read.since_post, **read.posted}
            return dict(read.since_post) if read.context else None

    def posted(self, guard: ReadGuard) -> None:
        with self._lock:
            read = self._shown.setdefault(_key(guard), _Read())
            read.posted, read.posted_context = read.since_post, read.context
            read.since_post, read.context = {}, False

    def handlers(self) -> dict[str, Callable[[dict[str, object]], object]]:
        def status(args: dict[str, object]) -> object:
            task_id = args.get("task_id")
            return service.answer(lambda: service.status(
                guard=self.guard(args.get("pipeline_id")), task_id=None if task_id is None else str(task_id)))

        def coverage(args: dict[str, object]) -> object:
            return service.answer(lambda: service.coverage(
                args.get("requirements"),  # type: ignore[arg-type]
                guard=self.guard(args.get("pipeline_id")),
                checklist_id=str(args.get("checklist_id", "explicit")),
                checklist_version=str(args.get("checklist_version", "1")),
            ))

        def debt(args: dict[str, object]) -> object:
            return service.answer(lambda: service.debt(
                guard=self.guard(args.get("pipeline_id")), limit=args.get("limit", 20)))  # type: ignore[arg-type]

        return {"ncp_knowledge_status": status, "ncp_knowledge_coverage": coverage, "ncp_knowledge_debt": debt}


def memo_signature(guard: ReadGuard, signature: str) -> str:
    """The signature within the caller's boundary, so nobody finds or verifies somebody else's memo."""
    return digest("protected-memo/1", guard.boundary().identity, signature)


def memo_sources_id(signature: str) -> str:
    """Where the sources of a memo are recorded, with their revisions: next to those of turns."""
    return f"memo:{signature}"


def refusing(handler: Callable[[dict[str, object]], object]) -> Callable[[dict[str, object]], object]:
    """Errors a caller can act on, by code: a message may name files or principals."""
    def run(args: dict[str, object]) -> object:
        try:
            return handler(args)
        except InvalidInput:
            raise
        except ConsistencyError as exc:
            raise ValueError(exc.code) from exc

    return run


def without_other_chunks(handler: Callable[[dict[str, object]], object]) -> Callable[[dict[str, object]], object]:
    def run(args: dict[str, object]) -> object:
        result = handler(args)
        if isinstance(result, dict):
            return {key: value for key, value in result.items() if key not in _ABOUT_OTHER_CHUNKS}
        return result

    return run


def _key(guard: ReadGuard) -> tuple[str, str]:
    return guard.scope.principal, guard.scope.pipeline_id
