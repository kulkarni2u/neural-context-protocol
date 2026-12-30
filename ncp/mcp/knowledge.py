"""The MCP tools while ``[knowledge]`` is enabled: guards per caller, and the knowledge reports."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from uuid import uuid4

from ncp.consistency.changes import DEFAULT_PAGE
from ncp.consistency.errors import ConsistencyError, InvalidInput
from ncp.consistency.state import digest
from ncp.integration import changes, service
from ncp.integration.service import KnowledgeService
from ncp.integration.visibility import ReadGuard
from ncp.principals import _MEMO_TOOLS, Principal, ToolAuthorizer
from ncp.types import SubconsciousChunk

Handler = Callable[[dict[str, object]], object]

# Parts of a write's answer that depend on chunks the caller named and might not be allowed to read.
_ABOUT_OTHER_CHUNKS = frozenset({
    "dissent_recorded", "edges_inferred", "edges_written", "supersede_refused", "supersede_refused_reason",
    "superseded", "trust_demoted", "trust_demoted_chunk_ids", "trust_demoted_reason",
})


# Contexts remembered for each caller, and for how long. A turn that names a forgotten one has unknown sources.
_MAX_CONTEXTS = 256
_CONTEXT_SECONDS = 6 * 3600.0


@dataclass(slots=True)
class _Context:
    """``{chunk_id: revision}`` of what one read showed, or None if that is not known."""

    sources: dict[str, str] | None
    at: float
    posted: bool = False


@dataclass(slots=True)
class _Caller:
    contexts: dict[str, _Context] = field(default_factory=dict)
    # Of open contexts that had to make room. Their ids are not known any more, what they showed is.
    crowded_out: _Context | None = None


class HandlerAuthorizes(ToolAuthorizer):
    """For the HTTP transport in protected mode: each handler checks its call itself, against live grants."""

    def check_call(self, principal: Principal, tool: str, arguments: dict[str, object]) -> dict[str, object]:
        return arguments


class ProtectedReads:
    """What tool calls may do in protected mode, and what each caller was shown.

    A later hold reaches a turn only through the chunks it rests on. Callers
    can forget one, so the server keeps what it showed, by context: each answer
    that shows chunks has an id of its own. A turn names the contexts it used
    and rests on those and on everything else that the same principal has open
    in the pipeline. Only naming a context closes it. If a turn names none, or one this
    process does not know (after a restart, for example), its sources are not
    known: it is stored, and guarded reads leave it out.
    """

    def __init__(self, knowledge: KnowledgeService, principal: Callable[[], Principal | None], *,
                 changes: bool = False) -> None:
        self._knowledge = knowledge
        self._principal = principal
        self._changes = changes
        self._callers: dict[tuple[str, str], _Caller] = {}
        self._lock = threading.Lock()

    def guard(self, pipeline_id: object) -> ReadGuard:
        """For the authenticated principal, or the configured one where the transport has none (stdio)."""
        caller = self._principal()
        return self._knowledge.guard(pipeline_id, None if caller is None else caller.name)

    # -- what was shown --------------------------------------------------

    def show_context(self, guard: ReadGuard, context_id: str, sources: Mapping[str, str] | None) -> None:
        with self._lock:
            caller = self._caller(guard)
            context = caller.contexts.get(context_id)
            if context is None:
                context = caller.contexts[context_id] = _Context({}, time.monotonic())
                while len(caller.contexts) > _MAX_CONTEXTS:
                    self._drop_one(caller)
            _merge(context, sources)

    @staticmethod
    def _drop_one(caller: _Caller) -> None:
        """The oldest one that belongs to a turn already, or else the oldest."""
        dropped = next((i for i, context in caller.contexts.items() if context.posted), next(iter(caller.contexts)))
        context = caller.contexts.pop(dropped)
        if not context.posted:
            if caller.crowded_out is None:
                caller.crowded_out = _Context({}, context.at)
            caller.crowded_out.at = context.at
            _merge(caller.crowded_out, context.sources)

    def show(self, guard: ReadGuard, sources: Mapping[str, str]) -> str:
        """Shown outside ``ncp_get_context``. The server cannot tell for which turn, so this has an id as well."""
        context_id = new_context_id()
        self.show_context(guard, context_id, sources)
        return context_id

    def show_chunks(self, guard: ReadGuard, chunks: Iterable[SubconsciousChunk]) -> str:
        return self.show(guard, guard.store().sources_of_chunks(chunks))

    def take(self, guard: ReadGuard, context_ids: object) -> dict[str, str] | None:
        """What a turn that used these contexts rests on, or None if that is not known. It closes them."""
        named = _strings(context_ids, "context_ids")
        with self._lock:
            caller = self._caller(guard)
            if not named or any(context_id not in caller.contexts for context_id in named):
                return None
            used = [context for context_id, context in caller.contexts.items()
                    if context_id in named or not context.posted]
            for context_id in named:
                caller.contexts[context_id].posted = True
            if caller.crowded_out is not None:
                used.append(caller.crowded_out)
            sources: dict[str, str] = {}
            for context in used:
                if context.sources is None or conflict(sources, context.sources):
                    return None  # Not known, or the turn saw two versions of a chunk.
                sources |= context.sources
            return sources

    def _caller(self, guard: ReadGuard) -> _Caller:
        caller = self._callers.setdefault((guard.scope.principal, guard.scope.pipeline_id), _Caller())
        oldest = time.monotonic() - _CONTEXT_SECONDS
        for context_id in [i for i, context in caller.contexts.items() if context.at < oldest]:
            del caller.contexts[context_id]
        if caller.crowded_out is not None and caller.crowded_out.at < oldest:
            caller.crowded_out = None
        return caller

    # -- what a call may do ----------------------------------------------

    def authorized(self, tool: str, handler: Handler) -> Handler:
        """The handler behind the same checks on every transport, stdio included.

        The principal is read from the configuration as it is now. Nothing runs
        while protected knowledge cannot be checked, writes included.
        """
        def run(args: dict[str, object]) -> object:
            guard = self.guard(args.get("pipeline_id"))
            principal = guard.principal()
            checked = dict(args)
            # Memos are kept per caller (memo_signature), so a signature cannot reach somebody else's.
            signature = checked.pop("signature", None) if tool in _MEMO_TOOLS else None
            # Asked through the guard, so an answer never tells a hidden id from an unknown one.
            checked = ToolAuthorizer(guard.store()).check_call(principal, tool, checked)
            if signature is not None:
                checked["signature"] = signature
            _check_references(tool, guard, principal, checked)
            return handler(checked)

        return run

    # -- the knowledge reports -------------------------------------------

    def handlers(self) -> dict[str, Handler]:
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

        def followed(args: dict[str, object]) -> object:
            return changes.answer(lambda: changes.poll(
                self.guard(args.get("pipeline_id")), args.get("cursor"),  # type: ignore[arg-type]
                args.get("limit", DEFAULT_PAGE)))  # type: ignore[arg-type]

        handlers: dict[str, Handler] = {
            "ncp_knowledge_status": status, "ncp_knowledge_coverage": coverage, "ncp_knowledge_debt": debt}
        return {**handlers, "ncp_knowledge_changes": followed} if self._changes else handlers


def memo_signature(guard: ReadGuard, signature: str) -> str:
    """The signature within the caller's boundary, so nobody finds or verifies somebody else's memo."""
    return digest("protected-memo/1", guard.boundary().identity, signature)


def refusing(handler: Handler) -> Handler:
    """Errors a caller can act on, by code: a message may name files or principals."""
    def run(args: dict[str, object]) -> object:
        try:
            return handler(args)
        except InvalidInput:
            raise
        except ConsistencyError as exc:
            raise ValueError(exc.code) from exc

    return run


def without_other_chunks(handler: Handler) -> Handler:
    def run(args: dict[str, object]) -> object:
        result = handler(args)
        if isinstance(result, dict):
            return {key: value for key, value in result.items() if key not in _ABOUT_OTHER_CHUNKS}
        return result

    return run


def _check_references(tool: str, guard: ReadGuard, principal: Principal, args: Mapping[str, object]) -> None:
    """Refuse a write that would change a chunk or turn the caller may not read, in the same words if there is none."""
    store = guard.own_store
    targets: list[object] = []
    ids: list[object] = []
    if tool == "ncp_write_memory":
        ids = [args.get("chunk_id")]
        edges = args.get("edges")
        targets = [args.get("supersedes"), *(
            edge.get("dst") for edge in (edges if isinstance(edges, list) else ())
            if isinstance(edge, dict) and edge.get("type") in ("supersedes", "contradicts"))]
    elif tool == "ncp_emit_whisper" and args.get("type") == "dissent":
        targets = [args.get("ref")]
    elif tool == "ncp_record_outcome":
        if args.get("decision_id") is not None:
            raise ValueError("decision_id is not available while [knowledge] is enabled")
        targets = list(_strings(args.get("chunk_ids"), "chunk_ids"))
        if not targets:
            raise ValueError("chunk_ids is required while [knowledge] is enabled")
        if args.get("turn_id") is not None and guard.store().resolve_recent_ref(f"r:sub/{args['turn_id']}") is None:
            raise ValueError("turn_id names no turn you can read")
    elif tool == "ncp_post_turn":
        items = args.get("memory_chunks")
        ids = [item.get("chunk_id") for item in (items if isinstance(items, list) else ()) if isinstance(item, dict)]
        turn_id = str(args.get("turn_id") or "")
        earlier = store.resolve_recent_ref(f"r:sub/{turn_id}") if turn_id else None
        if earlier is not None and (earlier.agent_id, earlier.pipeline_id) != (
                principal.agent_id, guard.scope.pipeline_id):
            raise ValueError("turn_id is not available")
    named = {str(target) for target in targets if target}
    if named - guard.store().readable_ids(named):
        raise ValueError(f"{tool} names a chunk that does not exist or that you cannot read")
    chosen = {str(chunk_id) for chunk_id in ids if chunk_id}
    if chosen and (chosen & store.get_chunk_records_by_ids(sorted(chosen)).keys()) - guard.store().readable_ids(chosen):
        raise ValueError("chunk_id is not available")


def _strings(value: object, name: str) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise ValueError(f"{name} must be an array of strings")
    return value


def new_context_id() -> str:
    return f"ctx_{uuid4().hex}"


def _merge(context: _Context, sources: Mapping[str, str] | None) -> None:
    if sources is None or context.sources is None:
        context.sources = None
    else:
        # The oldest revision stays: if the text changed in between, both were shown.
        context.sources = {**sources, **context.sources}


def conflict(sources: Mapping[str, str], more: Mapping[str, str]) -> bool:
    """Whether a chunk has different revisions in the two."""
    return any(sources.get(chunk_id, revision) != revision for chunk_id, revision in more.items())
