"""Repository memory behind the contract: NCP's guard, assembly and store, applied to one repository.

Nothing here reads the store around the guard, and nothing here makes a
private chunk global. A fact is a new chunk that a reviewer wrote
(:mod:`ncp.lifecycle.review`).
"""

from __future__ import annotations

import copy
import re
import sqlite3
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from ncp.assembler import Assembler, AssemblyResult, InsufficientBudget, RequiredUnavailable, Selection
from ncp.config import NCPConfig
from ncp.consistency.access import PrincipalDirectory, Scope, authorize
from ncp.consistency.clock import Clock
from ncp.consistency.errors import AccessDenied
from ncp.consistency.state import digest
from ncp.integration.service import KnowledgeService
from ncp.integration.visibility import ReadGuard
from ncp.lifecycle import records
from ncp.lifecycle.contract import AfterModelCall, BeforeModelCall, Finding, RepositoryChange, TaskComplete
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.findings import Findings, add_detail, forget_run, has_detail, require_details
from ncp.lifecycle.ledger import Ledger, RequestKey, StoredReceipt, Task
from ncp.lifecycle.matching import Question, match
from ncp.lifecycle.reading import (
    APPLIES, Known, LifecycleGuard, View, conflicting, made_from, read_known, refusals, with_view,
)
from ncp.lifecycle.records import Item
from ncp.lifecycle.redact import looks_secret, redact
from ncp.lifecycle.revisions import Git, any_touches, unchanged
from ncp.lifecycle.source import Apply, Selected, SelectedItem, pipeline_of
from ncp.types import BudgetContext, ChunkEdge, ConsciousBlock, NCPResponse, SubconsciousChunk

# Reasons that are counted in a receipt, for items the caller could have read.
_COUNTED = ("stale", "revision_uncertain", "expired")
_WITHDRAWN_SECONDS = 30 * 86400.0
_OWN_LINE = re.compile(r"\s*(?:evidence|applies to)\s*:", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class Prepared:
    """A turn before its assembly: whoever assembles uses this guard, config and selection, once."""

    guard: LifecycleGuard
    config: NCPConfig
    agent: ConsciousBlock
    selection: Selection
    query_text: str
    max_items: int


class GuardedKnowledge:
    """The :class:`~ncp.lifecycle.source.KnowledgeSource` of a real project."""

    available = True

    def __init__(self, config: NCPConfig, store: Any, ledger: Ledger, *, directory: PrincipalDirectory | None = None,
                 clock: Clock | None = None) -> None:
        self.settings = config.lifecycle
        self.config = _for_assembly(config)
        self.store = store
        self.ledger = ledger
        self.guards = KnowledgeService(self.config, store, directory=directory, clock=clock)
        self.git = Git(config.project_root, timeout=self.settings.timeout_ms / 1000)
        # The findings of other tasks. None: they are not looked at, offered or taken.
        self.findings = Findings(self) if self.settings.verified_findings else None

    @property
    def scope(self) -> tuple[str, str]:
        """Workspace and project, as the records of :mod:`ncp.intelligence.records` name them."""
        records_of = self.config.intelligence
        if records_of.enabled:
            return records_of.workspace_id, records_of.project_id
        return self.guards.principal_scope, self.settings.repository_id

    @property
    def shared_pipeline(self) -> str:
        """Where the facts of the repository are kept. No task has it: a repository id cannot start like this."""
        return f"_facts:{self.settings.repository_id}"

    def pipeline(self, task_id: str) -> str:
        return pipeline_of(self.settings.repository_id, task_id)

    # -- who may -----------------------------------------------------------

    def authorize(self, principal: str, pipeline_id: str) -> None:
        with refusals():
            self._guard(principal, pipeline_id).principal()

    def may_report_changes(self, principal: str) -> bool:
        directory, scope = self._directory(principal, self.shared_pipeline)
        try:
            grant = authorize(directory, scope)
        except AccessDenied:
            return False
        return grant.is_reviewer or principal in self.settings.change_principals

    def reviewer(self, principal: str, pipeline_id: str | None = None) -> None:
        with refusals():
            directory, scope = self._directory(principal, pipeline_id or self.shared_pipeline)
            authorize(directory, scope, reviewer=True)

    def _directory(self, principal: str, pipeline_id: str) -> tuple[PrincipalDirectory, Scope]:
        guard = self._guard(principal, pipeline_id)
        return guard.visibility.directory, guard.scope

    def _guard(self, principal: str, pipeline_id: str) -> ReadGuard:
        return self.guards.guard(pipeline_id, principal)

    # -- reading -----------------------------------------------------------

    def has_mandatory(self) -> bool:
        with self.ledger.reading() as connection:
            return any(fact.mandatory and fact.state in ("live", "stale") for fact in records.facts(connection))

    def select(self, task: Task, asked: BeforeModelCall, *, budget: int) -> Selected:
        with refusals():
            prepared = self.prepare(task, asked)
            encoder = Assembler(config=prepared.config, guard=prepared.guard)
            # The agent block and the budget header are for a run of NCP's own. A host is given the entries alone.
            fixed = encoder._count(encoder.encoder.assemble(
                conscious=prepared.agent, chunks=[], whispers=[], budget=BudgetContext()))
            try:
                result = encoder.assemble(
                    conscious=prepared.agent, budget=BudgetContext(), query_text=prepared.query_text,
                    k=prepared.max_items, diversity_limit=prepared.max_items, max_tokens=budget + fixed,
                    selection=prepared.selection)
            except (RequiredUnavailable, InsufficientBudget) as exc:
                return self.refused(exc, prepared, budget, fixed)
            return self.selected(prepared, result, budget, entries_only=True)

    def prepare(self, task: Task, asked: BeforeModelCall) -> Prepared:
        """Which facts hold and match, as of now. Raises ``mandatory_unavailable`` if one that must be shown does not."""
        guard = self._guard(task.principal, task.pipeline_id)
        view = self._view(guard, task, asked)
        required = tuple(dict.fromkeys([*asked.required_item_ids, *view.mandatory]))
        agent = ConsciousBlock(
            agent_id=guard.agent_id(), role="harness", owns=[], must_not=[], task=task.task_id, slot="lifecycle",
            intent="recall", pipeline_id=task.pipeline_id)
        return Prepared(with_view(guard, view), self.config, agent, Selection(required_ids=required),
                        asked.text.strip() or task.task_id, self.settings.max_items)

    def _known(self, pipeline_id: str) -> Known:
        with self.ledger.reading() as connection:
            return read_known(connection, pipeline_id)

    def _view(self, guard: ReadGuard, task: Task, asked: BeforeModelCall) -> View:
        known = self._known(task.pipeline_id)
        revision = asked.revision or task.revision
        question = Question.of(asked.text, asked.paths, asked.symbols)
        reasons = known.reasons(revision, self.git)
        holding = frozenset(item_id for item_id, reason in reasons.items() if reason is None)
        matches = {fact.item_id: found for fact in known.facts if fact.state in ("live", "stale") and (
            found := match(question, paths=fact.paths, symbols=fact.symbols, words=fact.terms))}
        readable = guard.resolve(matches)
        matched = {i: m for i, m in matches.items() if i in holding and i in readable}
        in_conflict = conflicting(guard.own_store, sorted(matched), holding)
        view = View(
            matched={i: m for i, m in matched.items() if i not in in_conflict}, holding=holding,
            failing=frozenset(reasons) - holding, published=known.published)
        for item_id in matches:
            reason = "conflicted" if item_id in in_conflict else reasons[item_id]
            if item_id in readable and reason in (*_COUNTED, "conflicted"):
                view.withheld[reason] += 1
        # A mandatory fact that applies here has to be shown or the call stops, whatever the reason it cannot be.
        due = [fact.item_id for fact in known.facts if fact.mandatory and fact.item_id in matches]
        if any(item_id not in view.matched for item_id in due):
            raise LifecycleError("mandatory_unavailable")
        view.mandatory = tuple(due)
        asked_for = {i for i in asked.required_item_ids if i in holding}
        if conflicting(guard.own_store, sorted(asked_for), holding):
            raise LifecycleError("mandatory_unavailable")
        view.shown_facts = frozenset(view.matched) | asked_for
        return view

    def refused(self, exc: RequiredUnavailable | InsufficientBudget, prepared: Prepared, budget: int,
                fixed: int) -> Selected:
        """The refusal of an assembly in the terms of the contract. Without anything mandatory it is only empty."""
        if isinstance(exc, RequiredUnavailable):
            raise LifecycleError("mandatory_unavailable") from exc
        if prepared.selection.required_ids:
            raise LifecycleError("mandatory_over_budget", required_tokens=max(0, exc.required_tokens - fixed),
                                 budget_tokens=budget) from exc
        return Selected("", 0, budget, withheld={"budget": len(prepared.guard.view.matched)}, reason="budget")

    def selected(self, prepared: Prepared, result: AssemblyResult, budget: int, *, entries_only: bool) -> Selected:
        """What an assembly chose, for a receipt."""
        view = prepared.guard.view
        encoder = Assembler(config=prepared.config, guard=prepared.guard)
        required = set(prepared.selection.required_ids)
        chunks = [chunk for chunk in result.chunks if result.evidence_sources.get(chunk.chunk_id) != "cold_start"
                  and not chunk.chunk_id.startswith("cold_")]
        entries = {chunk.chunk_id: encoder.encoder._encode_chunk_entry(chunk) for chunk in chunks}
        if entries_only:
            while chunks and encoder._count("\n".join(entries[c.chunk_id] for c in chunks)) > budget:
                if chunks[-1].chunk_id in required:
                    raise LifecycleError("mandatory_over_budget", budget_tokens=budget)
                chunks.pop()
        context = "\n".join(entries[c.chunk_id] for c in chunks) if entries_only else result.context
        revisions = dict(result.sources or {})
        known = self._evidence(prepared.guard.scope.pipeline_id, [chunk.chunk_id for chunk in chunks])
        items = []
        for chunk in chunks:
            chunk_id = chunk.chunk_id
            found = view.matched.get(chunk_id)
            why = [*(found.reasons if found else ()), *(["mandatory"] if chunk_id in view.mandatory else ()),
                   *(["required"] if chunk_id in required and chunk_id not in view.mandatory else ())]
            items.append(SelectedItem(
                chunk_id, revisions[chunk_id], "global" if chunk.scope == "global" else "pipeline", chunk_id in required,
                tuple(why or ["same_task"]), encoder._count(entries[chunk_id]), entries[chunk_id],
                known.get(chunk_id, ())))
        withheld = +view.withheld
        shown = {item.item_id for item in items}
        if cut := sum(1 for item_id in view.matched if item_id not in shown):
            withheld["budget"] += cut
        reason = None if items else "budget" if withheld["budget"] else "withheld" if withheld else "nothing_relevant"
        return Selected(context if items or not entries_only else "", encoder._count(context) if context else 0, budget,
                        tuple(items), dict(+withheld), reason)

    def _evidence(self, pipeline_id: str, item_ids: Sequence[str]) -> dict[str, tuple[Mapping[str, str], ...]]:
        with self.ledger.reading() as connection:
            found = [records.item(connection, item_id) for item_id in item_ids]
        return {item.item_id: tuple({k: e[k] for k in ("evidence_id", "kind", "ref", "revision")} for e in item.evidence)
                for item in found if item is not None}

    def still_shown(self, task: Task, revision: str, items: Mapping[str, str]) -> bool:
        with refusals():
            guard = self._guard(task.principal, task.pipeline_id)
            known = self._known(task.pipeline_id)
            reasons = known.reasons(revision, self.git)
            holding = frozenset(item_id for item_id, reason in reasons.items() if reason is None)
            view = View(holding=holding, failing=frozenset(reasons) - holding, shown_facts=holding)
            found = with_view(guard, view).resolve(items).records
            return not conflicting(guard.own_store, sorted(items), holding) and all(
                item_id in found and not found[item_id].stale and found[item_id].revision.rpartition("@")[2] == seen
                for item_id, seen in items.items())

    # -- writing -----------------------------------------------------------

    def record_turn(self, task: Task, receipt: StoredReceipt, told: AfterModelCall) -> str | None:
        """Keep a successful turn in the pipeline of its task, with what it rests on. Repeating it changes nothing."""
        if told.outcome != "success":
            return None
        with refusals():
            guard = self._guard(task.principal, task.pipeline_id)
            assembler = Assembler(config=self.config, guard=guard)
            turn_id = f"trn_{digest('lifecycle-turn', receipt.receipt_id)[:24]}"
            # Unless the host says otherwise, everything in the receipt may have been in front of the model.
            shown = list(receipt.items) if told.delivered_ids is None else list(dict.fromkeys(told.delivered_ids))
            text, _ = redact(told.summary or "")
            usage = told.usage
            assembler.post_turn(
                conscious=ConsciousBlock(
                    agent_id=guard.agent_id(), role="harness", owns=[], must_not=[], task=task.task_id,
                    slot="lifecycle", intent="recall", pipeline_id=task.pipeline_id),
                response=NCPResponse(
                    content="", input_tokens=usage.input_tokens or 0, output_tokens=usage.output_tokens or 0,
                    cache_read_tokens=usage.cache_read_tokens, cost_usd=0.0, model=usage.model or "unknown",
                    pipeline_id=task.pipeline_id, turn_id=turn_id, latency_ms=0,
                    cost_source="measured" if usage.source == "measured" else "estimated"),
                result_summary=text.splitlines()[0] if text else "", result_full=text,
                retrieved_chunk_ids=shown or None, sources={i: receipt.items[i] for i in shown})
            return turn_id

    def save(self, task: Task, told: TaskComplete, key: RequestKey) -> Apply:
        if self.findings is None:
            require_details(told.findings)
        with self.ledger.reading() as connection:
            received = self.ledger.received(connection, task.handle)
        others = {source for finding in told.findings for source in finding.derived_from} - received
        if others and (self.findings is None or self.findings.usable(task, others) != others):
            raise LifecycleError("items_outside_receipt")
        with refusals():
            guard = self._guard(task.principal, task.pipeline_id)
            saved = [self._save(guard, task, finding) for finding in told.findings]

        def apply(connection: sqlite3.Connection) -> dict[str, Any]:
            answers = []
            earlier = {item.finding_key: item for item in records.findings(connection, task.pipeline_id)
                       if item.state == "live"}
            facts = {fact.text_sha256: fact.item_id for fact in records.facts(connection) if fact.state == "live"}
            for finding, (item, redactions) in zip(told.findings, saved, strict=True):
                before = earlier.get(item.finding_key)
                known = records.item(connection, item.item_id) is not None
                records.add_item(connection, item)
                if self.findings is not None:
                    # Recorded before this was on: nobody knows by which run, and this one was not the first.
                    lost = known and not has_detail(connection, item.item_id)
                    add_detail(connection, item.item_id, run_id=None if lost else task.run_id, effective_at=finding.effective_at,
                               subject=finding.subject)
                if known and task.run_id is None:
                    forget_run(connection, item.item_id)
                if before is not None and before.item_id != item.item_id:
                    self.store.supersede(before.item_id, item.item_id)
                    records.set_state(connection, [before.item_id], "replaced", replaced_by=item.item_id)
                    records.decide(connection, before.item_id, "withdrawn", by=task.principal)
                note = _why_not_proposed(finding, told.outcome, item, facts)
                candidate = None if note else records.queue(connection, item.item_id, "finding")
                answers.append({"key": finding.key, "item_id": item.item_id, "candidate_id": candidate,
                                "redactions": redactions, "note": note})
            return {"findings": answers}

        return apply

    def _save(self, guard: ReadGuard, task: Task, finding: Finding) -> tuple[Item, int]:
        """Write one finding to the task's own pipeline. The same finding has the same id, so a repeat is harmless."""
        named = [finding.key, finding.subject or "", *finding.paths, *finding.symbols, *(e.ref for e in finding.evidence)]
        if any(looks_secret(value) for value in named):
            raise LifecycleError("invalid_request", "a key, path, symbol or reference looks like a secret")
        text, redactions = redact(finding.text.strip())
        evidence = self.evidence([e.model_dump() for e in finding.evidence])
        paths = dependencies(finding.paths, evidence)
        made_from = tuple(dict.fromkeys(finding.derived_from))
        parts = [task.pipeline_id, finding.key, text, task.revision, sorted(paths), sorted(finding.symbols),
                 [e["evidence_id"] for e in evidence], sorted(made_from),
                 # Not there, not counted: without them a finding keeps the id it always had.
                 *([finding.subject, finding.effective_at, finding.valid_until]
                   if finding.subject or finding.effective_at or finding.valid_until else [])]
        item = Item(
            item_id=f"find_{digest('lifecycle-finding', *map(str, parts))[:24]}", kind="finding", state="live",
            pipeline_id=task.pipeline_id, finding_key=finding.key, text_sha256=records.text_digest(text),
            terms=frozenset(), paths=paths, symbols=tuple(dict.fromkeys(finding.symbols)), evidence=evidence,
            revision=task.revision, created_by=task.principal, derived_from=made_from,
            valid_until=None if finding.valid_until is None else datetime.fromisoformat(finding.valid_until).timestamp())
        written = bool(self.store.get_chunks_by_ids([item.item_id])) or self.store.write(SubconsciousChunk(
            chunk_id=item.item_id, layer="semantic", content=describe(text, finding.paths, finding.symbols, evidence),
            src="agent_inferred", base_trust=0.6, written_by=guard.agent_id(), pipeline_id=task.pipeline_id,
            scope="pipeline", source_refs=[e["evidence_id"] for e in evidence]), allow_duplicate=True)
        if not written:
            raise LifecycleError("memory_unavailable", "the store did not keep a finding")
        # The store takes the links within the pipeline, and the ceilings on trust that go with them. Also when the
        # chunk was there: an earlier try may have ended between the two.
        if made_from:
            self.store.add_chunk_edges([
                ChunkEdge(src_chunk_id=item.item_id, dst_chunk_id=source, edge_type="derived_from")
                for source in made_from])
        return item, redactions

    def change(self, principal: str, told: RepositoryChange) -> Apply:
        """Withdraw what rests on a file that differs, and queue it for a reviewer."""
        differs = self.git.differs(told.old_revision, told.new_revision)
        paths = None if told.affected_paths is None and differs is None else sorted(
            {*(told.affected_paths or ()), *(differs or ())})

        def apply(connection: sqlite3.Connection) -> dict[str, Any]:
            if told.old_revision != told.new_revision:
                records.add_change(connection, told.old_revision, told.new_revision, paths, kind=told.kind, by=principal)
            edges = records.changes(connection)
            affected = [] if paths is None else [
                fact for fact in records.facts(connection) if fact.state == "live" and any_touches(fact.paths, paths)
                # A report that comes late says nothing about a fact that was verified on the new files.
                and not unchanged(told.new_revision, fact.revision, fact.paths, git=self.git, edges=edges)]
            ids = [fact.item_id for fact in affected]
            again = self.set_aside(connection, ids, by=principal)
            derived = records.findings_from(connection, ids)
            return {
                "invalidated_ids": ids,
                "revalidation_ids": again,
                "withheld_ids": self._visible_to(principal, derived | made_from(self.store, [*ids, *derived])),
            }

        return apply

    def set_aside(self, connection: sqlite3.Connection, fact_ids: Sequence[str], *, by: str) -> list[str]:
        """Withhold facts from everybody until a reviewer has verified them again. The candidates that wait for that."""
        for item_id in fact_ids:
            self.withdraw(item_id, by=by)
        records.set_state(connection, fact_ids, "stale")
        return [records.queue(connection, item_id, "revalidation") for item_id in fact_ids]

    def _visible_to(self, principal: str, chunk_ids: set[str]) -> list[str]:
        """Those of ``chunk_ids`` in pipelines this principal may use. The rest are withheld without being named."""
        directory, scope = self._directory(principal, self.shared_pipeline)
        grant = authorize(directory, scope)
        return sorted(chunk.chunk_id for chunk in self.store.get_chunks_by_ids(sorted(chunk_ids))
                      if grant.principal.pipeline_allowed(chunk.pipeline_id))

    def withdraw(self, item_id: str, *, by: str, pipeline_id: str | None = None) -> None:
        """End a fact in the store as well, so that readers without the lifecycle do not see it either.

        ``pipeline_id`` is that of a finding.

        The chunk stays, superseded by a short marker that is not retrieved.
        """
        marker = f"{item_id}_withdrawn"
        self.store.write(SubconsciousChunk(
            chunk_id=marker, layer="semantic", content="This fact was withdrawn.", src="synthesis", base_trust=0.1,
            written_by=by, pipeline_id=pipeline_id or self.shared_pipeline, scope="pipeline", zone="proven",
            expiry=time.time() + _WITHDRAWN_SECONDS), allow_duplicate=True)
        chunks = self.store.get_chunks_by_ids([item_id])
        if chunks and chunks[0].superseded_by is None and not self.store.supersede(
                item_id, marker, override_verified=True):
            raise LifecycleError("memory_unavailable", "the store did not withdraw a fact")

    def evidence(self, given: Sequence[Mapping[str, str]]) -> tuple[dict[str, str], ...]:
        found = {}
        for entry in given:
            name = records.evidence_id(self.settings.repository_id, entry["kind"], entry["ref"], entry["revision"])
            found[name] = {"evidence_id": name, **{k: entry[k] for k in ("kind", "ref", "revision")}}
        return tuple(found.values())


def dependencies(paths: Sequence[str], evidence: Sequence[Mapping[str, str]]) -> tuple[str, ...]:
    """What has to stay the same: the paths, and the files of the evidence."""
    files = [e["ref"].partition("::" if e["kind"] == "test" else "#")[0] for e in evidence if e["kind"] != "commit"]
    return tuple(dict.fromkeys([*paths, *files]))


def describe(statement: str, paths: Sequence[str], symbols: Sequence[str], evidence: Sequence[Mapping[str, str]]) -> str:
    """The text of a chunk: the statement, where it applies, and what proves it."""
    def some(values: Sequence[str], limit: int = 4) -> list[str]:
        more = len(values) - limit
        return [value[:120] for value in values[:limit]] + ([f"+{more} more"] if more > 0 else [])

    # The lines below are NCP's own. A statement cannot have one that looks like them.
    text = "\n".join("\\" + line if _OWN_LINE.match(line) else line for line in statement.splitlines())
    if paths or symbols:
        text += APPLIES + ", ".join([*some(paths), *some(symbols)])
    for entry in evidence[:3]:
        text += f"\nevidence: {entry['evidence_id']} {entry['kind']} {entry['ref'][:120]} @ {entry['revision'][:12]}"
    return text[:2000]


def _why_not_proposed(finding: Finding, outcome: str, item: Item, facts: Mapping[str, str]) -> str | None:
    if not finding.propose:
        return "not_proposed"
    if outcome != "success":
        return "task_not_successful"
    if not finding.evidence:
        return "no_evidence"
    if not finding.paths:
        return "no_paths"  # nobody could tell when it stops being true
    return "already_published" if item.text_sha256 in facts else None


def _for_assembly(config: NCPConfig) -> NCPConfig:
    """The project's configuration, as the assembly of a lifecycle context needs it. The original is not touched.

    Only what matches is shown, whole, and each item can be named. So nothing
    fills up an empty result, shortens an entry or merges two of them.
    """
    values = copy.deepcopy(config.values)
    settings = config.lifecycle
    if not config.knowledge.enabled:
        values["knowledge"] = {
            "enabled": True, "sidecar": settings.sidecar, "principal_scope": settings.principal_scope,
            "access_policy": settings.access_policy, "witness": settings.witness, "principal": settings.principal}
    values.setdefault("retrieval", {}).update(
        fallback_to_trust_recency_enabled=False, edge_expansion=False, diversity_lambda=1.0, reduce_fanin_enabled=False,
        reduce_fanin_auto_min_writers=0)
    values.setdefault("budget", {}).update(
        chunk_cap_default=settings.max_items, chunk_cap_high=settings.max_items, chunk_cap_critical=settings.max_items,
        recent_slot_budget=0, whisper_cap_default=0, whisper_cap_high=0, whisper_cap_critical=0)
    values.setdefault("distillation", {})["enabled"] = False
    return replace(config, values=values)

