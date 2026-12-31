"""How a finding becomes a fact of the repository: a person looks at evidence and says so.

A repeated finding, a passing test or a merge can put something in the queue.
Only a principal with the ``verify`` capability takes it out, and not one that
captured it. What gets published is a new statement with evidence of its own.
The private finding stays private, and the ledger only remembers that a
reviewer had looked at it.

None of this is an event of the contract or an MCP tool: a model cannot do it.
"""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from pydantic import Field, ValidationError, field_validator

from ncp.consistency.state import digest
from ncp.lifecycle import records
from ncp.intelligence.records import Time, is_a_time
from ncp.lifecycle.contract import Evidence, Paths, RepositoryId, Revision, Symbols, Token, _Shape
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.findings import add_detail, detail_of, has_detail, subject_of, verdicts_about
from ncp.lifecycle.knowledge import GuardedKnowledge, dependencies, describe, refusals
from ncp.lifecycle.matching import _last, terms
from ncp.lifecycle.reading import APPLIES
from ncp.lifecycle.records import Item
from ncp.lifecycle.redact import looks_secret, redact
from ncp.lifecycle.revisions import any_touches
from ncp.types import SubconsciousChunk

# How many of their words two statements about the same code share before a reviewer has to say how they relate.
_ALIKE = 0.5


class ReviewRefused(ValueError):
    """The decision was not made. Nothing changed."""


class ManifestFact(_Shape):
    statement: str = Field(min_length=1, max_length=1000)
    evidence: list[Evidence] = Field(min_length=1, max_length=10)
    paths: Paths = Field(min_length=1)
    symbols: Symbols = Field(default_factory=list)
    mandatory: bool = False
    subject: Token | None = None
    effective_at: Time | None = None

    _time = field_validator("effective_at")(is_a_time)


class Manifest(_Shape):
    """Facts to start with. ``Review.plan`` shows what would be loaded; ``Review.load`` wants the digest of that."""

    repository_id: RepositoryId
    revision: Revision
    facts: list[ManifestFact] = Field(min_length=1, max_length=500)


class Review:
    """The decisions of one authenticated reviewer."""

    def __init__(self, knowledge: GuardedKnowledge, principal: str) -> None:
        """``principal`` has to come from a token or another proof, never from an argument of a model."""
        self._knowledge = knowledge
        self._ledger = knowledge.ledger
        self._principal = principal
        knowledge.reviewer(principal)

    # -- looking -----------------------------------------------------------

    def waiting(self) -> list[dict[str, Any]]:
        """What waits, oldest first, out of the pipelines this reviewer may see."""
        with self._ledger.reading() as connection:
            found = records.candidates(connection)
        return [{"candidate_id": c.candidate_id, "kind": c.kind, "item_id": c.item.item_id,
                 "captured_by": c.item.created_by, "revision": c.item.revision, "evidence": len(c.item.evidence)}
                for c in found if self._may_see(c.item)]

    def show(self, candidate_id: str) -> dict[str, Any]:
        candidate = self._candidate(candidate_id)
        about = candidate.item
        return {
            "candidate_id": candidate_id, "kind": candidate.kind, "item_id": about.item_id, "text": self._text(about),
            "captured_by": about.created_by, "revision": about.revision, "paths": list(about.paths),
            "symbols": list(about.symbols), "mandatory": about.mandatory,
            "evidence": [{**e, "found": self._found(e, e["revision"])} for e in about.evidence],
            **self._checked_by_others(about),
        }

    def _checked_by_others(self, about: Item) -> dict[str, Any]:
        """What it is about, and how many runs have accepted or rejected it. A hint: nobody but the reviewer decides."""
        if self._knowledge.findings is None:
            return {}
        with self._ledger.reading() as connection:
            return {"subject": subject_of(connection, about.item_id),
                    "verifications": verdicts_about(connection, about.item_id)}

    def facts(self) -> list[dict[str, Any]]:
        with self._ledger.reading() as connection:
            found = records.facts(connection)
        return [{"item_id": f.item_id, "state": f.state, "revision": f.revision, "mandatory": f.mandatory,
                 "paths": list(f.paths), "symbols": list(f.symbols), "verified_by": f.created_by,
                 "evidence_ids": [e["evidence_id"] for e in f.evidence]} for f in found]

    # -- deciding ----------------------------------------------------------

    def publish(
        self, statement: str, *, evidence: Sequence[Mapping[str, str]], paths: Sequence[str], revision: str,
        symbols: Sequence[str] = (), candidate_id: str | None = None, mandatory: bool = False,
        supersedes: str | None = None, distinct_from: Sequence[str] = (), valid_days: float | None = None,
        attest: bool = False, subject: str | None = None, effective_at: str | None = None,
    ) -> dict[str, Any]:
        """Publish a statement as a fact of the repository, verified at ``revision``.

        The evidence is looked up in git. ``attest`` is for a project that git
        cannot answer for: the reviewer vouches that it is there. A fact that
        seems to be about the same as another one is refused, unless
        ``supersedes`` or ``distinct_from`` says how they relate. ``subject`` and
        ``effective_at`` are those of a finding, and need ``verified_findings``.
        """
        if self._knowledge.findings is None and (subject or effective_at):
            raise ReviewRefused("subject and effective_at need [lifecycle] verified_findings")
        try:
            entry = ManifestFact(statement=statement.strip(), paths=list(paths), symbols=list(symbols), mandatory=mandatory,
                                 subject=subject, effective_at=effective_at,
                                 evidence=[Evidence.model_validate({**e, "revision": revision}) for e in evidence])
        except ValidationError as exc:
            raise ReviewRefused(_first(exc)) from None
        if valid_days is not None and valid_days <= 0:
            raise ReviewRefused("valid_days has to be positive")
        if entry.effective_at is not None and datetime.fromisoformat(entry.effective_at).timestamp() > time.time():
            raise ReviewRefused("effective_at is in the future: publish it when it is so")
        if redact(entry.statement)[1] or any(looks_secret(v) for v in (
                *entry.paths, *entry.symbols, entry.subject or "", *(e.ref for e in entry.evidence))):
            raise ReviewRefused("the statement, a path or a reference looks like it has a secret in it")
        about = None if candidate_id is None else self._candidate(candidate_id).item
        if about is not None and about.kind == "finding" and about.created_by == self._principal:
            raise ReviewRefused("a finding is not verified by the principal that captured it")
        if about is not None and about.kind == "fact":
            supersedes = supersedes or about.item_id
        checked = self._checked(entry, revision, attest)
        with refusals(), self._ledger.writing() as connection:
            # Everything is looked at again while no other decision can be made.
            item = self._publish(connection, entry, checked, revision, about, candidate_id, supersedes,
                                 frozenset(distinct_from), valid_days)
        return {"item_id": item.item_id, "evidence_ids": [e["evidence_id"] for e in item.evidence],
                "revision": revision, "supersedes": supersedes}

    def _publish(
        self, connection: sqlite3.Connection, entry: ManifestFact, evidence: tuple[dict[str, str], ...], revision: str,
        about: Item | None, candidate_id: str | None, supersedes: str | None, distinct: frozenset[str],
        valid_days: float | None,
    ) -> Item:
        if candidate_id is not None and not records.candidates(connection, candidate_id):
            raise ReviewRefused("somebody else has decided about it")
        if about is not None and about.kind == "finding" and records.withdrawn_source(
                connection, about, facts_too=self._knowledge.findings is not None):
            raise ReviewRefused("something it was made from was withdrawn")
        facts = records.facts(connection)
        old = None
        if supersedes is not None:
            old = next((f for f in facts if f.item_id == supersedes and f.state in ("live", "stale")), None)
            if old is None:
                raise ReviewRefused("there is no such fact to supersede")
        words, text = terms(entry.statement), records.text_digest(entry.statement)
        subject = entry.subject
        effective_at: str | float | None = entry.effective_at
        # With verified_findings off as well: what was said about the old version is there when it is on again.
        detailed = self._knowledge.findings is not None or (old is not None and has_detail(connection, old.item_id))
        if old is not None:
            known = detail_of(connection, old.item_id)
            subject = subject or known.subject
            if old.text_sha256 == text:  # the same fact, looked at again: it is not newer than it was
                effective_at = effective_at or known.effective_at
                distinct |= known.distinct
        alike = [f.item_id for f in facts if f.state == "live" and f.item_id not in distinct and f is not old
                 and _alike(entry, words, text, f)]
        if alike:
            raise ReviewRefused(
                f"it may contradict or repeat {', '.join(alike)}; name them in supersedes or distinct_from")
        # The same decision, made again after a crash, has the same id. One made after a withdrawal has not.
        before = sum(1 for f in facts if f.text_sha256 == text and f.state != "live")
        item = Item(
            item_id="fact_" + digest(
                "lifecycle-fact", self._knowledge.settings.repository_id, text, revision, before, entry.mandatory,
                sorted(entry.paths), sorted(entry.symbols), [e["evidence_id"] for e in evidence])[:24],
            kind="fact", state="live", pipeline_id=self._knowledge.shared_pipeline, finding_key=None, text_sha256=text,
            terms=words, paths=dependencies(entry.paths, evidence), symbols=tuple(dict.fromkeys(entry.symbols)),
            evidence=evidence, revision=revision, created_by=self._principal, mandatory=entry.mandatory,
            valid_until=None if valid_days is None else time.time() + valid_days * 86400.0)
        ids = [e["evidence_id"] for e in evidence]
        store = self._knowledge.store
        if not store.write(SubconsciousChunk(
                chunk_id=item.item_id, layer="semantic",
                content=describe(entry.statement, entry.paths, entry.symbols, evidence), src="user_verified",
                base_trust=0.95, written_by=self._principal, pipeline_id=item.pipeline_id, scope="global",
                valid_to=item.valid_until, evidence_id=ids[0], source_refs=ids), allow_duplicate=True):
            raise ReviewRefused("the store did not keep it")
        if old is not None:
            store.supersede(old.item_id, item.item_id, override_verified=True)
            records.set_state(connection, [old.item_id], "replaced", replaced_by=item.item_id)
            records.decide(connection, old.item_id, "published", by=self._principal, result_id=item.item_id)
        records.add_item(connection, item)
        if detailed:
            add_detail(connection, item.item_id, run_id=None, effective_at=effective_at, subject=subject,
                       distinct=distinct)
        if about is not None:
            records.decide(connection, about.item_id, "published", by=self._principal, result_id=item.item_id,
                           candidate_id=candidate_id)
        return item

    def revalidate(self, item_id: str, *, revision: str, statement: str | None = None,
                   evidence: Sequence[Mapping[str, str]] | None = None, paths: Sequence[str] | None = None,
                   attest: bool = False) -> dict[str, Any]:
        """Publish a fact again, verified at ``revision``. The old version is superseded.

        What it is about stays. With the same words, so do the time since when it is so and what it is distinct from.
        """
        fact = self._fact(item_id)
        files = {e["ref"].partition("::" if e["kind"] == "test" else "#")[0] for e in fact.evidence}
        own = [path for path in fact.paths if path not in files] or list(fact.paths)
        return self.publish(
            statement or self._text(fact), evidence=fact.evidence_given() if evidence is None else evidence,
            paths=own if paths is None else paths, symbols=fact.symbols, revision=revision, mandatory=fact.mandatory,
            supersedes=item_id, attest=attest)

    def reject(self, candidate_id: str) -> None:
        """Nothing is published. For a fact that waits to be verified again, it stays withdrawn."""
        candidate = self._candidate(candidate_id)
        with self._ledger.writing() as connection:
            if not records.decide(connection, candidate.item.item_id, "rejected", by=self._principal,
                                  candidate_id=candidate_id):
                raise ReviewRefused("somebody else has decided about it")

    def revoke(self, item_id: str) -> list[str]:
        """The fact is wrong, or must not be shared. It is not shown again, and neither is what was made from it.

        The same goes for a finding that this reviewer may see. Facts that were published after looking at
        something made from it have evidence of their own, but nobody has asked whether that is enough: they are
        withheld, and wait to be verified again. Their ids are returned.
        """
        with self._ledger.reading() as connection:
            about = records.item(connection, item_id)
        if about is None or (about.kind == "finding" and not self._may_see(about)):
            raise ReviewRefused("there is no such fact")
        with refusals(), self._ledger.writing() as connection:
            self._knowledge.withdraw(
                item_id, by=self._principal, pipeline_id=about.pipeline_id if about.kind == "finding" else None)
            # Between facts alone, and with verified_findings off, this is as it always was.
            resting = records.facts_resting_on(connection, item_id) if (
                about.kind == "finding" or self._knowledge.findings is not None) else []
            records.set_state(connection, [item_id], "revoked")
            records.decide(connection, item_id, "withdrawn", by=self._principal)
            in_force = {fact.item_id for fact in records.facts(connection) if fact.state == "live"}
            self._knowledge.set_aside(connection, [i for i in resting if i in in_force], by=self._principal)
        return resting

    # -- starting with something -------------------------------------------

    def plan(self, manifest: Mapping[str, Any], *, attest: bool = False) -> dict[str, Any]:
        """What ``load`` would publish, what stands in the way, and the digest that ``load`` asks for."""
        read = self._manifest(manifest)
        entries = []
        for entry in read.facts:
            problem = None
            try:
                self._checked(entry, read.revision, attest)
            except ReviewRefused as exc:
                problem = str(exc)
            entries.append({"statement": entry.statement, "paths": list(entry.paths), "problem": problem})
        return {"repository_id": read.repository_id, "revision": read.revision, "facts": entries,
                "digest": digest("lifecycle-manifest", read.model_dump(mode="json"))}

    def load(self, manifest: Mapping[str, Any], reviewed: str, *, attest: bool = False) -> list[dict[str, Any]]:
        """Publish a manifest that was looked at before: ``reviewed`` is the digest of its plan."""
        plan = self.plan(manifest, attest=attest)
        if plan["digest"] != reviewed:
            raise ReviewRefused("this is not the manifest that was reviewed")
        if any(entry["problem"] for entry in plan["facts"]):
            raise ReviewRefused("the plan has problems; nothing was loaded")
        read = self._manifest(manifest)
        with self._ledger.reading() as connection:
            known = {f.text_sha256 for f in records.facts(connection) if f.state == "live"}
        return [
            self.publish(entry.statement, evidence=[e.model_dump() for e in entry.evidence], paths=entry.paths,
                         symbols=entry.symbols, revision=read.revision, mandatory=entry.mandatory, attest=attest,
                         subject=entry.subject, effective_at=entry.effective_at)
            for entry in read.facts if records.text_digest(entry.statement) not in known]

    def _manifest(self, manifest: Mapping[str, Any]) -> Manifest:
        try:
            read = Manifest.model_validate(manifest)
        except ValidationError as exc:
            raise ReviewRefused(_first(exc)) from None
        if read.repository_id != self._knowledge.settings.repository_id:
            raise ReviewRefused("the manifest belongs to another repository")
        return read

    # -- helpers -----------------------------------------------------------

    def _checked(self, entry: ManifestFact, revision: str, attest: bool) -> tuple[dict[str, str], ...]:
        """The evidence at ``revision``, with who has seen it: git, or only the reviewer."""
        git = self._knowledge.git
        if git.has(revision):  # nobody would ever see a change of a path that is misspelled
            for path in entry.paths:
                if not git.has_path(revision, path):
                    raise ReviewRefused(f"path {path} is not in {revision[:12]}")
        given = self._knowledge.evidence([{**e.model_dump(), "revision": revision} for e in entry.evidence])
        out = []
        for one in given:
            found = self._found(one, revision)
            if found is False:
                raise ReviewRefused(f"{one['kind']} {one['ref']} is not in {revision[:12]}")
            if found is None and not attest:
                raise ReviewRefused(f"git cannot answer for {revision[:12]} here; a reviewer has to attest the evidence")
            out.append({**one, "checked_by": "git" if found else "reviewer"})
        return tuple(out)

    def _found(self, evidence: Mapping[str, str], revision: str) -> bool | None:
        """Whether it is there in that revision. None if git does not know the revision."""
        git = self._knowledge.git
        if not git.has(revision):
            return None
        if evidence["kind"] == "commit":
            return git.has(evidence["ref"])
        path, _, name = evidence["ref"].partition("::" if evidence["kind"] == "test" else "#")
        text = git.read(revision, path)
        if text is None:
            return False
        test = name.rpartition("::")[2].partition("[")[0]
        return evidence["kind"] != "test" or not test or test.encode() in text

    def _candidate(self, candidate_id: str) -> records.Candidate:
        with self._ledger.reading() as connection:
            found = records.candidates(connection, candidate_id)
        if not found or not self._may_see(found[0].item):
            raise ReviewRefused("nothing waits under that id")
        return found[0]

    def _fact(self, item_id: str) -> Item:
        with self._ledger.reading() as connection:
            found = records.item(connection, item_id)
        if found is None or found.kind != "fact" or found.state not in ("live", "stale"):
            raise ReviewRefused("there is no such fact")
        return found

    def _may_see(self, item: Item) -> bool:
        try:
            self._knowledge.reviewer(self._principal, item.pipeline_id)
        except LifecycleError as exc:
            if exc.code != "access_denied":
                raise
            return False
        return True

    def _text(self, item: Item) -> str:
        """The statement, read as this reviewer: something held or hidden is not shown here either."""
        with refusals():
            guard = self._knowledge.guards.guard(item.pipeline_id, self._principal)
            record = guard.resolve([item.item_id]).records.get(item.item_id)
        if record is None:
            raise ReviewRefused("its text may not be read")
        return record.chunk.content.partition(APPLIES)[0].partition("\nevidence: ")[0]


def _alike(entry: ManifestFact, words: frozenset[str], text: str, fact: Item) -> bool:
    if fact.text_sha256 == text:
        return True
    if not (_last(entry.symbols) & _last(fact.symbols) or any_touches(entry.paths, fact.paths)):
        return False
    return len(words & fact.terms) >= _ALIKE * max(1, min(len(words), len(fact.terms)))


def _first(exc: ValidationError) -> str:
    found = exc.errors(include_input=False, include_url=False)[0]
    return f"{'.'.join(str(part) for part in found['loc'])}: {found['msg']}"
