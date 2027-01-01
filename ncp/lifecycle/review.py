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
from ncp.lifecycle.findings import _iso, add_detail, detail_of, has_detail, subject_of, verdicts_about
from ncp.lifecycle.knowledge import GuardedKnowledge, dependencies, describe, refusals
from ncp.lifecycle.ledger import new_id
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
                 "valid_until": _when(f.valid_until),
                 "evidence_ids": [e["evidence_id"] for e in f.evidence]} for f in found]

    # -- deciding ----------------------------------------------------------

    def publish(
        self, statement: str, *, evidence: Sequence[Mapping[str, str]], paths: Sequence[str], revision: str,
        symbols: Sequence[str] = (), candidate_id: str | None = None, mandatory: bool = False,
        supersedes: str | None = None, distinct_from: Sequence[str] = (), valid_days: float | None = None,
        attest: bool = False, subject: str | None = None, effective_at: str | None = None,
        request_id: str | None = None, permanent: bool = False,
    ) -> dict[str, Any]:
        """Publish a statement as a fact of the repository, verified at ``revision``.

        The evidence is looked up in git. ``attest`` is for a project that git
        cannot answer for: the reviewer vouches that it is there. A fact that
        seems to be about the same as another one is refused, unless
        ``supersedes`` or ``distinct_from`` says how they relate. ``subject`` and
        ``effective_at`` are those of a finding, and need ``verified_findings``.

        If ``supersedes`` already says exactly this, it stays the fact it is, with its time and its limit, and only
        the review is recorded: ``decision`` is then ``confirmed`` and not ``published``. Any difference makes a
        version of its own. With a ``request_id``, sending the same request again is the same review.

        A version that replaces a fact ends when that fact would have, whoever decides and whatever else is different.
        Only ``valid_days``, counted from now, or ``permanent`` changes that, and ``decision`` is then ``renewed``.
        Once the time of the old one is over, one of the two has to be given.
        """
        asked = None if request_id is None else digest("lifecycle-publish", {
            "statement": statement, "evidence": [dict(e) for e in evidence], "paths": list(paths), "revision": revision,
            "symbols": list(symbols), "candidate_id": candidate_id, "mandatory": mandatory, "supersedes": supersedes,
            "distinct_from": sorted(distinct_from), "valid_days": valid_days, "attest": attest, "subject": subject,
            "effective_at": effective_at, "permanent": permanent})
        if (known := self._answered(request_id, asked)) is not None:
            return known
        return self._decide(statement, evidence, paths, revision, symbols, candidate_id, mandatory, supersedes,
                            distinct_from, valid_days, permanent, attest, subject, effective_at, request_id, asked)

    def _decide(
        self, statement: str, evidence: Sequence[Mapping[str, str]], paths: Sequence[str], revision: str,
        symbols: Sequence[str], candidate_id: str | None, mandatory: bool, supersedes: str | None,
        distinct_from: Sequence[str], valid_days: float | None, permanent: bool, attest: bool, subject: str | None,
        effective_at: str | None, request_id: str | None, asked: str | None,
    ) -> dict[str, Any]:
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
        if valid_days is not None and permanent:
            raise ReviewRefused("it has valid_days or is permanent, not both")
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
        self.reconcile()
        with refusals(), self._ledger.writing() as connection:
            # Everything is looked at again while no other decision can be made.
            if (known := self._answered(request_id, asked, connection)) is not None:
                return known
            item, decision = self._publish(connection, entry, checked, revision, about, candidate_id, supersedes,
                                           frozenset(distinct_from), valid_days, permanent)
            answer = {"item_id": item.item_id, "evidence_ids": [e["evidence_id"] for e in item.evidence],
                      "revision": revision, "supersedes": None if decision == "confirmed" else supersedes,
                      "decision": decision, "valid_until": _when(item.valid_until)}
            records.add_review(connection, event_id=new_id("review"), by=self._principal, request_id=request_id,
                               asked=asked, candidate_id=candidate_id, answer=answer)
        # Only now: the store forgets the old version when the new one cannot be lost any more.
        if answer["supersedes"] is not None and not self._told_store():
            return {**answer, "pending": ["store"]}
        return answer

    def _answered(self, request_id: str | None, asked: str | None,
                  connection: sqlite3.Connection | None = None) -> dict[str, Any] | None:
        """What this request was answered before. A request that is sent again decides nothing."""
        if request_id is None:
            return None
        if connection is None:
            with self._ledger.reading() as connection:
                return self._answered(request_id, asked, connection)
        known = records.reviewed(connection, self._principal, request_id)
        if known is None:
            return None
        if known[0] != asked:
            raise ReviewRefused("this request_id was used for another decision")
        fact = records.item(connection, known[1]["item_id"])
        if fact is None or fact.state == "revoked":
            raise ReviewRefused("this request was carried out, and the fact was withdrawn since")
        return known[1]

    def _publish(
        self, connection: sqlite3.Connection, entry: ManifestFact, evidence: tuple[dict[str, str], ...], revision: str,
        about: Item | None, candidate_id: str | None, supersedes: str | None, distinct: frozenset[str],
        valid_days: float | None, permanent: bool,
    ) -> tuple[Item, str]:
        """The fact that is in force now, and what was decided: ``published``, ``confirmed`` or ``renewed``."""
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
        limit = None if old is None else old.valid_until
        renewed = limit is not None and (valid_days is not None or permanent)
        if limit is not None and limit <= time.time() and not renewed:
            raise ReviewRefused("its time is over: say how long it holds from now on, with valid_days or permanent")
        if old is not None and not renewed and valid_days is None and self._same(
                connection, old, entry, evidence, revision, subject, effective_at, distinct, detailed):
            if about is not None:
                records.decide(connection, about.item_id, "published", by=self._principal, result_id=old.item_id,
                               candidate_id=candidate_id)
            return old, "confirmed"
        before = sum(1 for f in facts if f.text_sha256 == text)
        item_id, valid_until = self._version(
            [self._knowledge.settings.repository_id, text, revision, before, entry.mandatory, sorted(entry.paths),
             sorted(entry.symbols), [e["evidence_id"] for e in evidence]],
            valid_days, None if permanent else limit)
        item = Item(
            item_id=item_id,
            kind="fact", state="live", pipeline_id=self._knowledge.shared_pipeline, finding_key=None, text_sha256=text,
            terms=words, paths=dependencies(entry.paths, evidence), symbols=tuple(dict.fromkeys(entry.symbols)),
            evidence=evidence, revision=revision, created_by=self._principal, mandatory=entry.mandatory,
            valid_until=valid_until)
        if any(f.item_id == item.item_id for f in facts):  # it would take the place of itself, or of something that is over
            raise ReviewRefused("this version is already there")
        ids = [e["evidence_id"] for e in evidence]
        store = self._knowledge.store
        if not store.write(SubconsciousChunk(
                chunk_id=item.item_id, layer="semantic",
                content=describe(entry.statement, entry.paths, entry.symbols, evidence), src="user_verified",
                base_trust=0.95, written_by=self._principal, pipeline_id=item.pipeline_id, scope="global",
                valid_to=item.valid_until, evidence_id=ids[0], source_refs=ids), allow_duplicate=True):
            raise ReviewRefused("the store did not keep it")
        records.add_item(connection, item)
        if old is not None:
            records.set_state(connection, [old.item_id], "replaced", replaced_by=item.item_id)
            records.decide(connection, old.item_id, "published", by=self._principal, result_id=item.item_id)
        if detailed:
            add_detail(connection, item.item_id, run_id=None, effective_at=effective_at, subject=subject,
                       distinct=distinct)
        if about is not None:
            records.decide(connection, about.item_id, "published", by=self._principal, result_id=item.item_id,
                           candidate_id=candidate_id)
        return item, "renewed" if renewed else "published"

    def _version(self, decision: list[Any], valid_days: float | None, limit: float | None) -> tuple[str, float | None]:
        """The id of a new version, and when it ends: after ``valid_days``, or else at ``limit``.

        The same decision, made again after a crash, has the same id, and the store may have it already. Its time
        has started then, and does not start again. A decision with another limit has another id, because the store
        keeps the limit that a chunk was first written with. So has one of another reviewer, if somebody else's is
        there, and one that is made when what is there is over.
        """
        more: list[Any] = [] if valid_days is None and limit is None else [valid_days, limit]
        while True:
            item_id = "fact_" + digest("lifecycle-fact", *decision, *more)[:24]
            left = self._knowledge.store.get_chunk_records_by_ids([item_id]).get(item_id, {}).get("chunk")
            if left is None:
                return item_id, limit if valid_days is None else time.time() + valid_days * 86400.0
            if left.written_by == self._principal and (left.valid_to is None or left.valid_to > time.time()):
                return item_id, limit if valid_days is None else left.valid_to
            more.append(item_id)

    def _same(
        self, connection: sqlite3.Connection, old: Item, entry: ManifestFact, evidence: tuple[dict[str, str], ...],
        revision: str, subject: str | None, effective_at: str | float | None, distinct: frozenset[str],
        detailed: bool,
    ) -> bool:
        """Whether ``old`` is in force and this decision, which gives no limit, says nothing that it does not say.

        The same revision or the same id is not enough. Another reviewer, or git instead of a reviewer's word, is
        another authority.
        """
        if old.state != "live":
            return False
        if (old.revision, old.created_by, old.mandatory, old.pipeline_id, old.text_sha256) != (
                revision, self._principal, entry.mandatory, self._knowledge.shared_pipeline,
                records.text_digest(entry.statement)):
            return False
        if set(old.paths) != set(dependencies(entry.paths, evidence)) or set(old.symbols) != set(entry.symbols) or (
                {tuple(sorted(e.items())) for e in old.evidence} != {tuple(sorted(e.items())) for e in evidence}):
            return False
        if detailed:
            known = detail_of(connection, old.item_id)
            since = datetime.fromisoformat(effective_at).timestamp() if isinstance(effective_at, str) else effective_at
            if (known.subject, known.effective_at) != (subject, since) or not distinct <= known.distinct:
                return False
        # The ledger does not know how it is written, or whether an older package has ended it in the store.
        kept = self._knowledge.store.get_chunks_by_ids([old.item_id])
        return bool(kept) and kept[0].superseded_by is None and kept[0].content == describe(
            entry.statement, entry.paths, entry.symbols, evidence)

    def revalidate(self, item_id: str, *, revision: str, statement: str | None = None,
                   evidence: Sequence[Mapping[str, str]] | None = None, paths: Sequence[str] | None = None,
                   attest: bool = False, request_id: str | None = None, valid_days: float | None = None,
                   permanent: bool = False) -> dict[str, Any]:
        """Publish a fact again, verified at ``revision``. The old version is superseded.

        What it is about stays, and so does its time limit, unless ``valid_days`` or ``permanent`` renews it. With the
        same words, so do the time since when it is so and what it is distinct from.
        Where nothing has changed since it was verified, the fact stays as it is: see :meth:`publish`.
        """
        asked = None if request_id is None else digest("lifecycle-revalidate", {
            "item_id": item_id, "revision": revision, "statement": statement, "attest": attest,
            "evidence": None if evidence is None else [dict(e) for e in evidence],
            "paths": None if paths is None else list(paths), "valid_days": valid_days, "permanent": permanent})
        if (known := self._answered(request_id, asked)) is not None:
            return known
        fact = self._fact(item_id)
        files = {e["ref"].partition("::" if e["kind"] == "test" else "#")[0] for e in fact.evidence}
        own = [path for path in fact.paths if path not in files] or list(fact.paths)
        return self._decide(
            statement or self._text(fact), fact.evidence_given() if evidence is None else evidence,
            own if paths is None else paths, revision, fact.symbols, None, fact.mandatory, item_id, (), valid_days,
            permanent, attest, None, None, request_id, asked)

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
        self.reconcile()  # or the store would go back to a version that this one has replaced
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

    # -- what was decided, and what an interruption left behind --------------

    def log(self, item_id: str | None = None) -> list[dict[str, Any]]:
        """Each time a fact was published, confirmed or renewed, oldest first, with the time limit it had from then on.

        Facts from before this was kept have no entry.
        """
        with self._ledger.reading() as connection:
            found = records.reviews(connection)
        return [{key: value for key, value in event.items() if key != "settled"}
                for event in found if item_id is None or event["item_id"] == item_id]

    def audit(self) -> list[dict[str, Any]]:
        """Facts that are over although nothing took their place, and where ledger and store differ. Changes nothing.

        ``replaces_itself`` and ``no_successor`` need a decision: whether the fact still holds is not in the ledger.
        ``not_in_store`` is a fact in force that nobody is shown. Verify any of these again, or publish it anew.
        ``store_not_told`` is left over from an interruption, and :meth:`reconcile` finishes it.
        """
        with self._ledger.reading() as connection:
            found = records.without_successor(connection)
            now = time.time()
            live = [fact.item_id for fact in records.facts(connection) if fact.state == "live" and (
                fact.valid_until is None or fact.valid_until > now)]  # the store does not show what has expired
            waiting = {event["replaces"]: "store_not_told" for event in records.reviews(connection) if not event["settled"]}
        kept = {chunk.chunk_id for chunk in self._knowledge.store.get_chunks_by_ids(live)}
        found |= {item_id: "not_in_store" for item_id in live if item_id not in kept}
        return [{"item_id": item_id, "problem": problem} for item_id, problem in sorted({**waiting, **found}.items())]

    def reconcile(self) -> int:
        """Tell the store about replacements it was not told of. How many. No decision is made or undone by it."""
        with self._ledger.reading() as connection:
            waiting = [event for event in records.reviews(connection) if not event["settled"]]
        for event in waiting:
            store, old = self._knowledge.store, event["replaces"]
            if not store.supersede(old, event["item_id"], override_verified=True) and store.get_chunks_by_ids([old]):
                raise LifecycleError("memory_unavailable", "the store did not replace a fact")
        if waiting:
            with self._ledger.writing() as connection:
                records.settle(connection, [event["event_id"] for event in waiting])
        return len(waiting)

    def _told_store(self) -> bool:
        """The decision is made either way. If the store cannot be reached, the next review tells it."""
        try:
            self.reconcile()
        except Exception:
            return False
        return True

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


def _when(at: float | None) -> str | None:
    return None if at is None else _iso(at)


def _first(exc: ValidationError) -> str:
    found = exc.errors(include_input=False, include_url=False)[0]
    return f"{'.'.join(str(part) for part in found['loc'])}: {found['msg']}"
