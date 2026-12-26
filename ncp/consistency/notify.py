"""Feature 07: targeted warnings.

``plan_recipients`` decides who is told and why; it runs inside the
transaction that opens the holds. ``deliver_due`` sends what is queued,
at least once, under a stable whisper id; ``receive`` makes a redelivery
harmless. Delivery never touches holds: an expired, failed or suppressed
warning leaves them open, and ``warnings`` lists it either way.
"""

from __future__ import annotations

import json
import logging
import math
import sqlite3
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal, Protocol
from uuid import UUID, uuid4

from ncp import api
from ncp.consistency.access import (
    Grant, PrincipalDirectory, Scope, authorize, require_token,
)
from ncp.consistency.clock import Clock
from ncp.consistency.contracts import link, watch
from ncp.consistency.errors import (
    AccessDenied, EvidenceUnavailable, InvalidInput, NotFound, TransportDisabled,
)
from ncp.consistency.impact import Committed
from ncp.consistency.sources import Sources, SourceState, token_head
from ncp.consistency.state import Sidecar, digest, dumps
from ncp.types import AlertPayload, Whisper

logger = logging.getLogger(__name__)

SENDER = "ncp_consistency"
ALERT_CODE = "ncp_consistency_stale"
MAX_SUBSCRIPTIONS = 500
MAX_OWN_SUBSCRIPTIONS = 100
# Warnings expired by one ``deliver_due`` call.
MAX_EXPIRED = 200


@dataclass(frozen=True, slots=True)
class DeliveryPolicy:
    ttl_seconds: float = 3600.0
    # Per recipient: at most ``budget`` sends in any ``budget_window_seconds``.
    budget: int = 20
    budget_window_seconds: float = 3600.0
    max_attempts: int = 5
    backoff_seconds: float = 5.0
    max_backoff_seconds: float = 300.0
    # A sender that died holding a claim is retried after this long.
    claim_seconds: float = 30.0

    def __post_init__(self) -> None:
        if min(self.budget, self.max_attempts) < 1 or min(
            self.ttl_seconds, self.budget_window_seconds, self.backoff_seconds, self.claim_seconds
        ) <= 0:
            raise InvalidInput("delivery limits must be positive")


@dataclass(frozen=True, slots=True)
class Subscription:
    """An explicit interest in a source, or in entities reachable in the ontology."""

    subscription_id: str
    principal: str
    kind: Literal["source", "ontology"]
    role: str
    source_id: str | None = None
    entity_id: str | None = None
    relation_types: tuple[str, ...] = ()
    max_hops: int = 1


@dataclass(frozen=True, slots=True)
class RecipientDecision:
    """One line of the recipient decision log."""

    recipient: str
    notify: bool
    # active_contract | subscription:<role> | ontology_path:<role> |
    # no_matching_path | ontology_unavailable | not_authorized | duplicate_revision
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {"recipient": self.recipient, "notify": self.notify, "reason": self.reason}


@dataclass(frozen=True, slots=True)
class DeliveryReport:
    sent: tuple[str, ...] = ()
    retried: tuple[str, ...] = ()
    deferred: tuple[str, ...] = ()
    expired: tuple[str, ...] = ()
    # Not deliverable any more: access revoked, or out of attempts. Still listed by ``warnings``.
    suppressed: tuple[str, ...] = ()
    failed: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, list[str]]:
        return {name: list(getattr(self, name)) for name in self.__slots__}


class Transport(Protocol):
    def send(self, whisper: Whisper) -> None:
        """Hand over one whisper. Raise on failure; sending the same id twice must be safe."""


class WhisperTransport:
    """Sends through the baseline ``ncp.api.emit``."""

    def __init__(self, sources: Sources) -> None:
        self._sources = sources

    def send(self, whisper: Whisper) -> None:
        api.emit(whisper, store=self._sources.store, config=self._sources.config)  # type: ignore[arg-type]


class DisabledTransport:
    """Delivery switched off: warnings stay queued and visible until they expire."""

    def send(self, whisper: Whisper) -> None:
        raise TransportDisabled("notification delivery is disabled")


class OntologyPaths(Protocol):
    def connects(
        self, scope: Scope, grant: Grant, start: str, targets: frozenset[str],
        relation_types: tuple[str, ...], max_hops: int,
    ) -> bool:
        """Whether this principal may follow the given relations from ``start`` to a target."""


class FacadeOntologyPaths:
    """Paths over verified relations of the pipeline's ontology, read with the
    subscriber's own authority as NCP itself maps it."""

    def __init__(self, facade: Any, *, tenant_id: str = "default") -> None:
        self._facade = facade
        self._tenant_id = tenant_id

    def connects(
        self, scope: Scope, grant: Grant, start: str, targets: frozenset[str],
        relation_types: tuple[str, ...], max_hops: int,
    ) -> bool:
        from ncp.ontology.facade import auth_context_for
        from ncp.ontology.models import GraphQuery

        if not self._facade.enabled:
            raise EvidenceUnavailable("the ontology is disabled")
        auth = auth_context_for(
            grant.principal, scope.pipeline_id, config=self._facade.config, tenant_id=self._tenant_id
        )
        found = self._facade.store.traverse(
            GraphQuery(seeds=(UUID(start),), relation_types=relation_types, max_hops=max_hops,
                       max_nodes=100, max_edges=200, verified_only=True),
            auth=auth,
        )
        return any(str(node) in targets for path in found.paths for node in path.nodes)


class Notifier:
    def __init__(
        self, state: Sidecar, sources: Sources, directory: PrincipalDirectory, clock: Clock, *,
        transport: Transport | None = None, policy: DeliveryPolicy | None = None,
        ontology: OntologyPaths | None = None,
    ) -> None:
        self.state = state
        self.sources = sources
        self.directory = directory
        self.clock = clock
        self.transport = transport or WhisperTransport(sources)
        self.policy = policy or DeliveryPolicy()
        self.ontology = ontology

    # -- subscriptions ---------------------------------------------------

    def subscribe(
        self, scope: Scope, *, role: str, expires_at: float, source_id: str | None = None,
        entity_id: str | None = None, relation_types: Sequence[str] = (), max_hops: int = 1,
    ) -> Subscription:
        """Ask to be warned about one source, or about sources reachable from an entity."""
        grant = authorize(self.directory, scope)
        require_token(role, "role", limit=64)
        now = self.clock.now()
        if not math.isfinite(expires_at) or expires_at <= now:
            raise InvalidInput("expires_at must be a future epoch time")
        if (source_id is None) == (entity_id is None):
            raise InvalidInput("subscribe to exactly one of source_id or entity_id")
        kind: Literal["source", "ontology"] = "ontology"
        watched: list[SourceState] = []
        if source_id is not None:
            kind = "source"
            require_token(source_id, "source_id")
            watched.append(self._read(source_id, scope, grant))
        else:
            _require_uuid(entity_id)
            if not relation_types or not 1 <= max_hops <= 5:
                raise InvalidInput("an ontology subscription names its relation types and 1 to 5 hops")
            for relation in relation_types:
                require_token(relation, "relation_type")
        subscription = Subscription(
            f"nsub_{uuid4().hex}", scope.principal, kind, role, source_id, entity_id,
            tuple(relation_types), max_hops,
        )
        with self.state.transaction() as connection:
            active, own = connection.execute(
                "SELECT count(*), coalesce(sum(principal=?), 0) FROM subscriptions WHERE principal_scope=?"
                " AND pipeline_id=? AND status='active' AND expires_at>?", (scope.principal, *scope.key, now),
            ).fetchone()
            if own >= MAX_OWN_SUBSCRIPTIONS or active >= MAX_SUBSCRIPTIONS:
                raise InvalidInput(f"at most {MAX_OWN_SUBSCRIPTIONS} active subscriptions per principal"
                                   f" and {MAX_SUBSCRIPTIONS} per pipeline")
            watch(connection, scope, watched, now)
            connection.execute(
                "INSERT INTO subscriptions VALUES (?,?,?,?,?,?,?,'active',?,?)",
                (*scope.key, subscription.subscription_id, scope.principal, kind,
                 dumps({"source_id": source_id, "entity_id": entity_id,
                        "relation_types": list(relation_types), "max_hops": max_hops}),
                 role, float(expires_at), now),
            )
            self.state.audit(connection, scope, "subscribed", "subscription", subscription.subscription_id,
                             to_state="active", kind=kind, access_filtered=grant.access_filter is not None)
        return subscription

    def cancel(self, subscription_id: str, scope: Scope) -> None:
        authorize(self.directory, scope)
        with self.state.transaction() as connection:
            changed = connection.execute(
                "UPDATE subscriptions SET status='cancelled' WHERE principal_scope=? AND pipeline_id=?"
                " AND subscription_id=? AND principal=? AND status='active'",
                (*scope.key, subscription_id, scope.principal),
            ).rowcount
            if not changed:
                raise NotFound("subscription not found")
            self.state.audit(connection, scope, "unsubscribed", "subscription", subscription_id,
                             from_state="active", to_state="cancelled")

    def describe_source(self, source_id: str, entity_id: str, scope: Scope) -> None:
        """Say which ontology entity a source describes, so ontology subscriptions can match it."""
        grant = authorize(self.directory, scope)
        _require_uuid(entity_id)
        described = self._read(source_id, scope, grant)
        with self.state.transaction() as connection:
            watch(connection, scope, [described], self.clock.now())
            link(connection, scope, source_id, "entity", entity_id, "describes", required=False,
                 now=self.clock.now())
            self.state.audit(connection, scope, "source_described", "source", source_id, entity=entity_id)

    # -- planning --------------------------------------------------------

    def subscriptions(self, connection: sqlite3.Connection, scope: Scope) -> list[Subscription]:
        rows = connection.execute(
            "SELECT * FROM subscriptions WHERE principal_scope=? AND pipeline_id=? AND status='active'"
            " AND expires_at>? ORDER BY created_at, subscription_id LIMIT ?",
            (*scope.key, self.clock.now(), MAX_SUBSCRIPTIONS),
        ).fetchall()
        out = []
        for row in rows:
            selector = json.loads(row["selector_json"])
            out.append(Subscription(
                row["subscription_id"], row["principal"], row["kind"], row["role"], selector["source_id"],
                selector["entity_id"], tuple(selector["relation_types"]), selector["max_hops"],
            ))
        return out

    def prepare(self, scope: Scope, chunk_ids: frozenset[str]) -> dict[str, str]:
        """Evaluate ontology subscriptions before the transaction: subscription id -> outcome.

        An ontology failure is recorded as a decision; it never blocks holds.
        """
        concerned = sorted(chunk_ids)
        entities: set[str] = set()
        with self.state.read() as connection:
            items = [i for i in self.subscriptions(connection, scope) if i.kind == "ontology"]
            for start in range(0, len(concerned) if items else 0, 400):
                batch = concerned[start:start + 400]
                rows = connection.execute(
                    "SELECT dependent_id FROM dependencies WHERE principal_scope=? AND pipeline_id=?"
                    f" AND dependent_kind='entity' AND source_id IN ({','.join('?' * len(batch))})",
                    (*scope.key, *batch),
                ).fetchall()
                entities.update(row["dependent_id"] for row in rows)
        outcomes: dict[str, str] = {}
        for item in items:
            grant = self._grant(scope, item.principal)
            outcome = "no_matching_path"
            if grant is not None and entities and item.entity_id is not None:
                if item.entity_id in entities:
                    outcome = "matched"
                elif self.ontology is None:
                    outcome = "ontology_unavailable"
                else:
                    try:
                        if self.ontology.connects(scope, grant, item.entity_id, frozenset(entities),
                                                  item.relation_types, item.max_hops):
                            outcome = "matched"
                    except Exception:  # a broken or slow ontology must not stop invalidation
                        logger.warning("ontology path check failed", exc_info=True)
                        outcome = "ontology_unavailable"
            outcomes[item.subscription_id] = outcome
        return outcomes

    def plan_recipients(
        self, impact: Committed, subscriptions: Iterable[Subscription], scope: Scope
    ) -> list[RecipientDecision]:
        """Who should hear about ``impact``: contract owners, then subscribers, then ontology paths.

        One decision per principal; the strongest reason wins. Nobody without
        current access to the pipeline is planned for, and access is checked
        again when the warning is sent.
        """
        decisions: dict[str, RecipientDecision] = {}
        concerned = impact.lineage | impact.affected
        paths: dict[str, str] = impact.prepared or {}

        def decide(principal: str, reason: str) -> None:
            if principal in decisions and decisions[principal].notify:
                return
            allowed = self._grant(scope, principal) is not None
            decisions[principal] = RecipientDecision(principal, allowed, reason if allowed else "not_authorized")

        for owner in impact.contract_owners:
            decide(owner, "active_contract")
        items = list(subscriptions)
        for item in items:
            if item.kind == "source" and item.source_id in concerned:
                decide(item.principal, f"subscription:{item.role}")
        for item in items:
            if paths.get(item.subscription_id) == "matched":
                decide(item.principal, f"ontology_path:{item.role}")
        for item in items:
            missed = paths.get(item.subscription_id, "no_matching_path")
            decisions.setdefault(item.principal, RecipientDecision(item.principal, False, missed))
        return list(decisions.values())

    def enqueue(self, connection: sqlite3.Connection, scope: Scope, impact: Committed) -> None:
        """Queue the warnings for ``impact`` in the transaction that opens its holds."""
        now = self.clock.now()
        log = []
        marks = ",".join("?" * len(impact.lineage))
        for decision in self.plan_recipients(impact, self.subscriptions(connection, scope), scope):
            if decision.notify:
                latest = connection.execute(
                    "SELECT event_id, affected_revision, expires_at FROM outbox WHERE principal_scope=?"
                    f" AND pipeline_id=? AND recipient=? AND source_id IN ({marks}) ORDER BY seq DESC LIMIT 1",
                    (*scope.key, decision.recipient, *sorted(impact.lineage)),
                ).fetchone()
                if latest is not None and latest["event_id"] == impact.event_id:
                    continue  # a resumed walk reached the same recipient again
                if (latest is not None and latest["affected_revision"] == impact.affected_revision
                        and latest["expires_at"] > now):
                    # The same change noticed twice, e.g. by an event and by polling.
                    log.append(RecipientDecision(decision.recipient, False, "duplicate_revision"))
                    continue
                key = (*scope.key, impact.event_id, decision.recipient, impact.affected_revision)
                connection.execute(
                    "INSERT INTO outbox (principal_scope, pipeline_id, event_id, recipient, affected_revision,"
                    " source_id, whisper_id, impact_ref, status, reason, next_attempt_at, expires_at, created_at)"
                    " VALUES (?,?,?,?,?,?,?,?,'pending',?,?,?,?) ON CONFLICT DO NOTHING",
                    (*key, impact.source_id, "wsp_" + digest(*key)[:32], impact.impact_ref, decision.reason,
                     now, now + self.policy.ttl_seconds, now),
                )
            log.append(decision)
        if log:
            self.state.audit(connection, scope, "recipients_planned", "impact", impact.event_id,
                             decisions=[d.to_dict() for d in log])

    def decision_log(self, change_id: str, scope: Scope) -> list[dict[str, Any]]:
        """Recipient decisions for one impact. Reviewers only: it names other principals."""
        authorize(self.directory, scope, reviewer=True)
        rows = self.state.timeline(scope, "impact", change_id)
        return [d for row in rows if row["action"] == "recipients_planned" for d in row["decisions"]]

    # -- delivery --------------------------------------------------------

    def deliver_due(self, now: float, limit: int, scope: Scope) -> DeliveryReport:
        """Send up to ``limit`` due warnings for this pipeline.

        Each one is claimed in a transaction, sent outside it, then recorded.
        A crash after sending leaves the claim to lapse, and the same whisper
        id is sent again.
        """
        authorize(self.directory, scope)
        if limit < 1:
            raise InvalidInput("limit must be at least 1")
        expired = self._expire(now, scope)
        out: dict[str, list[str]] = {n: [] for n in DeliveryReport.__slots__}
        out["expired"].extend(expired)
        with self.state.read() as connection:
            due = [row["whisper_id"] for row in connection.execute(
                "SELECT whisper_id FROM outbox WHERE principal_scope=? AND pipeline_id=? AND expires_at>? AND"
                " ((status IN ('pending', 'deferred') AND next_attempt_at<=?)"
                "  OR (status='inflight' AND claim_expires_at<=?)) ORDER BY next_attempt_at, seq LIMIT ?",
                (*scope.key, now, now, now, limit),
            )]
        for whisper_id in due:
            outcome = self._deliver(whisper_id, now, scope)
            if outcome is not None:
                out[outcome].append(whisper_id)
        return DeliveryReport(**{name: tuple(ids) for name, ids in out.items()})

    def _deliver(self, whisper_id: str, now: float, scope: Scope) -> str | None:
        token = uuid4().hex
        with self.state.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM outbox WHERE whisper_id=? AND expires_at>? AND"
                " ((status IN ('pending', 'deferred') AND next_attempt_at<=?)"
                "  OR (status='inflight' AND claim_expires_at<=?))",
                (whisper_id, now, now, now),
            ).fetchone()
            if row is None:
                return None  # another sender has it
            if row["status"] == "inflight" and row["attempts"] >= self.policy.max_attempts:
                self._finish(connection, row, "failed", "attempts_exhausted")
                return "failed"
            free_at = self._budget_free_at(connection, scope, row["recipient"], now)
            if free_at is not None:
                self._finish(connection, row, "deferred", "budget_exhausted", next_attempt_at=free_at)
                return "deferred"
            connection.execute(
                "UPDATE outbox SET status='inflight', claim_token=?, claim_expires_at=?, attempts=attempts+1"
                " WHERE seq=?",
                (token, now + self.policy.claim_seconds, row["seq"]),
            )
        attempt = int(row["attempts"]) + 1
        # Checked as late as possible: a revocation after planning stops the warning.
        grant = self._grant(scope, row["recipient"])
        if grant is None or not self._may_hear(row, scope, grant):
            return self._settle(row, token, "suppressed", "access_revoked")
        try:
            self.transport.send(self._whisper(row, scope, grant, now))
        except TransportDisabled:
            return self._settle(row, token, "deferred", "transport_disabled", refund=True,
                                next_attempt_at=now + self.policy.max_backoff_seconds)
        except Exception as exc:  # any transport failure is retried, then reported
            if attempt >= self.policy.max_attempts:
                return self._settle(row, token, "failed", type(exc).__name__)
            delay = min(self.policy.max_backoff_seconds, self.policy.backoff_seconds * 2 ** (attempt - 1))
            outcome = self._settle(row, token, "pending", type(exc).__name__, next_attempt_at=now + delay)
            return "retried" if outcome else None
        return self._settle(row, token, "sent", row["reason"], sent_at=now)

    def _settle(
        self, row: sqlite3.Row, token: str, status: str, reason: str, *, refund: bool = False,
        next_attempt_at: float | None = None, sent_at: float | None = None,
    ) -> str | None:
        with self.state.transaction() as connection:
            owned = connection.execute(
                "SELECT 1 FROM outbox WHERE seq=? AND status='inflight' AND claim_token=?", (row["seq"], token)
            ).fetchone()
            if owned is None:
                return None  # the claim lapsed and another sender took over
            self._finish(connection, row, status, reason, next_attempt_at=next_attempt_at, sent_at=sent_at)
            if refund:
                connection.execute("UPDATE outbox SET attempts=attempts-1 WHERE seq=?", (row["seq"],))
        return status

    def _finish(
        self, connection: sqlite3.Connection, row: sqlite3.Row, status: str, reason: str,
        *, next_attempt_at: float | None = None, sent_at: float | None = None,
    ) -> None:
        connection.execute(
            "UPDATE outbox SET status=?, reason=?, next_attempt_at=coalesce(?, next_attempt_at), sent_at=?,"
            " claim_token=NULL, claim_expires_at=NULL WHERE seq=?",
            (status, reason, next_attempt_at, sent_at, row["seq"]),
        )
        scope = Scope(row["principal_scope"], row["pipeline_id"], SENDER)
        self.state.audit(connection, scope, "delivery", "whisper", row["whisper_id"],
                         from_state=row["status"], to_state=status, reason=reason)

    def _expire(self, now: float, scope: Scope) -> list[str]:
        with self.state.transaction() as connection:
            rows = connection.execute(
                "UPDATE outbox SET status='expired', reason='ttl_elapsed', claim_token=NULL, claim_expires_at=NULL"
                " WHERE seq IN (SELECT seq FROM outbox WHERE principal_scope=? AND pipeline_id=? AND expires_at<=?"
                "  AND status IN ('pending', 'deferred', 'inflight') ORDER BY seq LIMIT ?) RETURNING whisper_id",
                (*scope.key, now, MAX_EXPIRED),
            ).fetchall()
            for row in rows:
                self.state.audit(connection, scope, "delivery", "whisper", row["whisper_id"],
                                 to_state="expired", reason="ttl_elapsed")
        return [row["whisper_id"] for row in rows]

    def _budget_free_at(
        self, connection: sqlite3.Connection, scope: Scope, recipient: str, now: float
    ) -> float | None:
        """None if a send fits the recipient's budget now, else when one will."""
        window = self.policy.budget_window_seconds
        rows = connection.execute(
            "SELECT coalesce(sent_at, ?) AS at FROM outbox WHERE principal_scope=? AND pipeline_id=?"
            " AND recipient=? AND ((status='sent' AND sent_at>?) OR (status='inflight' AND claim_expires_at>?))"
            " ORDER BY at DESC LIMIT ?",
            (now, *scope.key, recipient, now - window, now, self.policy.budget),
        ).fetchall()
        return None if len(rows) < self.policy.budget else float(rows[-1]["at"]) + window

    def _whisper(self, row: sqlite3.Row, scope: Scope, grant: Grant, now: float) -> Whisper:
        """A reference only: no source id, content, reason or other recipient."""
        return Whisper(
            whisper_id=row["whisper_id"], from_agent=SENDER, target=grant.agent_id, whisper_type="alert",
            payload=AlertPayload(
                alert_code=ALERT_CODE,
                description="A dependency changed. Validate your contracts before acting.",
            ),
            confidence=1.0, ref=row["impact_ref"], pipeline_id=scope.pipeline_id, created_at=now,
            ttl_seconds=max(1, math.ceil(row["expires_at"] - now)),
        )

    # -- receiver side ---------------------------------------------------

    def receive(self, whisper: Whisper, scope: Scope) -> bool:
        """Record a delivery. True the first time this principal sees the id, False for a repeat."""
        grant = authorize(self.directory, scope)
        with self.state.transaction() as connection:
            row = connection.execute(
                "SELECT seq FROM outbox WHERE principal_scope=? AND pipeline_id=? AND whisper_id=? AND recipient=?",
                (*scope.key, whisper.whisper_id, scope.principal),
            ).fetchone()
            if row is None or whisper.target != grant.agent_id:
                raise NotFound("not a consistency warning for this principal")
            now = self.clock.now()
            deliveries = connection.execute(
                "INSERT INTO receipts VALUES (?,?,?,?,?,1) ON CONFLICT DO UPDATE SET deliveries=deliveries+1"
                " RETURNING deliveries",
                (*scope.key, scope.principal, whisper.whisper_id, now),
            ).fetchone()["deliveries"]
            connection.execute("UPDATE outbox SET acked_at=coalesce(acked_at, ?) WHERE seq=?", (now, row["seq"]))
        return int(deliveries) == 1

    def warnings(self, scope: Scope, *, limit: int = 100) -> list[dict[str, Any]]:
        """This principal's warnings in every delivery state, newest first."""
        authorize(self.directory, scope)
        with self.state.read() as connection:
            rows = connection.execute(
                "SELECT whisper_id, impact_ref, status, reason, attempts, created_at, expires_at, sent_at, acked_at"
                " FROM outbox WHERE principal_scope=? AND pipeline_id=? AND recipient=? ORDER BY seq DESC LIMIT ?",
                (*scope.key, scope.principal, max(1, limit)),
            ).fetchall()
        return [dict(row) for row in rows]

    def backlog(self, scope: Scope) -> int:
        authorize(self.directory, scope)
        with self.state.read() as connection:
            return int(connection.execute(
                "SELECT count(*) FROM outbox WHERE principal_scope=? AND pipeline_id=?"
                " AND status IN ('pending', 'deferred', 'inflight')", scope.key,
            ).fetchone()[0])

    # -- helpers ---------------------------------------------------------

    def _grant(self, scope: Scope, principal: str) -> Grant | None:
        try:
            return authorize(self.directory, Scope(*scope.key, principal))
        except AccessDenied:
            return None

    def _read(self, source_id: str, scope: Scope, grant: Grant) -> SourceState:
        current = self.sources.resolve(
            source_id, lambda c: grant.can_see(c, scope.pipeline_id), now=self.clock.now()
        )
        if not current.available:
            raise EvidenceUnavailable("source is not readable")
        return current

    def _may_hear(self, row: sqlite3.Row, scope: Scope, grant: Grant) -> bool:
        """False once the recipient's filter hides the source or its new version.
        A deleted source is still news."""
        records = self.sources.records([row["source_id"], token_head(row["affected_revision"])])
        chunks = [r["chunk"] for r in records.values() if r.get("chunk") is not None]
        return all(grant.can_see(chunk, scope.pipeline_id) for chunk in chunks)


def _require_uuid(value: object) -> None:
    try:
        UUID(str(value))
    except ValueError as exc:
        raise InvalidInput("entity_id must be a UUID") from exc
