"""Errors raised by the opt-in consistency overlay.

Messages name only what the caller supplied. They never say whether a chunk,
contract or item outside the caller's reach exists.
"""

from __future__ import annotations


class ConsistencyError(Exception):
    """Base class. ``code`` is stable and safe to log or return to a caller."""

    code = "consistency_error"


class InvalidInput(ConsistencyError, ValueError):
    code = "invalid_input"


class AccessDenied(ConsistencyError):
    """The principal is unknown, revoked, or lacks the pipeline or capability."""

    code = "access_denied"


class NotFound(ConsistencyError):
    """Missing, or not visible to the caller (the two are never distinguished)."""

    code = "not_found"


class EvidenceUnavailable(ConsistencyError):
    """A source or evidence reference cannot be read by this caller right now."""

    code = "evidence_unavailable"


class EvidenceRejected(ConsistencyError):
    """Evidence was readable but does not justify the requested change."""

    code = "evidence_rejected"


class RevisionConflict(ConsistencyError):
    """The caller acted on an older revision than the one now recorded."""

    code = "revision_conflict"


class ChangeConflict(ConsistencyError):
    """A change or request identity was reused with a different payload."""

    code = "change_conflict"


class AssumptionFailed(ConsistencyError):
    """An assumption does not hold against the current source."""

    code = "assumption_failed"


class ImpactIncomplete(ConsistencyError):
    """An impact walk is truncated, so holds in its scope cannot be cleared."""

    code = "impact_incomplete"


class TransitionRefused(ConsistencyError):
    code = "transition_refused"


class StateError(ConsistencyError):
    """The sidecar file is missing, unsafe, corrupt or from another version."""

    code = "state_error"


class StateBusy(StateError):
    """The sidecar stayed locked for the whole bounded retry window."""

    code = "state_busy"


class FeedOff(ConsistencyError):
    """Changes are not recorded for this sidecar, so there is nothing to follow."""

    code = "changes_off"


class CursorRejected(ConsistencyError):
    """Not a cursor, or one that somebody else was given."""

    code = "cursor_rejected"


class PageRejected(ConsistencyError):
    """An answer that a client of the change feed must not act on."""

    code = "page_rejected"


class LeaseLost(ConsistencyError):
    """The worker no longer holds the single-writer lease; nothing was committed."""

    code = "lease_lost"


class TransportDisabled(ConsistencyError):
    """Notification delivery is switched off; events stay queued."""

    code = "transport_disabled"
