"""The refusals a harness can get. Codes are stable within a major version of the contract."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class ErrorCode:
    meaning: str
    # The same request may succeed later without a change.
    retryable: bool = False
    # The host must not send the model call this was about.
    blocks_dispatch: bool = False


ERROR_CODES: dict[str, ErrorCode] = {
    "unsupported_version": ErrorCode("The major version is not known here. Nothing was read or written."),
    "invalid_request": ErrorCode("The envelope or a field is missing, unknown or wrong. The message names it."),
    "unknown_event": ErrorCode("There is no event of that name in this version."),
    "lifecycle_disabled": ErrorCode("[lifecycle] is not enabled for this project."),
    "capability_unavailable": ErrorCode("This server or principal does not offer what was asked for."),
    "repository_unbound": ErrorCode("The project was never bound to a repository. Run the set-up."),
    "repository_mismatch": ErrorCode("The request is about another repository than the one bound here."),
    "ambiguous_binding": ErrorCode("Project, store and ledger do not name one and the same repository."),
    "access_denied": ErrorCode("The principal may not do this. There is no fallback to wider access."),
    "unknown_task": ErrorCode("No task with that handle belongs to this principal."),
    "task_closed": ErrorCode("The task was completed. Start it again to go on."),
    "unknown_receipt": ErrorCode("No receipt with that id belongs to this task."),
    "receipt_closed": ErrorCode("The attempt was reported already. A retry needs a receipt of its own."),
    "attempt_conflict": ErrorCode("That attempt of the turn has a receipt already. A retry needs a new attempt_id."),
    "idempotency_conflict": ErrorCode("The request_id was used before with another payload."),
    "replay_unavailable": ErrorCode(
        "The context of this receipt can no longer be shown again. Ask with a new attempt_id."),
    "items_outside_receipt": ErrorCode("A reported item was not in the receipt, or not among the delivered ones."),
    "mandatory_unavailable": ErrorCode(
        "Something that must be in the context cannot be shown, or nobody can tell whether there is something. "
        "Do not send the call.", blocks_dispatch=True),
    "mandatory_over_budget": ErrorCode(
        "What must be in the context does not fit the budget. Do not send the call.", blocks_dispatch=True),
    "memory_unavailable": ErrorCode(
        "The store or the ledger cannot be used now. From on_task_start: nothing is mandatory, go on without memory.",
        retryable=True),
    "finding_unavailable": ErrorCode(
        "There is no such finding for this caller. It is not said whether there is one for somebody else."),
    "unsupported_record": ErrorCode("The record is of a kind or a version that is not taken here."),
    "scope_conflict": ErrorCode("The record names another workspace, project, pipeline, task or run than this task has."),
    "verification_outdated": ErrorCode(
        "The finding is not current, or is not what was checked. Resolve it again and check that."),
    "verification_conflict": ErrorCode(
        "This record_id, or this run about the same finding, has said something else before."),
    "not_independent": ErrorCode("The run that found something cannot verify it."),
    "internal_error": ErrorCode("A defect. The log on stderr has its kind.", retryable=True),
}


class LifecycleError(Exception):
    """A refusal. The message never repeats a value the caller sent, nor what it may not see."""

    def __init__(self, code: str, detail: str = "", **data: int) -> None:
        self.code = code
        self.kind = ERROR_CODES[code]
        self.detail = detail
        # Numbers that help to ask again, such as how many tokens are needed.
        self.data = data
        super().__init__(f"{code}: {detail or self.kind.meaning}")

    @property
    def blocks_dispatch(self) -> bool:
        return self.kind.blocks_dispatch

    def to_dict(self) -> dict[str, Any]:
        found: dict[str, Any] = {
            "code": self.code, "message": self.detail or self.kind.meaning, "retryable": self.kind.retryable,
            "blocks_dispatch": self.kind.blocks_dispatch,
        }
        return {**found, "data": self.data} if self.data else found
