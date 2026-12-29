"""What each branch entry was published as, kept outside the sidecar.

A proposal, its approval and its request id are rows of the sidecar, so an older
copy of the file may know none of them, while the store still has the chunk they
led to. The chunk id follows from them: proposing the same entry again would
store it a second time. What stays the same is the branch and the entry, and
this is where the two are linked to the chunk.

The records are kept next to the sidecar's witness record, by the same
compare-and-set, under keys of their own: in the NCP store, where the chunks
are, or in the witness file if the store cannot keep records. That needs no
schema change, and an older package leaves them alone. They are never removed.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, fields, replace
from typing import Any

from ncp.consistency.access import Scope
from ncp.consistency.errors import StateError
from ncp.consistency.state import digest, dumps
from ncp.consistency.witness import FileWitness, RecordsUnsupported, StoreWitness, Witness

_ENTRY = "publication:"
_CHUNK = "publication-chunk:"

CLAIMED = "claimed"  # somebody meant to store the chunk, and may have
STORED = "stored"  # it was in the store; if it is not any more, it was removed


def identity(scope: Scope, branch_id: str, item_key: str) -> str:
    """The key of one entry of one branch, whatever proposal it is in and whatever it says.

    The project is not part of it: it is recorded and compared, because a project
    that was moved would lose its records otherwise.
    """
    return _ENTRY + digest("publication", *scope.key, branch_id, item_key)


@dataclass(frozen=True, slots=True)
class Publication:
    """The chunk an entry is published as, and what was approved for it."""

    principal_scope: str
    pipeline_id: str
    branch_id: str
    item_key: str
    # Where the sidecar was bound to, if it was.
    project: str | None
    # What the id of the chunk was made from.
    proposal_id: str
    request_id: str
    chunk_id: str
    # Digests of what the entry says and does, and of the evidence as it was then (None: not known).
    entry: str
    evidence: str | None
    state: str = CLAIMED

    @property
    def key(self) -> str:
        return _ENTRY + digest("publication", self.principal_scope, self.pipeline_id, self.branch_id, self.item_key)

    def to_json(self) -> str:
        return dumps({"v": 1, **asdict(self)})

    @classmethod
    def from_json(cls, text: str, key: str) -> Publication:
        """Of the entry with this ``key``, or an error: a record of something else decides nothing here."""
        try:
            raw = json.loads(text)
            version = raw.pop("v")
            found = cls(**raw)
            sound = version == 1 and found.state in (CLAIMED, STORED) and all(
                isinstance(getattr(found, f.name), str)
                or (f.name in ("project", "evidence") and getattr(found, f.name) is None) for f in fields(cls))
        except (AttributeError, KeyError, TypeError, ValueError) as exc:
            raise StateError("the publication record of an entry is damaged") from exc
        if not sound or found.key != key:
            raise StateError("the publication record of an entry is damaged")
        return found

    def differs(self, wanted: Publication) -> str | None:
        """Why this is not the publication of what is ``wanted`` now, in words, or None if it is."""
        if self.project and wanted.project and self.project != wanted.project:
            return "from another project"
        if self.entry != wanted.entry:
            return "with other content"
        if self.evidence is None or self.evidence != wanted.evidence:
            return "on evidence that has changed since"
        return None


class Publications:
    def __init__(self, store: Any, witness: Witness | None = None) -> None:
        self._store = StoreWitness(store)
        self._file = witness if isinstance(witness, FileWitness) else None
        self._chosen: Witness | None = None

    def _place(self) -> Witness:
        """The store, unless it cannot keep records and there is a file. Raises ``RecordsUnsupported``."""
        if self._chosen is None:
            try:
                self._store.read(_ENTRY)
                self._chosen = self._store
            except RecordsUnsupported:
                if self._file is None:
                    raise
                self._chosen = self._file
        return self._chosen

    def find(self, keys: list[str]) -> dict[str, Publication]:
        """The records there are. Asks even for no keys, so that a store without the capability is noticed."""
        place = self._place()
        found = {}
        for key in keys:
            raw = place.read(key)
            if raw is not None:
                found[key] = Publication.from_json(raw, key)
        return found

    def owners(self, chunk_ids: list[str]) -> dict[str, str]:
        """The entries, by key, that these chunks are recorded for."""
        place = self._place()
        return {chunk_id: key for chunk_id in chunk_ids if (key := place.read(_CHUNK + chunk_id)) is not None}

    def claim(self, wanted: Publication) -> Publication:
        """Put ``wanted`` on record, unless the entry has a record already. Returns the one that counts."""
        place, text = self._place(), wanted.to_json()
        if not place.advance(wanted.key, None, text):
            raw = place.read(wanted.key)
            if raw is None:
                raise StateError("the publication record of an entry cannot be read back")
            text = raw
        found = Publication.from_json(text, wanted.key)
        # Before the chunk is written, so every chunk that is there can be told from one without a record.
        if not place.advance(_CHUNK + found.chunk_id, None, found.key):
            if place.read(_CHUNK + found.chunk_id) != found.key:
                raise StateError("the chunk of an entry is on record for another one")
        return found

    def stored(self, found: Publication) -> None:
        """Note that the chunk is in the store. Changes nothing but exactly this claim."""
        if found.state != STORED:
            self._place().advance(found.key, found.to_json(), replace(found, state=STORED).to_json())
