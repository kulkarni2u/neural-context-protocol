"""Who may act, and in which namespace.

Every sidecar row is keyed by ``(principal_scope, pipeline_id)``. A
``principal_scope`` is the administrative domain a principal belongs to (a
team or tenant); ``pipeline_id`` is NCP's own pipeline. Identity comes from the
baseline :class:`ncp.principals.Principal`; this module only looks it up again
on every read, dispatch and promotion, so a revocation takes effect at once.
"""

from __future__ import annotations

import threading
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from ncp.config import load_config
from ncp.consistency.errors import AccessDenied, InvalidInput
from ncp.context_policy import AccessFilter, AccessPolicy, compile_access_filter
from ncp.principals import CAP_ADMIN, CAP_VERIFY, Principal, PrincipalRegistry, load_principals
from ncp.types import SubconsciousChunk


def require_token(value: object, name: str, *, limit: int = 256) -> str:
    """A non-empty identifier without whitespace, the form NCP ids use."""
    if not isinstance(value, str) or not value or len(value) > limit:
        raise InvalidInput(f"{name} must be a non-empty string of at most {limit} characters")
    if any(char.isspace() for char in value):
        raise InvalidInput(f"{name} must not contain whitespace")
    return value


def require_text(value: object, name: str, *, limit: int) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise InvalidInput(f"{name} must be non-empty text of at most {limit} characters")
    return value


@dataclass(frozen=True, slots=True)
class Scope:
    """The namespace a call runs in, and the principal making it."""

    principal_scope: str
    pipeline_id: str
    principal: str

    def __post_init__(self) -> None:
        for name in ("principal_scope", "pipeline_id", "principal"):
            require_token(getattr(self, name), name)

    @property
    def key(self) -> tuple[str, str]:
        return (self.principal_scope, self.pipeline_id)


@dataclass(frozen=True, slots=True)
class Grant:
    """A principal plus the access filter that currently applies to it."""

    principal: Principal
    access_filter: AccessFilter | None = None

    @property
    def is_reviewer(self) -> bool:
        return self.principal.has(CAP_VERIFY) or self.principal.has(CAP_ADMIN)

    @property
    def agent_id(self) -> str:
        return self.principal.agent_id or self.principal.name

    def can_see(self, chunk: SubconsciousChunk, pipeline_id: str) -> bool:
        """Access filter AND visible pipelines AND the pipeline of the call.

        ``scope='global'`` chunks are visible from every pipeline, as in the
        baseline (``ncp.stores.graph.edge_target_hidden``), but still have to
        pass the access filter. A chunk with no pipeline is not visible.
        """
        if not in_pipeline(chunk, pipeline_id):
            return False
        if chunk.scope != "global" and not self.principal.pipeline_allowed(chunk.pipeline_id):
            return False
        return self.access_filter is None or self.access_filter.allows_chunk(chunk)


def in_pipeline(chunk: SubconsciousChunk, pipeline_id: str) -> bool:
    return chunk.scope == "global" or chunk.pipeline_id == pipeline_id


class PrincipalDirectory(Protocol):
    def lookup(self, principal_scope: str, principal: str) -> Grant | None:
        """The principal's current grant, or None if unknown or revoked."""


class StaticDirectory:
    """In-memory directory. ``revoke`` affects the next check, including queued work."""

    def __init__(self) -> None:
        self._grants: dict[tuple[str, str], Grant] = {}
        self._lock = threading.Lock()

    @classmethod
    def from_registry(cls, principal_scope: str, registry: PrincipalRegistry) -> StaticDirectory:
        """Use the ``[principals]`` a deployment already configured."""
        directory = cls()
        for principal in registry.principals:
            directory.grant(principal_scope, principal)
        return directory

    def grant(
        self, principal_scope: str, principal: Principal, *, access_filter: AccessFilter | None = None
    ) -> None:
        with self._lock:
            self._grants[(principal_scope, principal.name)] = Grant(principal, access_filter)

    def revoke(self, principal_scope: str, principal: str) -> None:
        with self._lock:
            self._grants.pop((principal_scope, principal), None)

    def lookup(self, principal_scope: str, principal: str) -> Grant | None:
        with self._lock:
            return self._grants.get((principal_scope, principal))


class ConfigDirectory:
    """Principals from a project's ``.ncp/config.toml``, with their access filters.

    ``[principals]`` has no place for access filters, so they come from a second
    TOML file: one table per principal, with the fields of NCP's ``AccessPolicy``
    (``min_trust``, ``require_verified``, ``allowed_src``, ``pipelines``). An
    empty table means "no filter". Every configured principal needs a table.

    Both files are read again when they change. While either is missing, invalid
    or incomplete, every lookup is refused, so a running worker stops and queued
    warnings stay queued.
    """

    def __init__(self, project: str | Path, principal_scope: str, access_policy: str | Path | None = None) -> None:
        self._project = Path(project)
        self._scope = principal_scope
        self._config = load_config(cwd=self._project).project_root / ".ncp" / "config.toml"
        self._policy = None if access_policy is None else Path(access_policy)
        self._seen: list[tuple[int, int, int]] | None = None
        self._known = StaticDirectory()
        self._registry: PrincipalRegistry | None = None
        self._lock = threading.Lock()

    def check(self) -> None:
        """Raise :class:`InvalidInput` with the reason if the files cannot be used."""
        self._load()

    def registry(self) -> PrincipalRegistry | None:
        """The configured principals with their tokens, as of now; None while the files cannot be used."""
        try:
            self._load()
        except InvalidInput:
            return None
        return self._registry

    def lookup(self, principal_scope: str, principal: str) -> Grant | None:
        try:
            return self._load().lookup(principal_scope, principal)
        except InvalidInput as exc:
            # Not None: that would mean "revoked" and drop the principal's warnings.
            raise AccessDenied(str(exc)) from exc

    def _load(self) -> StaticDirectory:
        with self._lock:
            try:
                files = [self._config, *([] if self._policy is None else [self._policy])]
                found = [(i.st_ino, i.st_mtime_ns, i.st_size) for i in (path.stat() for path in files)]
                if found != self._seen:
                    self._known = self._read()
                    self._seen = found
            except (OSError, ValueError, TypeError) as exc:
                self._seen = None
                raise InvalidInput(f"cannot load principals and access filters: {exc}") from exc
            return self._known

    def _read(self) -> StaticDirectory:
        registry = load_principals(load_config(cwd=self._project).principals_config)
        if registry is None:
            raise ValueError(f"no [principals] in {self._config}")
        policies: dict[str, AccessFilter | None] = {}
        if self._policy is not None:
            tables = tomllib.loads(self._policy.read_text(encoding="utf-8"))
            names = {principal.name for principal in registry.principals}
            if tables.keys() != names:
                raise ValueError(f"{self._policy} must have one table per principal; missing:"
                                 f" {sorted(names - tables.keys())}, unknown: {sorted(tables.keys() - names)}")
            policies = {name: compile_access_filter(AccessPolicy.model_validate(table))
                        for name, table in tables.items()}
        directory = StaticDirectory()
        for principal in registry.principals:
            directory.grant(self._scope, principal, access_filter=policies.get(principal.name))
        self._registry = registry
        return directory


def authorize(directory: PrincipalDirectory, scope: Scope, *, reviewer: bool = False) -> Grant:
    """The caller's live grant for ``scope``, or :class:`AccessDenied`."""
    grant = directory.lookup(scope.principal_scope, scope.principal)
    if grant is None or not grant.principal.pipeline_allowed(scope.pipeline_id):
        raise AccessDenied(f"principal {scope.principal!r} may not act in pipeline {scope.pipeline_id!r}")
    if reviewer and not grant.is_reviewer:
        raise AccessDenied(f"principal {scope.principal!r} is not an authorized reviewer")
    return grant
