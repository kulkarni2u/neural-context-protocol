"""``[experience]``: which defaults a project starts from, and why a setting has the value it has.

``legacy`` is what a project without the table has: the defaults of the
package, as before, with every opt-in and opt-out of its own. ``standard`` is
written by the first ``ncp lifecycle setup`` of a repository. ``advanced`` is
``standard``, and lets the experiments run that are named and switched on.

A profile only fills in what nobody configured. It grants no access, and it
never turns on a provider that is paid for.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal, cast, get_args

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Profile = Literal["standard", "legacy", "advanced"]
PROFILES: tuple[str, ...] = get_args(Profile)
Source = Literal["file", "environment", "profile", "default", "policy"]

# Switches that only take effect under ``advanced``, by name. ``legacy`` leaves them as they always were.
EXPERIMENTS = ("budget.adaptive_allow_expand", "intelligence.candidate_enabled")

# What the report covers: the setting, its value without any configuration, and the variable that sets it.
_TRACKED: dict[str, tuple[object, str | None]] = {
    "budget.context_token_budget": (840, None),
    "budget.adaptive_budget_enabled": (True, "NCP_ADAPTIVE_BUDGET_ENABLED"),
    "budget.adaptive_allow_expand": (False, "NCP_ADAPTIVE_ALLOW_EXPAND"),
    "lifecycle.enabled": (False, None),
    "lifecycle.verified_findings": (False, None),
    "knowledge.enabled": (False, None),
    "intelligence.enabled": (False, None),
    "intelligence.candidate_enabled": (False, None),
}


class ExperienceConfig(BaseModel):
    """The table ``[experience]``. ``experiments`` authorizes switches by name; each has to be set as well."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    profile: Profile = "legacy"
    experiments: tuple[str, ...] = Field(default=(), max_length=20)

    @field_validator("profile", mode="before")
    @classmethod
    def _known(cls, value: object) -> object:
        if value not in PROFILES:
            raise ValueError(f"[experience] profile has to be one of {', '.join(PROFILES)}")
        return value

    @model_validator(mode="after")
    def _named(self) -> ExperienceConfig:
        if self.experiments and self.profile != "advanced":
            raise ValueError('[experience] experiments needs profile = "advanced"')
        if set(self.experiments) - set(EXPERIMENTS):
            raise ValueError(f"[experience] experiments can name {', '.join(EXPERIMENTS)}")
        return self


@dataclass(frozen=True, slots=True)
class Setting:
    """Where a value came from. ``reason`` is for people."""

    source: Source
    reason: str


def apply_profile(values: dict[str, Any], given: Mapping[str, Any], env: Mapping[str, str]) -> dict[str, Setting]:
    """Fill in ``values`` what the profile decides, and say where each tracked setting came from.

    ``given`` is the configuration file as it was read, before anything was
    merged into it. Under ``legacy`` nothing changes.
    """
    chosen = ExperienceConfig.model_validate(values.get("experience", {}))
    found: dict[str, Setting] = {}
    for name, (_, variable) in _TRACKED.items():
        if variable is not None and variable in env:
            found[name] = Setting("environment", f"set by {variable}")
        elif _get(given, name) is not None:
            found[name] = Setting("file", "set in the configuration")
        else:
            found[name] = Setting("default", "default of the package")
    if chosen.profile == "legacy":
        return found

    def fill(name: str, value: object, reason: str) -> None:
        if found[name].source == "default":
            section, _, key = name.partition(".")
            values.setdefault(section, {})[key] = value
            found[name] = Setting("profile", reason)

    fill("budget.adaptive_budget_enabled", False, "the budget is fixed unless it is configured otherwise")
    if _get(values, "lifecycle.repository_id"):
        fill("lifecycle.enabled", True, "the project names its repository")
    elif found["lifecycle.enabled"].source == "default":
        found["lifecycle.enabled"] = Setting("default", "no repository yet: run `ncp lifecycle setup`")
    if _get(values, "lifecycle.enabled") is True:
        fill("lifecycle.verified_findings", True, "findings are checked by who receives them")
    for name in EXPERIMENTS:
        if _get(values, name) and name not in chosen.experiments:
            section, _, key = name.partition(".")
            values[section][key] = False
            found[name] = Setting("policy", "an experiment: it needs profile advanced and its name in [experience] "
                                            "experiments")
    return found


def effective_settings(config: Any) -> dict[str, Any]:
    """What is in force and why, for an operator. Switches and sizes only: no id, path, address or token."""
    chosen: ExperienceConfig = config.experience
    values = {name: _get(config.values, name) for name in _TRACKED}
    return {
        "profile": chosen.profile,
        "profile_source": "file" if "experience" in config.values else "default",
        "tools_profile": config.tool_profile,
        "experiments": [
            {"name": name, "active": bool(values[name])} for name in chosen.experiments],
        "settings": [{
            "name": name, "value": _TRACKED[name][0] if value is None else value,
            "source": origin.source, "reason": origin.reason,
        } for name, value in values.items() for origin in [cast(Setting, config.sources.get(
            name, Setting("default", "default of the package")))]],
    }


def _get(values: Mapping[str, Any], dotted: str) -> Any:
    section, _, key = dotted.partition(".")
    table = values.get(section)
    return table.get(key) if isinstance(table, Mapping) else None
