"""Typed loader for Toolkit ``*.Group.yaml`` auth resources.

Group files contain Toolkit variables (``{{ instanceSpaces }}``), which are not valid
YAML on their own — a bare ``{{ x }}`` parses as a nested flow mapping with an unhashable
key. Every variable reference is therefore replaced with a quoted ``<name>`` placeholder
before parsing, so a test can compare capabilities without rendering a real config.

Frozen dataclasses rather than Pydantic models, matching ``tests/registry_helpers.py``:
the parsing here is structural and the files are maintainer-authored.

``Capability.space_ids`` only carries ``spaceIdScope`` ids. ``idScope``, ``datasetScope``,
``tableScope`` and ``appExternalIdScope`` are recorded through ``scope_kind`` alone, so a
caller cannot compare those scopes — extend this loader rather than asserting on ``()``.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import yaml

_VARIABLE_RE = re.compile(r"\{\{\s*([\w.]+)\s*\}\}")


@dataclass(frozen=True)
class Capability:
    """One entry of a group's ``capabilities`` list."""

    acl: str
    actions: tuple[str, ...]
    scope_kind: str
    space_ids: tuple[str, ...]


@dataclass(frozen=True)
class AuthGroup:
    """A parsed ``*.Group.yaml`` resource."""

    path: Path
    name: str
    capabilities: tuple[Capability, ...]

    @property
    def acls(self) -> frozenset[str]:
        """The ACL names this group grants."""
        return frozenset(capability.acl for capability in self.capabilities)

    def space_ids_for(self, acl: str) -> tuple[str, ...]:
        """Every ``spaceIdScope`` space id granted for ``acl``, in file order."""
        return tuple(
            space_id for capability in self.capabilities if capability.acl == acl for space_id in capability.space_ids
        )


def placeholder(variable_name: str) -> str:
    """The placeholder a Toolkit variable reference is parsed as."""
    return f"<{variable_name}>"


def load_auth_group(path: Path) -> AuthGroup:
    """Parse a ``*.Group.yaml`` file into an AuthGroup.

    Args:
        path: The group file to read.

    Returns:
        The parsed group.

    Raises:
        ValueError: If the file is not a mapping, has no ``capabilities`` list, or holds a
            capability without a single-key scope or a non-empty ``actions`` list.
    """
    # Unquoted: a reference is often already inside quotes ("{{ consumerGroupName }}"),
    # and ``<name>`` is a plain scalar wherever it appears.
    text = _VARIABLE_RE.sub(lambda match: placeholder(match.group(1)), path.read_text(encoding="utf-8"))
    document = yaml.safe_load(text)
    if not isinstance(document, dict):
        raise ValueError(f"{path}: expected a mapping at the top level")
    raw_capabilities = document.get("capabilities")
    if not isinstance(raw_capabilities, list):
        raise ValueError(f"{path}: expected a 'capabilities' list")

    capabilities: list[Capability] = []
    for entry in raw_capabilities:
        if not isinstance(entry, dict) or len(entry) != 1:
            raise ValueError(f"{path}: each capability must be a single-key mapping, got {entry!r}")
        acl, body = next(iter(entry.items()))
        if not isinstance(body, dict):
            raise ValueError(f"{path}: capability '{acl}' must be a mapping")
        actions = body.get("actions")
        if not isinstance(actions, list) or not actions:
            raise ValueError(f"{path}: capability '{acl}' must have a non-empty 'actions' list")
        scope = body.get("scope") or {}
        if not isinstance(scope, dict) or len(scope) != 1:
            raise ValueError(f"{path}: capability '{acl}' must have exactly one scope")
        scope_kind, scope_body = next(iter(scope.items()))
        raw_space_ids = scope_body.get("spaceIds") if isinstance(scope_body, dict) else None
        # A whole-list variable (spaceIds: {{ instanceSpaces }}) parses as one placeholder
        # string; keep it as a single id so callers can assert on the variable itself.
        if isinstance(raw_space_ids, str):
            space_ids: tuple[str, ...] = (raw_space_ids,)
        elif isinstance(raw_space_ids, list):
            space_ids = tuple(str(space_id) for space_id in raw_space_ids)
        else:
            space_ids = ()
        capabilities.append(
            Capability(
                acl=str(acl),
                actions=tuple(str(action) for action in actions),
                scope_kind=str(scope_kind),
                space_ids=space_ids,
            )
        )

    return AuthGroup(path=path, name=str(document.get("name", "")), capabilities=tuple(capabilities))


def resolve_space_ids(space_ids: tuple[str, ...], resolution: Mapping[str, tuple[str, ...]]) -> frozenset[str]:
    """Expand placeholder space ids through ``resolution``.

    A placeholder that ``resolution`` does not name is kept as-is, so an unresolved
    variable can never silently compare equal to a real space.

    Args:
        space_ids: The ids as parsed, placeholders included.
        resolution: Placeholder (``<name>``) to the spaces it stands for.

    Returns:
        The resolved space ids.
    """
    resolved: set[str] = set()
    for space_id in space_ids:
        resolved.update(resolution.get(space_id, (space_id,)))
    return frozenset(resolved)


def _grants_space(granted: Capability, space: str, resolution: Mapping[str, tuple[str, ...]]) -> bool:
    """Whether ``granted`` reaches ``space``.

    ``space`` is a resolved space id for a ``spaceIdScope`` requirement, otherwise the
    requirement's scope kind. Scopes whose ids this loader does not carry (``idScope``,
    ``datasetScope``, ``tableScope``, ``appExternalIdScope``) therefore match by kind
    alone — the ids are not available to compare, so no narrower claim is made.
    """
    if granted.scope_kind == "all":
        return True
    if granted.scope_kind == "spaceIdScope":
        return space in resolve_space_ids(granted.space_ids, resolution)
    return granted.scope_kind == space


def missing_grants(
    required: AuthGroup,
    granted: AuthGroup,
    resolution: Mapping[str, tuple[str, ...]],
) -> list[str]:
    """Actions ``required`` carries that ``granted`` does not cover at the same scope.

    Compared per space, because capabilities are additive: one required capability over
    four spaces may be covered by two granted capabilities between them. An action is
    credited for a space only by a capability that reaches *that* space, so READ on one
    space plus WRITE on another never satisfies a requirement for both on the first.

    Args:
        required: The group being replaced.
        granted: The group replacing it.
        resolution: Placeholder (``<name>``) to the spaces it stands for.

    Returns:
        One ``"<acl> <ACTION> @ <scope>"`` string per uncovered action, sorted.
    """
    gaps: set[str] = set()
    for capability in required.capabilities:
        scopes: tuple[str, ...] = (
            tuple(sorted(resolve_space_ids(capability.space_ids, resolution)))
            if capability.scope_kind == "spaceIdScope"
            else (capability.scope_kind,)
        )
        for scope in scopes:
            covered = {
                action
                for replacement in granted.capabilities
                if replacement.acl == capability.acl and _grants_space(replacement, scope, resolution)
                for action in replacement.actions
            }
            gaps.update(f"{capability.acl} {action} @ {scope}" for action in set(capability.actions) - covered)
    return sorted(gaps)
