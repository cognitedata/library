"""Which entities the exclusion rules remove in one call of `compute`.

`compute` counts after its lookups are built, and an entity the rules remove is skipped there, as the built-in
exclusions are. So an excluded asset is still a parent, an excluded time series still gives its asset coverage, and
nothing that links to an excluded entity changes. This module only decides who is excluded and under which category.
"""

from collections.abc import Callable, Mapping, Sequence

from cq.exclusion_rules import BUILT_IN_KINDS, ParsedRules
from cq.types import EntityKey, LoadedData

# kind -> {(space, externalId): category}, for the entities that the rules remove
type Ruled = Mapping[str, Mapping[EntityKey, str]]

# the function's name of a kind -> what a rule calls it
_RULE_NAME = {kind: name for name, kind in BUILT_IN_KINDS.items()}


def category(label: str) -> str:
    """The category of a rule's exclusion rows. It is not `user:...`, which the built-in exclusions use."""
    return f"rule:{label}"


def excluded_by_rules(data: LoadedData, rules: ParsedRules | None, want: Callable[[str], bool]) -> Ruled:
    """The entities of the kinds that `want` that a rule removes, each under the category of the first rule that
    matches it. A kind that no rule applies to is not read at all.

    Args:
        data: The loaded entities. A row holds the values of the fields that rules name under `extra`.
        rules: The rules that apply, in order, or None.
        want: Whether this call counts a kind.
    """
    if rules is None or not rules.applied:
        return {}
    kinds: dict[str, Sequence[Mapping[str, object]]] = {
        "assets": data["assets"],
        "equipment": data["equipment"],
        "timeseries": data["timeseries"],
        "files": data["files"],
        "objects3d": data["objects3d"],
        "work_orders": data["work_orders"],
        "notifications": data["notifications"],
        "annotations": data["annotations"],
    }
    removed: dict[str, Mapping[EntityKey, str]] = {}
    for kind, entities in kinds.items():
        name = _RULE_NAME[kind]
        if not want(kind) or not any(name in applied.targets for applied in rules.applied):
            continue
        found: dict[EntityKey, str] = {}
        for entity in entities:
            hit = rules.first_match(name, _fields(entity))
            if hit is not None:
                found[(str(entity["space"]), str(entity["id"]))] = category(hit.rule.label)
        if found:
            removed[kind] = found
    return removed


def _fields(entity: Mapping[str, object]) -> dict[str, object]:
    """The values a rule can test: those that were read for the rules, and the id and the space of the row."""
    extra = entity.get("extra")
    return {**(extra if isinstance(extra, dict) else {}), "externalId": entity["id"], "space": entity["space"]}
