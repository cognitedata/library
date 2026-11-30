"""Extra links: `View.property` entries from the run payload, measured per facility next to the built-in metrics.

The number for a link is how many instances of the view have the property set. A list property is set when it holds at
least one reference. This says a link is set, not that it points to the right thing.
"""

from collections import defaultdict
from collections.abc import Mapping
from typing import Any, TypedDict

from cq.discovery import discover_facility_spaces
from cq.exclusion_rules import ParsedRules
from cq.rule_apply import category
from cq.rule_fields import needed_fields, plain_value
from cq.types import EntityKey, RunConfig


class ExtraLink(TypedDict):
    model: str  # "space:externalId:version"
    view: str  # externalId of a view of the model
    property: str


type LinkKey = tuple[str, str, str, str]  # model, view, property, facility space
# (model, view) -> {(space, externalId): category} for the nodes that exclusion rules remove
type LinkExcluded = Mapping[tuple[str, str], Mapping[EntityKey, str]]
type ViewNodes = dict[
    tuple[str, str], list[tuple[str, str, dict[str, Any]]]
]  # (model, view) -> [(space, id, properties)]


class LinkGap(TypedDict):
    """An instance of a configured view whose link is not set."""

    model: str
    view: str
    property: str
    space: str
    external_id: str
    label: str


def _entries(raw: Any) -> list[Any]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError(f"extraLinks must be a list of data models, not {raw!r}")
    return raw


def _model(entry: dict[str, Any]) -> str:
    model = entry.get("model")
    if not isinstance(model, str) or not model.strip():
        raise ValueError(f"Each extra links entry needs a model, got {entry!r}")
    if len([part for part in model.split(":") if part.strip()]) != 3 or model.count(":") != 2:
        raise ValueError(f"model must be written space:externalId:version, not {model!r}")
    return model


def _link(model: str, text: Any) -> ExtraLink:
    parts = text.split(".") if isinstance(text, str) else []
    if len(parts) != 2 or not all(part.strip() for part in parts):
        raise ValueError(f"A link must be written View.property, not {text!r} (model {model})")
    return {"model": model, "view": parts[0], "property": parts[1]}


def parse_extra_links(raw: Any) -> list[ExtraLink]:
    """The payload's `extraLinks` -> one entry per link. Nothing is guessed: a malformed file fails the run."""
    links: list[ExtraLink] = []
    for entry in _entries(raw):
        if not isinstance(entry, dict):
            raise ValueError(f"Each extra links entry must be a mapping with a model and its links, not {entry!r}")
        model = _model(entry)
        texts = entry.get("links")
        if not isinstance(texts, list) or not texts:
            raise ValueError(f"The model {model} needs links: a non-empty list of View.property")
        for text in texts:
            link = _link(model, text)
            if link in links:
                raise ValueError(f"The link {link['view']}.{link['property']} is listed twice for {model}")
            links.append(link)
    return links


def _is_ref(value: Any) -> bool:
    return isinstance(value, dict) and bool(value.get("externalId"))


def is_set(value: Any) -> bool:
    """A direct relation is set when it names a node; a list of them when it names at least one."""
    if isinstance(value, list):
        return any(_is_ref(item) for item in value)
    return _is_ref(value)


def count_links(
    links: list[ExtraLink],
    nodes: ViewNodes,
    facility_spaces: dict[str, str],
    empty_views: set[tuple[str, str]] | None = None,
    excluded: LinkExcluded | None = None,
) -> dict[LinkKey, list[int]]:
    """-> {(model, view, property, facility space): [eligible, passing, issue]}.

    A link has a count for each facility that holds instances of its view. A link whose view has none in any facility
    still gets a count of zero in every facility, so the person who named it sees that there was nothing to count.

    A shard sees only some of the facilities, so it cannot tell by itself that a view is empty everywhere: the plan
    does, and passes those (model, view) pairs as `empty_views`. Without it the view is judged from `nodes`.

    `excluded` holds the nodes that exclusion rules remove: they are not counted. A facility whose nodes of the view are
    all excluded still has a count, of zero: without one the dashboard would show an older run's figure for it. The view
    is not empty, as the plan does not count it so either, so a facility that holds none of its nodes has no count.
    """
    counts: dict[LinkKey, list[int]] = defaultdict(lambda: [0, 0, 0])
    for link in links:
        found = False
        removed = (excluded or {}).get((link["model"], link["view"]), {})
        for space, external_id, props in nodes.get((link["model"], link["view"]), []):
            if space not in facility_spaces:
                continue
            found = True
            # a facility that holds nodes of the view has a row, even when they are all excluded
            row = counts[(link["model"], link["view"], link["property"], space)]
            if (space, external_id) in removed:
                continue
            row[0] += 1
            row[1 if is_set(props.get(link["property"])) else 2] += 1
        empty = (link["model"], link["view"]) in empty_views if empty_views is not None else not found
        if empty:
            for space in facility_spaces:
                counts.setdefault((link["model"], link["view"], link["property"], space), [0, 0, 0])
    return dict(counts)


def find_gaps(
    links: list[ExtraLink], nodes: ViewNodes, facility_spaces: dict[str, str], excluded: LinkExcluded | None = None
) -> list[LinkGap]:
    """The instances, in the facilities, whose link is not set, except the ones that exclusion rules remove. An instance
    is labelled with its name when its view has one."""
    gaps: list[LinkGap] = []
    for link in links:
        removed = (excluded or {}).get((link["model"], link["view"]), {})
        for space, external_id, props in nodes.get((link["model"], link["view"]), []):
            if (
                space in facility_spaces
                and (space, external_id) not in removed
                and not is_set(props.get(link["property"]))
            ):
                name = props.get("name")
                label = name if isinstance(name, str) and name else external_id
                gaps.append({**link, "space": space, "external_id": external_id, "label": label})
    return gaps


def excluded_link_nodes(
    links: list[ExtraLink], nodes: ViewNodes, rules: ParsedRules | None
) -> dict[tuple[str, str], dict[EntityKey, str]]:
    """The nodes of the views the links name that exclusion rules remove, each under the category of the first rule that
    matches it. A rule names such a view as `model/View`, and tests the node's properties, its id, its space, and the
    times that were read for it (`load_extra_links`). A view that no rule applies to is not looked at."""
    if rules is None or not rules.applied:
        return {}
    needed = needed_fields(rules)
    removed: dict[tuple[str, str], dict[EntityKey, str]] = {}
    for model, view in dict.fromkeys((link["model"], link["view"]) for link in links):
        target = f"{model}/{view}"
        if not any(target in applied.targets for applied in rules.applied):
            continue
        names = needed.get(target, frozenset())
        found: dict[EntityKey, str] = {}
        for space, external_id, props in nodes.get((model, view), []):
            fields = {name: plain_value(props.get(name)) for name in names}
            hit = rules.first_match(target, {**fields, "externalId": external_id, "space": space})
            if hit is not None:
                found[(space, external_id)] = category(hit.rule.label)
        if found:
            removed[(model, view)] = found
    return removed


def link_exclusion_counts(
    facility_spaces: dict[str, str], excluded: LinkExcluded
) -> dict[tuple[str, str, str, str | None, None, None], int]:
    """How many nodes were excluded, per view and rule and facility, in the shape of the `exclusion` rows: the dimension
    is `model/View`. A node is counted once, however many links its view has, and only in a facility."""
    counts: dict[tuple[str, str, str, str | None, None, None], int] = defaultdict(int)
    for (model, view), found in excluded.items():
        for (space, _external_id), rule_category in found.items():
            if space in facility_spaces:
                counts[(f"{model}/{view}", rule_category, space, facility_spaces[space], None, None)] += 1
    return dict(counts)


def extra_facility_spaces(nodes: ViewNodes, facility_spaces: dict[str, str], cfg: RunConfig) -> dict[str, str]:
    """`extra_facility_spaces_from_counts` for instances that were read."""
    counts: dict[str, int] = defaultdict(int)
    for entries in nodes.values():
        for space, _external_id, _props in entries:
            counts[space] += 1
    return extra_facility_spaces_from_counts(dict(counts), facility_spaces, cfg)


def extra_facility_spaces_from_counts(
    counts: dict[str, int], facility_spaces: dict[str, str], cfg: RunConfig
) -> dict[str, str]:
    """The facilities the extra links are counted in: the Core facilities, plus the spaces of the configured views.

    A space joins when it holds at least `minFacilityEntities` instances of the configured views and is not an excluded
    or metrics space (the same rules facility discovery applies to the Core entities), named by `facilityNames` where
    given. An explicit `facilitySpaces` list is the whole set, as for the built-in metrics.
    """
    if cfg["facilitySpaces"]:
        return dict(facility_spaces)
    found = discover_facility_spaces(counts, cfg)
    return {**facility_spaces, **{space: name for space, name in found.items() if space not in facility_spaces}}
