"""Exclusion rules in a run: which rules a run has, what it says about them, and what `validate` reports.

The rules of a run are the deployment's (the `exclusionRules` of its config), then those of the config file a person
started it with (the payload's `exclusionRules`). A run with neither has no rules: it reads nothing for them and
writes nothing about them, so it is exactly the run it was without this feature.
"""

from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence

from cognite.client import CogniteClient
from cognite.client.data_classes.data_modeling import ViewId

from cq.exclusion_rules import (
    BUILT_IN_KINDS,
    AppliedRule,
    FieldCatalog,
    FieldType,
    ParsedRules,
    check_count,
    check_lists,
    check_size,
    parse_rules,
)
from cq.extra_links import ExtraLink, parse_extra_links
from cq.reader import KIND_VIEWS, core_catalog
from cq.rule_apply import category
from cq.rule_fields import view_fields
from cq.types import RunConfig
from cq.writer import ExclusionRuleRecord

SKIPPED = "exclusion-rule-skipped"

# The dimension that counts each kind of entity first. An asset is counted in three dimensions, so the entities a rule
# excluded are the rows of its category in this one: in the others the same assets are counted again.
HOME_DIMENSION = {
    "assets": "asset-hierarchy",
    "equipment": "equipment-asset",
    "timeSeries": "time-series",
    "files": "files",
    "objects3d": "model-3d",
    "workOrders": "maintenance",
    "notifications": "maintenance",
    "annotations": "file-annotation",
}


# The Core view of each kind a rule can name (the kinds whose instances are nodes), by view: what a view of the config
# file has to be to be that kind's nodes.
CORE_VIEW_KINDS = {
    (*KIND_VIEWS[function_kind][:2], "v1"): name
    for name, function_kind in BUILT_IN_KINDS.items()
    if not KIND_VIEWS[function_kind][2]
}


def link_views(
    client: CogniteClient, links: Sequence[ExtraLink]
) -> tuple[dict[str, dict[str, FieldType]], dict[str, str]]:
    """The views that the config file's links name: their fields a rule can use, by `model/View`, and which of them are
    the Core view of a kind (`model/View` -> the kind's name), because a rule for the kind is then a rule for the view.

    A model or a view that does not exist is left out here. The links are checked, and a wrong name fails the run, when
    they are read (`reader.validate_extra_links`); this only builds a catalog.
    """
    catalog: dict[str, dict[str, FieldType]] = {}
    same: dict[str, str] = {}
    for model in dict.fromkeys(link["model"] for link in links):
        parts = model.split(":")
        if len(parts) != 3:
            continue
        space, external_id, version = parts
        found = client.data_modeling.data_models.retrieve((space, external_id, version), inline_views=True)
        if not found:
            continue
        views = {view.external_id: view for view in found[0].views or [] if not isinstance(view, ViewId)}
        for name in dict.fromkeys(link["view"] for link in links if link["model"] == model):
            if name in views:
                catalog[f"{model}/{name}"] = view_fields(views[name])
                kind = CORE_VIEW_KINDS.get((views[name].space, name, views[name].version))
                if kind is not None:
                    same[f"{model}/{name}"] = kind
    return catalog, same


def effective_rules(client: CogniteClient, cfg: RunConfig, payload: Mapping[str, object]) -> ParsedRules | None:
    """The rules of this run, read and checked against the fields that exist.

    Args:
        client: Used to read the fields of the Core views and of the views the links name, and only when the run has
            rules.
        cfg: The run's config. Its `exclusionRules` are the deployment's.
        payload: The call's data. Its `exclusionRules` are those of the config file the run was started with, and its
            `extraLinks` name the views of that file that a rule can be for. They are read only when the run has
            rules, so a run without rules never looks at them.

    Returns:
        The rules, or None when both sources are missing, null or empty: then nothing is read for them.

    Raises:
        RulesTooLargeError: The rules of both sources together are over the cap. Nothing has been read or written yet.
        ValueError: A source is not a list. Nothing has been read or written yet.
    """
    from_file = payload.get("exclusionRules")
    if isinstance(from_file, str) and from_file.startswith("${"):
        from_file = (
            None  # a workflow reference that was not filled in: the run was started without rules, as for `scope`
        )
    sources = [cfg["exclusionRules"], from_file]
    if all(source is None or source == [] for source in sources):
        return None
    check_lists(sources)
    check_size(sources)
    check_count(sources)
    catalog, same = build_catalog(client, sources, lambda: parse_extra_links(payload.get("extraLinks")))
    return parse_rules(sources, catalog, same, origins=("deployment", "file"))


def build_catalog(
    client: CogniteClient, sources: Sequence[object], links: Callable[[], Sequence[ExtraLink]]
) -> tuple[FieldCatalog, dict[str, str]]:
    """The fields that rules can use, and which views of the config file are a kind's Core view.

    The Core views are always read. The file's models are read when a rule is for something else than a Core kind (a
    view of the file, or a mistake), and then the links must be well formed. They are also read, when the links are
    well formed, so that a rule for a kind reaches that kind's Core view among the links. Rules for Core kinds that
    meet no links, or links that are not well formed, need nothing of the file.
    """
    catalog: FieldCatalog = core_catalog(client)
    required = _names_other_than(sources, catalog)
    try:
        asked = links()
    except ValueError:
        if required:
            raise
        asked = []
    if not (required or asked):
        return catalog, {}
    link_catalog, same = link_views(client, asked)
    return {**catalog, **link_catalog}, same


def _names_other_than(sources: Sequence[object], catalog: Mapping[str, object]) -> bool:
    """Whether a rule is for something that is not in `catalog`: a view of the config file, or a mistake.
    An `appliesTo` that is not text names nothing; `parse_rules` skips that rule as malformed."""
    return any(
        isinstance(entry, Mapping)
        and isinstance(applies_to := entry.get("appliesTo"), str)
        and applies_to not in catalog
        for source in sources
        if isinstance(source, list)
        for entry in source
    )


def rule_kind(applied: AppliedRule) -> str | None:
    """The kind of entity an applied rule is for: its own, or the kind whose Core view it names.
    None for a rule that is only for views of the config file."""
    return next((target for target in applied.targets if target in HOME_DIMENSION), None)


def rule_records(parsed: ParsedRules) -> list[ExclusionRuleRecord]:
    """One record per rule, applied or skipped, in the order the rules were written: what the run writes about them.
    Each holds the rule as it was written."""
    records = [
        ExclusionRuleRecord(
            applied.position, "applied", _written(applied.entry), kind=rule_kind(applied), source=applied.source
        )
        for applied in parsed.applied
    ]
    records += [
        ExclusionRuleRecord(
            skipped.position,
            "skipped",
            _written(skipped.entry),
            skipped.code.value,
            skipped.reason,
            source=skipped.source,
        )
        for skipped in parsed.skipped
    ]
    return sorted(records, key=lambda record: record.position)


def _written(entry: object) -> Mapping[str, object]:
    return entry if isinstance(entry, Mapping) else {"entry": entry}


def rule_warnings(parsed: ParsedRules) -> list[dict[str, object]]:
    """A warning for each rule that was skipped. The run went on without it, so a mistake in a rule must be seen."""
    return [
        {
            "code": SKIPPED,
            "message": "An exclusion rule was skipped, and the run went on without it.",
            "subject": (skipped.label or "").strip() or f"rule {skipped.position}",
            "reason": skipped.reason,
            "skipCode": skipped.code.value,
        }
        for skipped in parsed.skipped
    ]


def rule_summary(parsed: ParsedRules, exclusions: Mapping[tuple[str | None, ...], int]) -> list[dict[str, object]]:
    """Each rule with its status and how many entities it excluded, for `validate`.

    The count is that of the rule's exclusion rows in the dimension that counts its kind first (`HOME_DIMENSION`), so
    an entity is counted once. A rule that was skipped has none.
    """
    rows: dict[tuple[str | None, str | None], int] = defaultdict(int)
    for (dimension, rule_category, *_), count in exclusions.items():
        rows[(dimension, rule_category)] += count
    kinds = {applied.position: rule_kind(applied) for applied in parsed.applied}
    summary: list[dict[str, object]] = []
    for record in rule_records(parsed):
        written = record.definition.get("label")
        label = written.strip() if isinstance(written, str) else written
        entry: dict[str, object] = {"position": record.position, "label": label, "status": record.status}
        if record.status == "skipped":
            entry.update(code=record.code, reason=record.reason, excluded=None)
        elif (kind := kinds[record.position]) is None:
            entry["excluded"] = None  # a view of the config file: `validate` does not read its nodes
        else:
            home = HOME_DIMENSION[kind]
            wanted = category(str(label))
            entry["excluded"] = sum(
                count
                for (dimension, rule_category), count in rows.items()
                if rule_category == wanted and dimension == home
            )
        summary.append(entry)
    return summary
