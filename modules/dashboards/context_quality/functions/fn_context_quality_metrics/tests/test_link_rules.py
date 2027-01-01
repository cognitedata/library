"""Exclusion rules on the views of the config file's models (spec 001, sections 2, 5.1 and 6.1): the fields of those
views, their nodes read with the fields the rules need, and the links counted without the excluded nodes."""

from datetime import UTC, datetime
from typing import Any

import pytest
from cognite.client.data_classes.data_modeling import (
    ContainerId,
    DataModel,
    DirectRelation,
    MappedProperty,
    Node,
    Text,
    View,
    ViewId,
)
from cognite.client.data_classes.data_modeling.data_types import Timestamp
from cognite.client.data_classes.data_modeling.instances import Properties
from cognite.client.data_classes.data_modeling.views import ViewProperty
from cq import rule_run, runner
from cq.config import build_config
from cq.exclusion_rules import FieldCatalog, ParsedRules, parse_rules
from cq.extra_links import ExtraLink, ViewNodes, count_links, excluded_link_nodes, find_gaps, link_exclusion_counts
from cq.metrics import compute
from cq.reader import load_extra_links
from cq.rule_run import effective_rules, link_views, rule_records, rule_summary
from parity_dataset import build_dataset
from sample_rules import SAMPLE_RESOURCES

MODEL = "plant:Plant:v1"
PUMP = f"{MODEL}/Pump"
VALVE = f"{MODEL}/Valve"
BOX = ContainerId("plant", "Box")
PUMP_ID = ViewId("plant", "Pump", "v1")
FACILITY = "sp_a"
REF = {"space": "r", "externalId": "t"}


def prop(kind: Any) -> MappedProperty:
    return MappedProperty(BOX, "p", kind, True, False, False)


def view(name: str, properties: dict[str, ViewProperty]) -> View:
    return View("plant", name, "v1", properties, 0, 0, None, None, None, None, True, "node", True)


def pump_view() -> View:
    return view(
        "Pump",
        {
            "facilityCode": prop(Text()),
            "owner": prop(DirectRelation()),
            "parts": prop(DirectRelation(is_list=True)),
            "installed": prop(Timestamp()),
        },
    )


class FakeModels:
    def __init__(self, models: list[DataModel[View]]) -> None:
        self.models, self.calls = models, []  # type: ignore[var-annotated]

    def retrieve(self, ids: Any, inline_views: bool = False) -> list[DataModel[View]]:
        self.calls.append((ids, inline_views))
        return [m for m in self.models if (m.space, m.external_id, m.version) == tuple(ids)]


class FakeInstances:
    """The service's list endpoint, as `load_extra_links` reads it: one page of the nodes that have data in the view."""

    def __init__(self, nodes: list[Node]) -> None:
        self.nodes = nodes

    def post(self, url: str, json: dict[str, Any]) -> Any:
        source = json["sources"][0]["source"]
        view_id = ViewId(source["space"], source["externalId"], source["version"])
        items = [
            {
                "space": node.space,
                "externalId": node.external_id,
                "createdTime": node.created_time,
                "lastUpdatedTime": node.last_updated_time,
                "properties": {
                    view_id.space: {f"{view_id.external_id}/{view_id.version}": dict(node.properties[view_id])}
                },
            }
            for node in self.nodes
            if view_id in (node.properties or {})
        ]
        return type("Response", (), {"json": lambda self: {"items": items}})()


class FakeClient:
    def __init__(self, models: list[DataModel[View]], nodes: list[Node] | None = None) -> None:
        self.config = type("Config", (), {"project": "test-project"})()
        self.data_modeling = type("DM", (), {})()
        self.data_modeling.data_models = FakeModels(models)
        self.data_modeling.instances = FakeInstances(nodes or [])

    def post(self, url: str, json: dict[str, Any]) -> Any:
        return self.data_modeling.instances.post(url, json)


def plant(views: list[View] | None = None) -> DataModel[View]:
    return DataModel("plant", "Plant", "v1", False, 0, 0, None, None, views if views is not None else [pump_view()])


def links(view_name: str, *names: str) -> list[ExtraLink]:
    return [{"model": MODEL, "view": view_name, "property": name} for name in names]


def loaded(client: FakeClient, *names: str, fields: dict[str, frozenset[str]] | None = None) -> ViewNodes:
    """The nodes of the Pump view, as `load_extra_links` reads them."""
    return load_extra_links(client, links("Pump", *names), fields=fields)  # type: ignore[arg-type]


def pump(xid: str, space: str = FACILITY, created: int = 0, updated: int = 0, **props: Any) -> Node:
    return Node(space, xid, 1, updated, created, None, Properties({PUMP_ID: props}), None)


def rule(label: str, field: str, operator: str, value: str, target: str = "Pump") -> dict[str, object]:
    return {"label": label, "appliesTo": target, "field": field, "operator": operator, "value": value}


CATALOG: FieldCatalog = {PUMP: {"facilityCode": "text", "installed": "timestamp"}, VALVE: {"facilityCode": "text"}}


def rules_of(*raw: dict[str, object]) -> ParsedRules:
    return parse_rules([list(raw)], CATALOG)


# ---- the fields of the views a config file names


def test_the_catalog_has_the_usable_fields_of_the_views_the_links_name() -> None:
    client = FakeClient([plant([pump_view(), view("Valve", {"x": prop(Text())})])])

    catalog, _same = link_views(client, links("Pump", "owner"))  # type: ignore[arg-type]

    # only the view the links name, under `model/View`; the list of relations is not a field a rule can use
    assert catalog == {PUMP: {"facilityCode": "text", "owner": "relation", "installed": "timestamp"}}


def test_each_model_is_looked_up_once_with_its_views_inlined() -> None:
    client = FakeClient([plant()])

    link_views(client, links("Pump", "owner") + links("Pump", "parts"))  # type: ignore[arg-type]

    assert client.data_modeling.data_models.calls == [(("plant", "Plant", "v1"), True)]


def test_a_model_or_view_that_does_not_exist_is_left_out_and_does_not_fail_here() -> None:
    # the links are checked, and a wrong name fails the run, when they are read: this only builds a catalog
    client = FakeClient([plant()])
    missing_model: list[ExtraLink] = [{"model": "plant:Other:v1", "view": "Pump", "property": "owner"}]

    assert link_views(client, missing_model) == ({}, {})  # type: ignore[arg-type]
    assert link_views(client, links("Nope", "owner")) == ({}, {})  # type: ignore[arg-type]
    assert link_views(client, []) == ({}, {})  # type: ignore[arg-type]
    assert client.data_modeling.data_models.calls == [
        (("plant", "Other", "v1"), True),
        (("plant", "Plant", "v1"), True),
    ]


def test_a_malformed_model_name_is_left_out_before_links_are_validated() -> None:
    client = FakeClient([plant()])
    bad_model: list[ExtraLink] = [{"model": "not-a-model-id", "view": "Pump", "property": "owner"}]

    assert link_views(client, bad_model) == ({}, {})  # type: ignore[arg-type]
    assert client.data_modeling.data_models.calls == []


def test_a_rule_can_name_a_view_of_the_file_by_its_short_name_or_in_full(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(rule_run, "core_catalog", lambda _client: {})
    client = FakeClient([plant()])
    cfg = build_config({**SAMPLE_RESOURCES, "exclusionRules": [rule("Short", "facilityCode", "equals", "n")]})
    rules_only = {"exclusionRules": [rule("Long", "facilityCode", "equals", "s", target=PUMP)]}
    with_links = {**rules_only, **PAYLOAD_LINKS}

    rules = effective_rules(client, cfg, with_links)  # type: ignore[arg-type]
    without_links = effective_rules(client, cfg, rules_only)  # type: ignore[arg-type]

    assert rules is not None and [applied.rule.label for applied in rules.applied] == ["Short", "Long"]
    assert without_links is not None and without_links.count == 0  # no link names the view: nothing to apply to
    assert [skipped.code.value for skipped in without_links.skipped] == ["unknown-target", "unknown-target"]


# ---- the nodes, with the fields the rules need


def test_a_node_keeps_only_its_links_and_name_when_no_fields_are_asked_for() -> None:
    client = FakeClient([plant()], [pump("p1", facilityCode="N", owner=REF, name="Pump 1", created=1_700_000_000_000)])

    assert loaded(client, "owner") == {(MODEL, "Pump"): [(FACILITY, "p1", {"owner": REF, "name": "Pump 1"})]}


def test_a_node_keeps_the_fields_a_rule_names_and_nothing_else() -> None:
    client = FakeClient([plant()], [pump("p1", facilityCode="N", installed="2020", owner=REF, parts=[REF])])

    nodes = loaded(client, "owner", fields={PUMP: frozenset({"facilityCode"})})

    assert nodes[(MODEL, "Pump")][0][2] == {"facilityCode": "N", "owner": REF}


def test_the_times_of_a_node_are_added_when_a_rule_asks_for_them() -> None:
    client = FakeClient([plant()], [pump("p1", created=1_700_000_000_000, updated=1_750_000_000_000, facilityCode="N")])
    fields = {PUMP: frozenset({"createdTime", "lastUpdatedTime", "facilityCode"}), "assets": frozenset({"name"})}

    nodes = loaded(client, "owner", fields=fields)

    [(_, _, props)] = nodes[(MODEL, "Pump")]
    assert props == {
        "facilityCode": "N",
        "createdTime": datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC),
        "lastUpdatedTime": datetime(2025, 6, 15, 15, 6, 40, tzinfo=UTC),
    }  # the property is there already, and the Core kind in `fields` is not this view's business


def test_a_property_of_the_view_that_has_a_system_name_is_not_overwritten() -> None:
    client = FakeClient([plant()], [pump("p1", created=1_700_000_000_000, createdTime="the view's own")])

    nodes = loaded(client, "owner", fields={PUMP: frozenset({"createdTime"})})

    assert nodes[(MODEL, "Pump")][0][2] == {"createdTime": "the view's own"}


# ---- counting the links without the excluded nodes


def pumps() -> ViewNodes:
    return {
        (MODEL, "Pump"): [
            (FACILITY, "p-north-linked", {"facilityCode": "North", "owner": REF}),
            (FACILITY, "p-south-unlinked", {"facilityCode": "South"}),
            (FACILITY, "p-north-unlinked", {"facilityCode": " north "}),
            ("sp_elsewhere", "p-away", {"facilityCode": "North"}),  # not in a facility: never counted
        ]
    }


FACILITIES = {FACILITY: "alpha"}


def test_the_rules_exclude_nodes_by_any_field_and_without_case() -> None:
    excluded = excluded_link_nodes(
        links("Pump", "owner"), pumps(), rules_of(rule("North", "facilityCode", "equals", "NORTH"))
    )

    assert excluded == {
        (MODEL, "Pump"): {
            (FACILITY, "p-north-linked"): "rule:North",
            (FACILITY, "p-north-unlinked"): "rule:North",
            ("sp_elsewhere", "p-away"): "rule:North",
        }
    }
    assert excluded_link_nodes(links("Pump", "owner"), pumps(), None) == {}
    assert excluded_link_nodes(links("Pump", "owner"), pumps(), rules_of()) == {}


def test_a_rule_for_one_view_does_not_touch_another() -> None:
    nodes = {**pumps(), (MODEL, "Valve"): [(FACILITY, "v1", {"facilityCode": "North"})]}
    both = links("Pump", "owner") + links("Valve", "owner")

    excluded = excluded_link_nodes(both, nodes, rules_of(rule("North", "facilityCode", "equals", "north")))

    assert set(excluded) == {(MODEL, "Pump")}


def test_an_excluded_node_leaves_the_counts_of_the_link_and_the_list_of_gaps() -> None:
    link = links("Pump", "owner")
    excluded = excluded_link_nodes(link, pumps(), rules_of(rule("North", "facilityCode", "equals", "north")))

    counts = count_links(link, pumps(), FACILITIES, None, excluded)
    gaps = find_gaps(link, pumps(), FACILITIES, excluded)

    assert counts == {(MODEL, "Pump", "owner", FACILITY): [1, 0, 1]}  # only the south pump: eligible, not linked
    assert [gap["external_id"] for gap in gaps] == ["p-south-unlinked"]
    # without the rules the same nodes are counted as they always were
    assert count_links(link, pumps(), FACILITIES) == {(MODEL, "Pump", "owner", FACILITY): [3, 1, 2]}
    assert [gap["external_id"] for gap in find_gaps(link, pumps(), FACILITIES)] == [
        "p-south-unlinked",
        "p-north-unlinked",
    ]


def test_a_facility_whose_nodes_are_all_excluded_still_gets_a_count_of_zero() -> None:
    # without a row the dashboard would show the figure of an older run for this link, as if it still held
    link = links("Pump", "owner")
    nodes = {(MODEL, "Pump"): [(FACILITY, "p1", {"facilityCode": "North"})]}
    excluded = excluded_link_nodes(link, nodes, rules_of(rule("North", "facilityCode", "equals", "north")))

    counts = count_links(link, nodes, {FACILITY: "alpha", "sp_b": "beta"}, None, excluded)

    # the facility that holds the node has a row of zeros; the one that holds none of the view's nodes has none, as
    # it never had: the view is not empty, so no rows are made up for the facilities that have nothing of it
    assert counts == {(MODEL, "Pump", "owner", FACILITY): [0, 0, 0]}


def test_an_excluded_node_is_counted_once_in_the_exclusion_rows_however_many_links_the_view_has() -> None:
    two = links("Pump", "owner", "parts")
    excluded = excluded_link_nodes(two, pumps(), rules_of(rule("North", "facilityCode", "equals", "north")))

    assert link_exclusion_counts(FACILITIES, excluded) == {
        (PUMP, "rule:North", FACILITY, "alpha", None, None): 2  # the node outside the facility is not counted
    }
    assert link_exclusion_counts(FACILITIES, {}) == {}


def test_the_first_matching_rule_names_the_category() -> None:
    first = rule("First", "facilityCode", "startsWith", "no")
    second = rule("Second", "facilityCode", "equals", "north")

    excluded = excluded_link_nodes(links("Pump", "owner"), pumps(), rules_of(first, second))

    assert set(excluded[(MODEL, "Pump")].values()) == {"rule:First"}


def test_a_rule_can_use_the_id_the_space_and_a_time_of_the_node() -> None:
    nodes = {
        (MODEL, "Pump"): [
            (FACILITY, "old-1", {"installed": "2019-05-01T00:00:00Z"}),
            (FACILITY, "new-1", {"installed": "2024-05-01T00:00:00Z"}),
            (FACILITY, "none-1", {}),
        ]
    }
    link = links("Pump", "owner")

    by_time = excluded_link_nodes(link, nodes, rules_of(rule("Old", "installed", "before", "2020-01-01")))
    by_id = excluded_link_nodes(link, nodes, rules_of(rule("Ids", "externalId", "startsWith", "new-")))

    assert list(by_time[(MODEL, "Pump")]) == [(FACILITY, "old-1")]  # a node without the value matches nothing
    assert list(by_id[(MODEL, "Pump")]) == [(FACILITY, "new-1")]


# ---- compute_metrics and validate


class Loads:
    """What `load_extra_links` was asked for."""

    def __init__(self) -> None:
        self.calls: list[tuple[list[ExtraLink], dict[str, frozenset[str]] | None]] = []


def canned(monkeypatch: pytest.MonkeyPatch, core_loader_takes_fields: bool) -> Loads:
    loads = Loads()
    facility = next(iter(build_dataset()[0]["facility_spaces"]))

    def compute_run(_client: Any, cfg: Any, *args: object) -> tuple[Any, dict[str, Any]]:
        rules = args[0] if args else None
        data, latest, now = build_dataset()
        return data, compute(data, cfg, latest, now=now, rules=rules)  # type: ignore[arg-type]

    nodes: ViewNodes = {
        (MODEL, "Pump"): [
            (facility, "p-1", {"facilityCode": "North", "owner": REF}),
            (facility, "p-2", {"facilityCode": "South"}),
            (facility, "p-3", {"facilityCode": "North"}),
        ]
    }

    def load_with_fields(
        _client: Any, asked: list[ExtraLink], fields: dict[str, frozenset[str]] | None = None
    ) -> ViewNodes:
        loads.calls.append((asked, fields))
        return nodes

    def load_without_fields(_client: Any, asked: list[ExtraLink]) -> ViewNodes:
        loads.calls.append((asked, None))
        return nodes

    monkeypatch.setattr(runner, "compute_run", compute_run)
    monkeypatch.setattr(runner, "validate_extra_links", lambda *_a, **_k: {})
    monkeypatch.setattr(rule_run, "core_catalog", lambda _client: {"equipment": {}})
    monkeypatch.setattr(rule_run, "link_views", lambda _client, _links: (CATALOG, {}))
    monkeypatch.setattr(
        runner, "load_extra_links", load_with_fields if core_loader_takes_fields else load_without_fields
    )
    return loads


class RecordingClient:
    def __init__(self) -> None:
        self.config = type("Config", (), {"project": "test-project"})()
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def post(self, url: str, json: dict[str, Any]) -> None:
        self.calls.append((url, json))


def props_of(client: RecordingClient, kind: str) -> list[dict[str, Any]]:
    items = [item for _, body in client.calls for item in body["items"]]
    return [i["sources"][0]["properties"] for i in items if i["sources"][0]["properties"]["rowKind"] == kind]


def start(client: RecordingClient, payload: dict[str, Any]) -> dict[str, Any]:
    """`compute_metrics` with the recording client."""
    return runner.compute_metrics(client, build_config(SAMPLE_RESOURCES), payload)  # type: ignore[arg-type]


def check(payload: dict[str, Any]) -> dict[str, Any]:
    """`validate` with a recording client."""
    return runner.validate(RecordingClient(), build_config(SAMPLE_RESOURCES), payload)  # type: ignore[arg-type]


PAYLOAD_LINKS = {"extraLinks": [{"model": MODEL, "links": ["Pump.owner"]}]}


def test_a_run_counts_the_links_without_the_excluded_nodes_and_writes_their_exclusion_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loads = canned(monkeypatch, core_loader_takes_fields=True)
    client = RecordingClient()
    payload = {**PAYLOAD_LINKS, "exclusionRules": [rule("North", "facilityCode", "equals", "north")]}

    start(client, payload)

    [counted] = props_of(client, "extraLink")
    assert (counted["eligibleCount"], counted["passingCount"], counted["issueCount"]) == (1, 0, 1)  # only `p-2`
    assert [gap["entityId"] for gap in props_of(client, "extraLinkGap")] == ["p-2"]
    custom = [row for row in props_of(client, "exclusion") if row["dimensionId"] == PUMP]
    assert [(row["exclusionCategory"], row["excludedCount"]) for row in custom] == [("rule:North", 2)]
    [rule_row] = props_of(client, "exclusionRule")
    assert rule_row["exclusionCategory"] == "rule:North"
    # the loader was asked for the fields the rule needs on this view
    assert loads.calls[0][1] == {PUMP: frozenset({"facilityCode"})}


def test_a_run_whose_rules_are_all_for_the_core_kinds_loads_the_links_as_it_always_did(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loads = canned(monkeypatch, core_loader_takes_fields=False)  # a loader that takes no `fields` at all
    client = RecordingClient()
    rules = [{"label": "E", "appliesTo": "equipment", "field": "externalId", "operator": "startsWith", "value": "e-1"}]

    start(client, {**PAYLOAD_LINKS, "exclusionRules": rules})

    assert len(loads.calls) == 1
    [counted] = props_of(client, "extraLink")
    assert counted["eligibleCount"] == 3  # nothing of the file's views is excluded


def test_a_run_without_rules_counts_the_links_as_it_did(monkeypatch: pytest.MonkeyPatch) -> None:
    loads = canned(monkeypatch, core_loader_takes_fields=False)
    client = RecordingClient()

    start(client, PAYLOAD_LINKS)

    [counted] = props_of(client, "extraLink")
    assert (counted["eligibleCount"], counted["passingCount"], counted["issueCount"]) == (3, 1, 2)
    assert not props_of(client, "exclusionRule")
    assert len(loads.calls) == 1


def test_validate_does_not_read_the_links_so_it_has_no_count_for_a_rule_on_their_views(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loads = canned(monkeypatch, core_loader_takes_fields=True)
    payload = {**PAYLOAD_LINKS, "exclusionRules": [rule("North", "facilityCode", "equals", "north")]}

    response = check(payload)

    assert loads.calls == []
    assert [(r["label"], r["status"], r["excluded"]) for r in response["rules"]] == [("North", "applied", None)]


@pytest.mark.parametrize("odd", ["x", [{"model": "bad", "links": ["A.b"]}], {"model": MODEL}])
def test_validate_without_rules_does_not_look_at_the_links_as_it_never_did(
    monkeypatch: pytest.MonkeyPatch, odd: object
) -> None:
    canned(monkeypatch, core_loader_takes_fields=False)

    response = check({"extraLinks": odd})

    assert response["status"] == "succeeded"
    assert "rules" not in response


CORE_RULE = {"label": "E", "appliesTo": "equipment", "field": "externalId", "operator": "startsWith", "value": "e-1"}


def test_rules_only_for_core_kinds_never_look_at_the_links(monkeypatch: pytest.MonkeyPatch) -> None:
    canned(monkeypatch, core_loader_takes_fields=False)

    def not_called(_client: Any, _links: Any) -> dict[str, Any]:
        raise AssertionError("the file's models were looked up for rules that are only for Core kinds")

    monkeypatch.setattr(rule_run, "link_views", not_called)
    payload = {"exclusionRules": [CORE_RULE], "extraLinks": "x"}  # extraLinks that validate has never read

    response = check(payload)

    assert [(r["label"], r["status"]) for r in response["rules"]] == [("E", "applied")]


def test_a_rule_for_a_view_of_the_file_needs_its_links_to_be_well_formed(monkeypatch: pytest.MonkeyPatch) -> None:
    canned(monkeypatch, core_loader_takes_fields=False)
    payload = {"exclusionRules": [rule("North", "facilityCode", "equals", "north")], "extraLinks": "x"}

    with pytest.raises(ValueError, match="extraLinks must be a list"):
        check(payload)


def test_a_property_of_a_view_with_a_system_name_is_typed_by_the_view_not_by_the_system(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # `load_extra_links` keeps the view's own `createdTime`, so the rule must read it as the view declares it: as text
    monkeypatch.setattr(rule_run, "core_catalog", lambda _client: {})
    own = {PUMP: {"createdTime": "text"}}
    monkeypatch.setattr(rule_run, "link_views", lambda _client, _links: (own, {}))
    cfg = build_config({**SAMPLE_RESOURCES, "exclusionRules": [rule("Own", "createdTime", "equals", "abc")]})

    rules = effective_rules(RecordingClient(), cfg, PAYLOAD_LINKS)  # type: ignore[arg-type]

    assert rules is not None and [applied.rule.label for applied in rules.applied] == ["Own"]
    assert rules.applied[0].targets[PUMP].field_type == "text"


def test_the_summary_has_no_count_for_a_rule_on_a_view_of_the_file() -> None:
    [entry] = rule_summary(
        rules_of(rule("North", "facilityCode", "equals", "north")), {(PUMP, "rule:North", "sp_a"): 2}
    )

    assert (entry["status"], entry["excluded"]) == ("applied", None)


# ---- one view, one rule: a kind and its Core view are the same nodes (spec 001, section 5.1)

CORE_MODEL = "cdf_cdm:CogniteCore:v1"
CORE_SERIES = f"{CORE_MODEL}/CogniteTimeSeries"
SERIES_ID = ViewId("cdf_cdm", "CogniteTimeSeries", "v1")
SERIES_FIELDS: FieldCatalog = {"timeSeries": {"unit": "relation"}, CORE_SERIES: {"unit": "relation"}}


def series_view(space: str = "cdf_cdm") -> View:
    return View(
        space,
        "CogniteTimeSeries",
        "v1",
        {"unit": prop(DirectRelation())},
        0,
        0,
        None,
        None,
        None,
        None,
        True,
        "node",
        True,
    )


def core_model(views: list[View]) -> DataModel[View]:
    return DataModel("cdf_cdm", "CogniteCore", "v1", False, 0, 0, None, None, views)


def series_links() -> list[ExtraLink]:
    return [{"model": CORE_MODEL, "view": "CogniteTimeSeries", "property": "unit"}]


def series_rule(target: str, label: str = "No unit") -> dict[str, object]:
    return {"label": label, "appliesTo": target, "field": "unit", "operator": "isEmpty"}


def test_the_core_views_among_the_views_of_the_file_are_known_by_the_kind_they_stand_for() -> None:
    client = FakeClient([core_model([series_view()]), plant([series_view("plant")])])
    both = [*series_links(), {"model": MODEL, "view": "CogniteTimeSeries", "property": "unit"}]

    catalog, same = link_views(client, both)  # type: ignore[arg-type]

    assert set(catalog) == {CORE_SERIES, f"{MODEL}/CogniteTimeSeries"}
    # the view of the same name in another space is another view: it has no kind
    assert same == {CORE_SERIES: "timeSeries"}


@pytest.mark.parametrize("target", ["timeSeries", CORE_SERIES, "CogniteTimeSeries"])
def test_a_rule_for_a_kind_or_for_its_core_view_applies_to_both(target: str) -> None:
    parsed = parse_rules([[series_rule(target)]], SERIES_FIELDS, {CORE_SERIES: "timeSeries"})

    [applied] = parsed.applied
    assert set(applied.targets) == {"timeSeries", CORE_SERIES}


def test_a_view_of_another_space_with_the_same_name_is_not_the_core_view() -> None:
    other = f"{MODEL}/CogniteTimeSeries"
    catalog = {**SERIES_FIELDS, other: {"unit": "relation"}}

    [applied] = parse_rules([[series_rule("timeSeries")]], catalog, {CORE_SERIES: "timeSeries"}).applied

    assert other not in applied.targets


def test_without_the_core_views_among_the_links_a_rule_is_as_it_was() -> None:
    [applied] = parse_rules([[series_rule("timeSeries")]], SERIES_FIELDS).applied

    assert set(applied.targets) == {"timeSeries"}


def test_a_kind_the_project_does_not_have_is_not_added_as_a_target() -> None:
    catalog: FieldCatalog = {CORE_SERIES: {"unit": "relation"}}  # the kind is not in the catalog

    [applied] = parse_rules([[series_rule(CORE_SERIES)]], catalog, {CORE_SERIES: "timeSeries"}).applied

    assert set(applied.targets) == {CORE_SERIES}


def series_nodes() -> ViewNodes:
    return {(CORE_MODEL, "CogniteTimeSeries"): [("sp_a", "ts-1", {"unit": REF}), ("sp_a", "ts-2", {})]}


def test_a_rule_for_the_kind_removes_the_nodes_of_its_core_view_from_the_link_counts() -> None:
    parsed = parse_rules([[series_rule("timeSeries")]], SERIES_FIELDS, {CORE_SERIES: "timeSeries"})

    removed = excluded_link_nodes(series_links(), series_nodes(), parsed)

    assert removed == {(CORE_MODEL, "CogniteTimeSeries"): {("sp_a", "ts-2"): "rule:No unit"}}


def test_a_rule_for_the_core_view_records_the_kind_it_resolved_to() -> None:
    parsed = parse_rules([[series_rule(CORE_SERIES)]], SERIES_FIELDS, {CORE_SERIES: "timeSeries"})

    [record] = rule_records(parsed)

    assert record.kind == "timeSeries"
    assert record.definition["appliesTo"] == CORE_SERIES  # as written, whatever it resolved to


def test_a_rule_for_a_view_named_in_full_removes_those_nodes_and_is_counted_for_the_kind() -> None:
    parsed = parse_rules([[series_rule(CORE_SERIES)]], SERIES_FIELDS, {CORE_SERIES: "timeSeries"})
    exclusions = {("time-series", "rule:No unit", "sp_a", None, None, None): 7}

    [entry] = rule_summary(parsed, exclusions)

    assert entry["excluded"] == 7  # the nodes the built-in dimension counted: no longer unknown for a Core view


def test_the_models_of_the_file_are_read_for_a_rule_for_a_kind_when_a_link_names_its_core_view(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = FakeClient([core_model([series_view()])])
    monkeypatch.setattr(rule_run, "core_catalog", lambda _client: {"timeSeries": {"unit": "relation"}})
    payload = {
        "exclusionRules": [series_rule("timeSeries")],
        "extraLinks": [{"model": CORE_MODEL, "links": ["CogniteTimeSeries.unit"]}],
    }

    rules = effective_rules(client, build_config(SAMPLE_RESOURCES), payload)  # type: ignore[arg-type]

    assert rules is not None
    assert set(rules.applied[0].targets) == {"timeSeries", CORE_SERIES}


def test_a_rule_for_a_kind_does_not_read_the_models_of_a_run_that_has_no_links(monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeClient([core_model([series_view()])])
    monkeypatch.setattr(rule_run, "core_catalog", lambda _client: {"timeSeries": {"unit": "relation"}})

    rules = effective_rules(client, build_config(SAMPLE_RESOURCES), {"exclusionRules": [series_rule("timeSeries")]})  # type: ignore[arg-type]

    assert rules is not None
    assert client.data_modeling.data_models.calls == []


def test_a_run_counts_the_links_without_the_nodes_that_a_rule_for_the_kind_excludes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    canned(monkeypatch, core_loader_takes_fields=True)
    monkeypatch.setattr(rule_run, "core_catalog", lambda _client: {"equipment": {}})
    monkeypatch.setattr(rule_run, "link_views", lambda _client, _links: (CATALOG, {PUMP: "equipment"}))
    client = RecordingClient()
    by_kind = {"label": "P", "appliesTo": "equipment", "field": "externalId", "operator": "startsWith", "value": "p-1"}

    start(client, {**PAYLOAD_LINKS, "exclusionRules": [by_kind]})

    [counted] = props_of(client, "extraLink")
    assert counted["eligibleCount"] == 2  # `p-1` is a node of the view that the kind stands for
    custom = [row for row in props_of(client, "exclusion") if row["dimensionId"] == PUMP]
    assert [(row["exclusionCategory"], row["excludedCount"]) for row in custom] == [("rule:P", 1)]
