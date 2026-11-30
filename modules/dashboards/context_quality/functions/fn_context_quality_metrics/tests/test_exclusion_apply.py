"""Exclusion rules applied while counting (spec 001, section 5.1): an entity that a rule matches leaves every metric of
its kind, in every dimension that counts it, and is reported under `rule:<label>`."""

from typing import Any

import pytest
from cq.config import build_config
from cq.exclusion_rules import FieldCatalog, ParsedRules, parse_rules
from cq.metrics import compute
from parity_dataset import build_dataset
from sample_rules import SAMPLE_RESOURCES, SAMPLE_RULES
from tiny_data import NOW, annotation, asset, data, equipment, file, notification, object3d, timeseries, work_order

SP = "sp_a"
KINDS = ("assets", "equipment", "timeSeries", "files", "objects3d", "workOrders", "notifications", "annotations")
CATALOG: FieldCatalog = {kind: {"name": "text", "status": "text", "tags": "textList"} for kind in KINDS}


def rules_of(*raw: dict[str, object]) -> ParsedRules:
    return parse_rules([list(raw)], CATALOG)


def rule(
    label: str, kind: str, field: str = "externalId", operator: str = "startsWith", value: str = "x"
) -> dict[str, object]:
    return {"label": label, "appliesTo": kind, "field": field, "operator": operator, "value": value}


def run(loaded: dict[str, Any], rules: ParsedRules | None, overrides: dict[str, Any] | None = None) -> dict[str, Any]:
    cfg = build_config(overrides)
    return compute(loaded, cfg, {}, now=NOW, rules=rules)  # type: ignore[arg-type]


def totals(result: dict[str, Any], metric: str) -> list[int]:
    """[eligible, passing] of a metric, summed over every grain."""
    rows = [value for key, value in result["agg"].items() if key[0] == metric]
    return [sum(row[0] for row in rows), sum(row[1] for row in rows)]


def excluded(result: dict[str, Any]) -> dict[tuple[str, str], int]:
    """How many were excluded, by (dimension, category), summed over every grain."""
    counts: dict[tuple[str, str], int] = {}
    for (dimension, category, *_), count in result["exclusions"].items():
        counts[(dimension, category)] = counts.get((dimension, category), 0) + count
    return counts


def drilled_ids(result: dict[str, Any]) -> set[str]:
    return {item["id"] for item in result["drilldown"]}


# ---- every kind: it leaves its metrics and is counted under the rule, in the dimension that measured it


def kind_cases() -> list[tuple[str, dict[str, Any], str, str, set[str]]]:
    """(rule kind, the loaded data with an entity `x1` to exclude and `y1` to keep, headline metric, excluded in
    which dimensions, ids that must not be listed as gaps)."""
    return [
        (
            "assets",
            data(
                assets=[asset(SP, "root"), asset(SP, "x1", parent=(SP, "root")), asset(SP, "y1", parent=(SP, "root"))]
            ),
            "orphanRate",
            "asset-hierarchy,time-series,model-3d",  # an asset is counted in three dimensions
            {"x1"},
        ),
        (
            "equipment",
            data(equipment_=[equipment(SP, "x1"), equipment(SP, "y1")]),
            "associationRate",
            "equipment-asset",
            {"x1"},
        ),
        (
            "timeSeries",
            data(timeseries_=[timeseries(SP, "x1"), timeseries(SP, "y1")]),
            "tsToAssetRate",
            "time-series",
            {"x1"},
        ),
        ("files", data(files=[file(SP, "x1"), file(SP, "y1")]), "fileToAssetRate", "files", {"x1"}),
        (
            "objects3d",
            data(objects3d=[object3d(SP, "x1"), object3d(SP, "y1")]),
            "threeDToAssetRate",
            "model-3d",
            {"x1"},
        ),
        (
            "workOrders",
            data(work_orders=[work_order(SP, "x1"), work_order(SP, "y1")]),
            "woToAssetRate",
            "maintenance",
            {"x1"},
        ),
        (
            "notifications",
            data(notifications=[notification(SP, "x1"), notification(SP, "y1")]),
            "notificationToAssetRate",
            "maintenance",
            {"x1"},
        ),
        (
            "annotations",
            data(annotations=[annotation(SP, "x1", (SP, "a")), annotation(SP, "y1", (SP, "a"))]),
            "annotationCount",
            "file-annotation",
            {"x1"},
        ),
    ]


@pytest.mark.parametrize(("kind", "loaded", "metric", "dimensions", "hidden"), kind_cases())
def test_an_excluded_entity_leaves_its_metrics_and_is_counted_under_the_rule(
    kind: str, loaded: dict[str, Any], metric: str, dimensions: str, hidden: set[str]
) -> None:
    before = run(data_copy(loaded), None)
    after = run(loaded, rules_of(rule("Test", kind, value="x")))

    assert totals(after, metric)[0] == totals(before, metric)[0] - 1  # one fewer in the denominator
    assert excluded(after) == {(dimension, "rule:Test"): 1 for dimension in dimensions.split(",")}
    assert not hidden & drilled_ids(after)


def data_copy(loaded: dict[str, Any]) -> dict[str, Any]:
    """The compute step fills in fields on the rows, so each run gets its own copy."""
    return {key: [dict(row) for row in value] if isinstance(value, list) else value for key, value in loaded.items()}


def test_an_excluded_root_asset_is_only_excluded_from_the_metrics_that_count_roots() -> None:
    loaded = data(assets=[asset(SP, "x1"), asset(SP, "child", parent=(SP, "x1"))])  # `x1` has a child: a root

    result = run(loaded, rules_of(rule("Test", "assets")))

    # the coverage metrics measure no root, so a root leaves only the hierarchy dimension
    assert excluded(result) == {("asset-hierarchy", "rule:Test"): 1}


def test_both_sides_of_a_rate_lose_the_excluded_entity() -> None:
    loaded = data(
        assets=[asset(SP, "root"), asset(SP, "x1", parent=(SP, "root")), asset(SP, "y1", parent=(SP, "root"))],
        equipment_=[equipment(SP, "x1", (SP, "x1")), equipment(SP, "y1", (SP, "y1"))],
        timeseries_=[timeseries(SP, "x1", (SP, "x1")), timeseries(SP, "y1", (SP, "y1"))],
        files=[file(SP, "x1", (SP, "x1")), file(SP, "y1", (SP, "y1"))],
    )
    rules = rules_of(*(rule(kind, kind, value="x") for kind in ("assets", "equipment", "timeSeries", "files")))

    result = run(loaded, rules)

    # `y1` is the only entity left and it is linked: one of one. A linked entity left in the numerator would show here.
    for metric in ("associationRate", "tsToAssetRate", "fileToAssetRate"):
        assert totals(result, metric) == [1, 1], metric
    assert totals(result, "orphanRate") == [2, 2]  # the root and `y1`
    assert all(passing <= eligible for eligible, passing, *_ in result["agg"].values())


def test_an_asset_that_the_coverage_metrics_do_not_measure_is_excluded_from_the_hierarchy_only() -> None:
    config = {"tieringEnabled": True, "tierByTypeCode": {"pump": 1, "valve": 2}}
    loaded = data(
        assets=[
            asset(SP, "site"),
            asset(SP, "x-none", parent=(SP, "site")),  # no type, so no tier: neither coverage metric measures it
            asset(SP, "x-valve", parent=(SP, "site"), type_code="valve"),  # tier 2: time series coverage, not 3D
            asset(SP, "x-pump", parent=(SP, "site"), type_code="pump"),  # tier 1: both
        ]
    )

    result = run(loaded, rules_of(rule("Test", "assets", value="x-")), config)

    assert excluded(result) == {
        ("asset-hierarchy", "rule:Test"): 3,
        ("time-series", "rule:Test"): 2,
        ("model-3d", "rule:Test"): 1,
    }


# ---- what an exclusion does not change


def test_an_excluded_parent_is_still_a_parent_so_its_children_are_not_orphans() -> None:
    loaded = data(
        assets=[
            asset(SP, "site"),
            asset(SP, "x-mid", parent=(SP, "site")),
            asset(SP, "leaf", parent=(SP, "x-mid")),
        ]
    )

    result = run(loaded, rules_of(rule("Test", "assets", value="x-")))

    assert totals(result, "orphanRate") == [2, 2]  # `site` and `leaf` are counted, and neither is an orphan
    assert not any(item["metric"] == "orphansByTier" for item in result["drilldown"])  # nothing became an orphan


def test_an_excluded_time_series_still_gives_its_asset_coverage() -> None:
    loaded = data(
        assets=[asset(SP, "site"), asset(SP, "pump", parent=(SP, "site"))],
        timeseries_=[timeseries(SP, "x-sensor", (SP, "pump"))],
    )

    result = run(loaded, rules_of(rule("Test", "timeSeries", value="x-")))

    assert totals(result, "monitoringCoverage") == [1, 1]  # the pump still has a time series
    assert totals(result, "tsToAssetRate") == [0, 0]  # but the time series is not measured


def test_an_excluded_child_under_a_retired_parent_is_not_listed_and_is_counted_once() -> None:
    loaded = data(
        assets=[
            asset(SP, "site"),
            asset(SP, "old", parent=(SP, "site"), tags=("retired",)),
            asset(SP, "x-child", parent=(SP, "old")),
        ]
    )

    result = run(loaded, rules_of(rule("Test", "assets", value="x-")), {"retiredTag": "retired"})

    assert not any(item["metric"] == "activeChildrenUnderRetiredParents" for item in result["drilldown"])
    assert excluded(result)[("asset-hierarchy", "rule:Test")] == 1


def test_the_grain_of_an_exclusion_row_is_that_of_the_entity() -> None:
    loaded = data(
        assets=[asset(SP, "site"), asset(SP, "pump", parent=(SP, "site"), tags=("division:north",))],
        equipment_=[equipment(SP, "x1", (SP, "pump"))],
    )

    result = run(loaded, rules_of(rule("Test", "equipment")), {"divisionTagPrefix": "division:"})

    assert list(result["exclusions"]) == [("equipment-asset", "rule:Test", SP, SP, "north", None)]


# ---- the order of exclusions


def test_the_built_in_exclusions_come_first() -> None:
    cfg = {
        "exclusions": {
            "decommissionedTags": ["gone"],
            "syntheticTsPrefixes": ["CALC-"],
            "excludedFileExtensions": [".png"],
        }
    }
    loaded = data(
        equipment_=[{**equipment(SP, "x-old"), "tags": ["gone"]}],
        timeseries_=[{**timeseries(SP, "x-calc"), "name": "CALC-1"}],
        files=[{**file(SP, "x-pic"), "name": "p.png"}],
    )

    result = run(
        loaded, rules_of(*(rule(kind, kind, value="x-") for kind in ("equipment", "timeSeries", "files"))), cfg
    )

    assert excluded(result) == {
        ("equipment-asset", "user:decommissioned"): 1,
        ("time-series", "synthetic-timeseries"): 1,
        ("files", "user:file-extension"): 1,
    }  # none of them under a rule


def test_an_entity_that_two_rules_match_is_counted_once_under_the_first() -> None:
    loaded = data(equipment_=[equipment(SP, "x-1"), equipment(SP, "y-1")])

    first = run(
        data_copy(loaded), rules_of(rule("First", "equipment", value="x"), rule("Second", "equipment", value="x-"))
    )
    reversed_order = run(
        loaded, rules_of(rule("Second", "equipment", value="x-"), rule("First", "equipment", value="x"))
    )

    assert excluded(first) == {("equipment-asset", "rule:First"): 1}
    assert excluded(reversed_order) == {("equipment-asset", "rule:Second"): 1}


# ---- fields other than the id, and the kinds of a call


def test_a_rule_on_another_field_reads_it_from_the_rows_extra_values() -> None:
    loaded = data(
        equipment_=[
            {**equipment(SP, "e1"), "extra": {"name": "Spare pump"}},
            {**equipment(SP, "e2"), "extra": {"name": "Pump"}},
            equipment(
                SP, "e3"
            ),  # no extra: the field was not read, so nothing matches (a missing value matches nothing)
        ]
    )

    result = run(loaded, rules_of(rule("Spare", "equipment", field="name", operator="contains", value="spare")))

    assert excluded(result) == {("equipment-asset", "rule:Spare"): 1}


def test_a_status_of_an_annotation_is_a_field_too() -> None:
    suggested = {**annotation(SP, "an-1", (SP, "a")), "status": "Suggested", "extra": {"status": "Suggested"}}
    approved = {**annotation(SP, "an-2", (SP, "a")), "status": "Approved", "extra": {"status": "Approved"}}

    result = run(
        data(annotations=[suggested, approved]), rules_of(rule("Open", "annotations", "status", "equals", "suggested"))
    )

    assert totals(result, "annotationCount") == [1, 1]
    assert excluded(result) == {("file-annotation", "rule:Open"): 1}


def test_a_call_for_some_kinds_applies_only_the_rules_of_those_kinds() -> None:
    loaded = data(assets=[asset(SP, "x-a")], files=[file(SP, "x-f"), file(SP, "y-f")])
    rules = rules_of(rule("Assets", "assets", value="x"), rule("Files", "files", value="x"))

    cfg = build_config(None)

    result = compute(loaded, cfg, {}, now=NOW, kinds=frozenset({"files"}), rules=rules)  # type: ignore[arg-type]

    assert excluded(result) == {("files", "rule:Files"): 1}


# ---- the classification rows count the same entities as the metrics


def classification_eligible(result: dict[str, Any], kind: str) -> int:
    return sum(value[0] for key, value in result["classifications"].items() if key[0] == kind)


def test_the_classification_rows_leave_the_excluded_entities_too() -> None:
    loaded, latest, now = build_dataset()
    cfg = build_config({**SAMPLE_RESOURCES, **SAMPLE_RULES})
    before = compute(loaded, cfg, latest, now=now)
    kinds = {
        kind: classification_eligible(before, kind)
        for kind in ("assetType", "assetClass", "equipmentType", "fileCategory")
    }
    assert all(kinds.values())

    loaded, latest, now = build_dataset()
    rules = rules_of(
        rule("Deep", "assets", value="deep-"),  # nine valve assets in space B
        rule("E", "equipment", value="e-1"),
        rule("F", "files", value="f-1"),
    )
    after = compute(loaded, cfg, latest, now=now, rules=rules)

    assert classification_eligible(after, "assetType") == kinds["assetType"] - 9
    assert classification_eligible(after, "assetClass") == kinds["assetClass"] - 9  # unclassified ones are counted too
    assert classification_eligible(after, "equipmentType") == kinds["equipmentType"] - 1
    assert classification_eligible(after, "fileCategory") == kinds["fileCategory"] - 1


# ---- a run without rules is exactly what it was


@pytest.mark.parametrize(
    "rules",
    [None, parse_rules([], CATALOG), parse_rules([[rule("None", "assets", value="no-such-id")]], CATALOG)],
    ids=["no rules argument", "an empty set of rules", "rules that match nothing"],
)
def test_a_run_without_matching_rules_gives_the_same_result(rules: ParsedRules | None) -> None:
    cfg = build_config({**SAMPLE_RESOURCES, **SAMPLE_RULES})
    loaded, latest, now = build_dataset()
    expected = compute(loaded, cfg, latest, now=now)
    loaded, latest, now = build_dataset()

    result = compute(loaded, cfg, latest, now=now, rules=rules)

    assert result == expected


def test_everything_of_a_kind_excluded_makes_its_metrics_not_applicable_as_the_built_in_exclusions_do() -> None:
    loaded = data(equipment_=[equipment(SP, "x1"), equipment(SP, "x2")])

    result = run(loaded, rules_of(rule("All", "equipment")))

    assert totals(result, "associationRate") == [0, 0]
    assert excluded(result) == {("equipment-asset", "rule:All"): 2}
    reasons = {w["subject"]: w["reason"] for w in result["warnings"] if w["code"] == "metric-not-applicable"}
    assert reasons["associationRate"] == "all-excluded"
