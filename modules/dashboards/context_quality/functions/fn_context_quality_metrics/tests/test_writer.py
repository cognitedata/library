"""The Records external ids the writer produces, and the payloads that go with them."""

import hashlib
import itertools
import json
import re
from datetime import UTC, datetime
from typing import Any, Literal

from cq import writer
from cq.config import build_config
from cq.types import DrillItem, Grain


def grain(unit: str, tier: int = 1) -> Grain:
    return {"unit": unit, "facility": f"fac-{unit}", "div": None, "disc": None, "tier": tier}


def item(unit: str, entity_id: str, metric: str = "orphansByTier", label: str = "L") -> DrillItem:
    return {
        "metric": metric,
        "dim": "asset-hierarchy",
        "g": grain(unit),
        "id": entity_id,
        "label": label,
        "detail": "d",
        "owner": "o",
        "classes": None,
    }


def keys(rows: list[tuple[str, Any]]) -> list[str]:
    return [key for key, _ in rows]


class RecordingClient:
    def __init__(self) -> None:
        self.config = type("Config", (), {"project": "p"})()
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, json: dict[str, Any]) -> None:
        self.calls.append(json)

    def external_ids(self) -> list[str]:
        return [i["externalId"] for call in self.calls for i in call["items"]]


# ---------------------------------------------------------------- drilldown


def test_the_same_entity_id_in_two_spaces_gets_two_different_external_ids() -> None:
    rows = writer.drilldown_rows([item("sp_a", "asset-1"), item("sp_b", "asset-1")], cap=500)

    assert len(set(keys(rows))) == 2
    assert [props["reportingUnitId"] for _, props in rows] == ["sp_a", "sp_b"]


def test_the_same_entity_in_two_metrics_gets_two_different_external_ids() -> None:
    rows = writer.drilldown_rows([item("sp_a", "a-1", "orphansByTier"), item("sp_a", "a-1", "depthOutliers")], cap=500)

    assert len(set(keys(rows))) == 2


def test_a_drilldown_id_is_a_pure_function_of_its_logical_key() -> None:
    first = writer.drilldown_rows([item("sp_a", "a-1"), item("sp_b", "b-1")], cap=500)
    again = writer.drilldown_rows([item("sp_a", "a-1"), item("sp_b", "b-1")], cap=500)
    reordered = writer.drilldown_rows([item("sp_b", "b-1"), item("sp_a", "a-1")], cap=500)
    relabelled = writer.drilldown_rows([item("sp_a", "a-1", label="Renamed")], cap=500)

    assert keys(first) == keys(again)
    assert set(keys(first)) == set(keys(reordered))
    assert keys(relabelled)[0] == keys(first)[0]  # the id follows the logical key, not the label or other payload


def test_the_drilldown_id_scheme_is_pinned() -> None:
    """If this changes, retries of a run written by the previous version stop being idempotent. Change it knowingly."""
    rows = writer.drilldown_rows([item("sp_a", "a-1")], cap=500)

    assert keys(rows) == ["drill:orphansByTier:ea66eea231501a82699f4aa47cb0835e"]


def test_the_drilldown_id_follows_the_documented_encoding() -> None:
    """sha256 of the compact JSON of [rowKind, metric, dimension, space, entity id], first 32 hex characters."""
    digest = hashlib.sha256(
        json.dumps(["drilldown", "orphansByTier", "asset-hierarchy", "sp_a", "a-1"], separators=(",", ":")).encode()
    ).hexdigest()[:32]

    assert keys(writer.drilldown_rows([item("sp_a", "a-1")], cap=500)) == [f"drill:orphansByTier:{digest}"]


def test_the_classification_id_follows_the_documented_encoding() -> None:
    """sha256 of the compact JSON of the complete row key (kind, id, name, dimension, space, facility, division,
    discipline, owner, tier)."""
    logical_key = [
        "classification",
        "assetType",
        "pump",
        "Pump",
        "asset-hierarchy",
        "sp_a",
        "fac-sp_a",
        None,
        None,
        "o",
        1,
    ]
    digest = hashlib.sha256(json.dumps(logical_key, separators=(",", ":")).encode()).hexdigest()[:32]

    assert keys(writer.classification_rows(classification())) == [f"cls:assetType:{digest}"]


def test_separator_characters_in_entity_ids_cannot_make_two_entities_look_alike() -> None:
    rows = writer.drilldown_rows([item("u", "a|b"), item("u|a", "b"), item("u", "a:b"), item("u:a", "b")], cap=500)

    assert len(set(keys(rows))) == 4


def test_a_very_long_entity_id_still_gives_a_short_external_id() -> None:
    rows = writer.drilldown_rows([item("sp_a", "x" * 400)], cap=500)

    assert len(keys(rows)[0]) < 80
    assert props_of(rows)[0]["entityId"] == "x" * 400  # the payload keeps the full entity id


def props_of(rows: list[tuple[str, Any]]) -> list[dict[str, Any]]:
    return [props for _, props in rows]


def test_the_drilldown_payload_is_unchanged() -> None:
    entry = item("sp_a", "a-1")
    entry["classes"] = {"assetType": "Pump"}

    ((_, props),) = writer.drilldown_rows([entry], cap=500)

    assert props == {
        "rowKind": "drilldown",
        "metricId": "orphansByTier",
        "dimensionId": "asset-hierarchy",
        "reportingUnitId": "sp_a",
        "facilityId": "fac-sp_a",
        "ownerId": "o",
        "tier": 1,
        "entityId": "a-1",
        "entityLabel": "L",
        "detail": "d",
        "matched": False,
        "cellsJson": json.dumps({"assetType": "Pump"}, sort_keys=True),
    }


def test_the_per_metric_and_unit_cap_still_applies() -> None:
    rows = writer.drilldown_rows([item("sp_a", f"a-{i}") for i in range(5)] + [item("sp_b", "b-1")], cap=2)

    assert [props["entityId"] for props in props_of(rows)] == ["a-0", "a-1", "b-1"]


# ---------------------------------------------------------------- classification


def classification(
    kind: str = "assetType", cid: str = "pump", name: str = "Pump", unit: str = "sp_a", **over: Any
) -> dict[tuple, list[int]]:
    key = {
        "dim": "asset-hierarchy",
        "facility": f"fac-{unit}",
        "div": None,
        "disc": None,
        "owner": "o",
        "tier": 1,
        **over,
    }
    return {
        (kind, cid, name, key["dim"], unit, key["facility"], key["div"], key["disc"], key["owner"], key["tier"]): [4, 3]
    }


def test_classification_nodes_with_the_same_external_id_but_different_labels_do_not_collide() -> None:
    both = {**classification(name="Pump (space A)"), **classification(name="Pump (space B)")}

    rows = writer.classification_rows(both)

    assert len(rows) == 2
    assert len(set(keys(rows))) == 2


def test_the_same_classification_in_two_spaces_does_not_collide() -> None:
    both = {**classification(unit="sp_a"), **classification(unit="sp_b")}

    assert len(set(keys(writer.classification_rows(both)))) == 2


def test_every_part_of_the_classification_key_is_part_of_its_id() -> None:
    base = classification()
    variants = [
        classification(kind="assetClass"),
        classification(cid="tank"),
        classification(name="Other"),
        classification(dim="files"),
        classification(unit="sp_b"),
        classification(div="north"),
        classification(disc="mechanical"),
        classification(owner="p"),
        classification(tier=2),
    ]
    ids = keys(writer.classification_rows(base))
    for variant in variants:
        ids += keys(writer.classification_rows(variant))

    assert len(set(ids)) == len(variants) + 1


def test_a_classification_id_is_deterministic() -> None:
    assert keys(writer.classification_rows(classification())) == keys(writer.classification_rows(classification()))


def test_the_classification_id_scheme_is_pinned() -> None:
    assert keys(writer.classification_rows(classification())) == ["cls:assetType:67203390f5a6c81acee03d418e74b9cd"]


def test_the_classification_payload_is_unchanged() -> None:
    ((_, props),) = writer.classification_rows(classification())

    assert props == {
        "rowKind": "classification",
        "classificationKind": "assetType",
        "classificationId": "pump",
        "classificationName": "Pump",
        "dimensionId": "asset-hierarchy",
        "reportingUnitId": "sp_a",
        "facilityId": "fac-sp_a",
        "ownerId": "o",
        "tier": 1,
        "eligibleCount": 4,
        "passingCount": 3,
        "issueCount": 1,
    }


# ---------------------------------------------------------------- exclusion rules


def rule_record(
    position: int,
    status: Literal["applied", "skipped"] = "applied",
    definition: dict[str, object] | None = None,
    code: str | None = None,
    reason: str | None = None,
) -> writer.ExclusionRuleRecord:
    given = {"label": "Test assets", "appliesTo": "assets", "field": "externalId", "operator": "startsWith"}
    return writer.ExclusionRuleRecord(position, status, definition or {**given, "value": "TEST_"}, code, reason)


def test_each_rule_gets_one_row_keyed_by_its_position() -> None:
    rows = writer.exclusion_rule_rows([rule_record(0), rule_record(1), rule_record(12)])

    assert keys(rows) == ["rule:0000", "rule:0001", "rule:0012"]
    assert writer.exclusion_rule_rows([]) == []


def test_an_applied_rule_row_holds_its_category_and_its_definition_and_no_count() -> None:
    [(_, props)] = writer.exclusion_rule_rows([rule_record(0)])

    assert set(props) == {"rowKind", "exclusionCategory", "ruleDefinition"}  # no count: the exclusion rows hold those
    assert props["rowKind"] == "exclusionRule"
    assert props["exclusionCategory"] == "rule:Test assets"
    assert json.loads(props["ruleDefinition"]) == {
        "rule": {
            "label": "Test assets",
            "appliesTo": "assets",
            "field": "externalId",
            "operator": "startsWith",
            "value": "TEST_",
        },
        "status": "applied",
    }


def test_a_rule_row_names_the_kind_the_rule_resolved_to_when_it_has_one() -> None:
    record = writer.ExclusionRuleRecord(0, "applied", {"label": "A", "appliesTo": "m:M:v1/V"}, kind="timeSeries")

    [(_, props)] = writer.exclusion_rule_rows([record])

    assert json.loads(props["ruleDefinition"])["kind"] == "timeSeries"
    [(_, plain)] = writer.exclusion_rule_rows([rule_record(0)])
    assert "kind" not in json.loads(plain["ruleDefinition"])


def test_a_skipped_rule_row_says_why() -> None:
    skipped = rule_record(
        3, "skipped", {"label": "Spare parts", "field": "descripton"}, "field-not-found", "field 'descripton' not found"
    )
    [(_, props)] = writer.exclusion_rule_rows([skipped])

    assert props["exclusionCategory"] == "rule:Spare parts"
    assert json.loads(props["ruleDefinition"]) == {
        "rule": {"label": "Spare parts", "field": "descripton"},
        "status": "skipped",
        "code": "field-not-found",
        "reason": "field 'descripton' not found",
    }


def test_a_rule_without_a_usable_label_has_no_category() -> None:
    for definition in ({"field": "name"}, {"label": "   "}, {"label": 7}, {"label": None}):
        [(_, props)] = writer.exclusion_rule_rows([rule_record(0, "skipped", definition, "malformed", "no label")])
        assert "exclusionCategory" not in props


def test_the_label_in_the_category_has_no_surrounding_spaces() -> None:
    [(_, props)] = writer.exclusion_rule_rows([rule_record(0, definition={"label": "  Spare parts "})])

    assert props["exclusionCategory"] == "rule:Spare parts"


def test_rules_that_share_a_label_still_get_their_own_rows() -> None:
    skipped = rule_record(0, "skipped", {"label": "a", "field": "nope"}, "field-not-found", "x")
    applied = rule_record(1, definition={"label": "a", "field": "name"})
    twice = rule_record(2, "skipped", {"label": "a"}, "duplicate-label", "x")

    assert keys(writer.exclusion_rule_rows([skipped, applied, twice])) == ["rule:0000", "rule:0001", "rule:0002"]


def test_the_definition_is_written_as_it_was_given_and_the_same_way_every_time() -> None:
    given = {"value": ["b", "ä", {"x": 1}], "label": "L", "operator": "in"}
    reordered = dict(reversed(list(given.items())))
    [(_, first)] = writer.exclusion_rule_rows([rule_record(0, definition=given)])
    [(_, second)] = writer.exclusion_rule_rows([rule_record(0, definition=reordered)])

    assert first["ruleDefinition"] == second["ruleDefinition"]
    assert json.loads(first["ruleDefinition"])["rule"] == given


def test_a_definition_that_cannot_be_written_as_json_does_not_stop_the_run() -> None:
    odd_value = {"label": "L", "value": datetime(2024, 1, 1, tzinfo=UTC)}
    mixed_keys = {1: "a", "label": "L"}  # a YAML rule with a key that is not text still has to be recorded
    nested_keys = {"label": "L", "value": {(1, 2): 3, "x": {4: 5}}}
    for definition in (odd_value, mixed_keys, nested_keys):
        [(_, props)] = writer.exclusion_rule_rows([rule_record(0, "skipped", definition, "malformed", "bad")])

        written = json.loads(props["ruleDefinition"])
        assert written["rule"]["label"] == "L"
        assert written["status"] == "skipped"


def test_a_definition_that_contains_itself_or_is_nested_very_deeply_does_not_stop_the_run() -> None:
    loop: list[object] = []
    loop.append(loop)  # what a YAML anchor can build
    mapping: dict[str, object] = {"label": "L"}
    mapping["self"] = mapping
    deep: object = "end"
    for _ in range(5000):
        deep = [deep]
    for definition in ({"label": "L", "value": loop}, mapping, {"label": "L", "value": deep}):
        [(_, props)] = writer.exclusion_rule_rows([rule_record(0, "skipped", definition, "malformed", "bad")])

        assert json.loads(props["ruleDefinition"])["rule"]["label"] == "L"


def test_the_rule_rows_use_their_own_prefix() -> None:
    assert all(key.startswith("rule:") for key in keys(writer.exclusion_rule_rows([rule_record(0), rule_record(1)])))


# ---------------------------------------------------------------- every kind, and repeated writes


def test_the_id_prefixes_are_the_known_ones() -> None:
    rows = writer.drilldown_rows([item("sp_a", "a-1")], cap=5) + writer.classification_rows(classification())

    assert all(key.startswith(("drill:", "cls:")) for key in keys(rows))


def test_the_other_row_kinds_keep_their_existing_ids() -> None:
    agg = writer.aggregate_rows(
        {("orphanRate", "asset-hierarchy", "sp_a", "fac", "div", "disc", "own", 1, None): [3, 2, 1, 0.0]}
    )
    excl = writer.exclusion_rows({("files", "user:file-extension", "sp_a", "fac", "div", "disc"): 2})

    assert keys(agg) == ["agg:orphanRate|sp_a|div|disc|own|1|None"]
    assert keys(excl) == ["excl:files|user:file-extension|sp_a|div|disc"]


def _aggregate_keys(*divisions: str) -> list[str]:
    agg = {
        ("orphanRate", "asset-hierarchy", "sp_a", "fac", div, "disc", "own", 1, None): [3, 2, 1, 0.0]
        for div in divisions
    }
    return keys(writer.aggregate_rows(agg))


def test_values_that_hold_the_separator_cannot_make_two_keys_read_the_same() -> None:
    first = writer.aggregate_rows({("m", "d", "sp_a", "f", "a|b", "c", "own", 1, None): [1, 1, 0, 0.0]})
    second = writer.aggregate_rows({("m", "d", "sp_a", "f", "a", "b|c", "own", 1, None): [1, 1, 0, 0.0]})

    assert keys(first) != keys(second)
    assert all(re.fullmatch(r"agg:[0-9a-f]{32}", key) for key in keys(first) + keys(second))


def test_a_long_value_gets_a_short_key() -> None:
    [key] = _aggregate_keys("x" * 400)
    excl = keys(writer.exclusion_rows({("files", "user:file-extension", "sp_a", "fac", "y" * 400, "disc"): 2}))

    assert re.fullmatch(r"agg:[0-9a-f]{32}", key)
    assert all(re.fullmatch(r"excl:[0-9a-f]{32}", k) for k in excl)


def test_the_same_long_or_separated_key_always_gets_the_same_digest() -> None:
    assert _aggregate_keys("a|b") == _aggregate_keys("a|b")
    assert _aggregate_keys("x" * 400) == _aggregate_keys("x" * 400)


def test_writing_the_same_run_twice_uses_the_same_external_ids() -> None:
    rows = writer.drilldown_rows([item("sp_a", "a-1"), item("sp_b", "a-1")], cap=500) + writer.classification_rows(
        classification()
    )
    cfg = build_config(None)
    ts = datetime(2026, 10, 13, 5, 34, 25, tzinfo=UTC)
    client = RecordingClient()

    writer.ingest(client, cfg, "relationshipContainer", "run-x", ts, rows)  # type: ignore[arg-type]
    first = client.external_ids()
    client.calls.clear()
    writer.ingest(client, cfg, "relationshipContainer", "run-x", ts, rows)  # type: ignore[arg-type]

    assert client.external_ids() == first
    assert len(set(first)) == len(first)
    assert all(i.startswith("run-x:") for i in first)


def test_a_new_run_gets_new_ids_for_the_same_logical_records() -> None:
    rows = writer.drilldown_rows([item("sp_a", "a-1")], cap=500)
    cfg = build_config(None)
    ts = datetime(2026, 10, 13, 5, 34, 25, tzinfo=UTC)
    first, second = RecordingClient(), RecordingClient()

    writer.ingest(first, cfg, "relationshipContainer", "run-1", ts, rows)  # type: ignore[arg-type]
    writer.ingest(second, cfg, "relationshipContainer", "run-2", ts, rows)  # type: ignore[arg-type]

    assert {i.split(":", 1)[1] for i in first.external_ids()} == {i.split(":", 1)[1] for i in second.external_ids()}
    assert not set(first.external_ids()) & set(second.external_ids())


def test_no_two_logical_records_share_an_id_whatever_order_they_arrive_in() -> None:
    entries = [item(space, entity) for space, entity in itertools.product(["sp_a", "sp_b", "sp_c"], ["x", "y", "a|b"])]

    for permutation in itertools.islice(itertools.permutations(entries), 20):
        ids = keys(writer.drilldown_rows(list(permutation), cap=500))
        assert len(ids) == len(set(ids)) == len(entries)
