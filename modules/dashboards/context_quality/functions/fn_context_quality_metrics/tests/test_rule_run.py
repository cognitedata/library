"""Exclusion rules in a run (spec 001, sections 5.2 and 5.4): which rules a run has, what it writes about them, and what
`validate` says. The CDF reads are replaced by the parity dataset, as in the runner's other tests."""

import json
from typing import Any

import pytest
from cq import rule_run, runner
from cq.config import build_config
from cq.exclusion_rules import FieldCatalog, ParsedRules, RulesTooLargeError, parse_rules
from cq.metrics import compute
from cq.rule_run import effective_rules, rule_records, rule_summary, rule_warnings
from parity_dataset import build_dataset
from sample_rules import SAMPLE_RESOURCES

KINDS = ("assets", "equipment", "timeSeries", "files", "objects3d", "workOrders", "notifications", "annotations")
CATALOG: FieldCatalog = {kind: {"name": "text", "description": "text"} for kind in KINDS}
EQUIPMENT = {
    "label": "Old equipment",
    "appliesTo": "equipment",
    "field": "externalId",
    "operator": "startsWith",
    "value": "e-1",
}
TYPO = {"label": "Spare", "appliesTo": "files", "field": "descripton", "operator": "contains", "value": "spare"}
FILES = {"label": "Files", "appliesTo": "files", "field": "externalId", "operator": "startsWith", "value": "f-"}


class RecordingClient:
    def __init__(self) -> None:
        self.config = type("Config", (), {"project": "test-project"})()
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def post(self, url: str, json: dict[str, Any]) -> None:
        self.calls.append((url, json))


class Seen:
    """What `compute_run` was called with, and how many times the catalog was read."""

    def __init__(self) -> None:
        self.run_args: list[tuple[object, ...]] = []
        self.catalog_reads = 0


def canned_run(monkeypatch: pytest.MonkeyPatch) -> Seen:
    """The parity dataset instead of CDF, and a catalog of every kind with the fields `name` and `description`."""
    seen = Seen()

    def compute_run(_client: Any, cfg: Any, *args: object) -> tuple[Any, dict[str, Any]]:
        seen.run_args.append(args)
        rules = args[0] if args else None
        data, latest, now = build_dataset()
        return data, compute(data, cfg, latest, now=now, rules=rules)

    def core_catalog(_client: Any) -> FieldCatalog:
        seen.catalog_reads += 1
        return CATALOG

    monkeypatch.setattr(runner, "compute_run", compute_run)
    monkeypatch.setattr(rule_run, "core_catalog", core_catalog)
    return seen


def items_of(client: RecordingClient) -> list[dict[str, Any]]:
    return [item for _, body in client.calls for item in body["items"]]


def props(item: dict[str, Any]) -> dict[str, Any]:
    return item["sources"][0]["properties"]


def rows_of_kind(client: RecordingClient, kind: str) -> list[dict[str, Any]]:
    return [item for item in items_of(client) if props(item)["rowKind"] == kind]


def start(client: RecordingClient, overrides: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    """`compute_metrics` with the recording client."""
    return runner.compute_metrics(client, build_config(overrides), payload)  # type: ignore[arg-type]


def check(client: RecordingClient, overrides: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    """`validate` with the recording client."""
    return runner.validate(client, build_config(overrides), payload)  # type: ignore[arg-type]


def rules_of_run(overrides: dict[str, Any], payload: dict[str, Any]) -> ParsedRules | None:
    return effective_rules(RecordingClient(), build_config(overrides), payload)  # type: ignore[arg-type]


def run_with(
    monkeypatch: pytest.MonkeyPatch, config: list[object] | None, payload: list[object] | None
) -> RecordingClient:
    canned_run(monkeypatch)
    client = RecordingClient()
    overrides = {**SAMPLE_RESOURCES, **({"exclusionRules": config} if config is not None else {})}
    start(client, overrides, {} if payload is None else {"exclusionRules": payload})
    return client


# ---- which rules a run has


def test_a_run_with_no_rules_reads_nothing_for_them(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = canned_run(monkeypatch)

    for payload in ({}, {"exclusionRules": []}, {"exclusionRules": None}):
        assert rules_of_run({**SAMPLE_RESOURCES, "exclusionRules": []}, payload) is None
    assert rules_of_run(SAMPLE_RESOURCES, {}) is None  # the setting itself is missing
    assert seen.catalog_reads == 0


@pytest.mark.parametrize("empty_but_wrong", ["", 0, False, {}, "[]"])
def test_a_source_that_is_empty_but_not_a_list_is_still_an_error(
    monkeypatch: pytest.MonkeyPatch, empty_but_wrong: object
) -> None:
    canned_run(monkeypatch)

    with pytest.raises(ValueError, match="must be a list"):
        rules_of_run({**SAMPLE_RESOURCES, "exclusionRules": []}, {"exclusionRules": empty_but_wrong})


@pytest.mark.parametrize("reference", ["${workflow.input.exclusionRules}", "${anything.at.all}"])
def test_a_workflow_reference_that_was_not_filled_in_means_the_run_has_no_rules_from_a_file(
    monkeypatch: pytest.MonkeyPatch, reference: str
) -> None:
    # a run started without the key (an older dashboard, or a plain run in Fusion) may deliver the reference as text,
    # as it does for `scope`; the run then has the deployment's rules only, and must not fail
    seen = canned_run(monkeypatch)

    assert rules_of_run({**SAMPLE_RESOURCES, "exclusionRules": []}, {"exclusionRules": reference}) is None
    rules = rules_of_run({**SAMPLE_RESOURCES, "exclusionRules": [EQUIPMENT]}, {"exclusionRules": reference})

    assert rules is not None and [applied.rule.label for applied in rules.applied] == ["Old equipment"]
    assert seen.catalog_reads == 1  # only the second run had rules to check


def test_text_that_is_not_a_workflow_reference_is_still_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    canned_run(monkeypatch)

    with pytest.raises(ValueError, match="must be a list"):
        rules_of_run({**SAMPLE_RESOURCES, "exclusionRules": []}, {"exclusionRules": "workflow.input.exclusionRules"})


def test_the_deployments_rules_come_first_and_the_files_follow(monkeypatch: pytest.MonkeyPatch) -> None:
    canned_run(monkeypatch)

    rules = rules_of_run({**SAMPLE_RESOURCES, "exclusionRules": [EQUIPMENT]}, {"exclusionRules": [FILES]})

    assert rules is not None
    assert [applied.rule.label for applied in rules.applied] == ["Old equipment", "Files"]
    assert [applied.position for applied in rules.applied] == [0, 1]


def test_a_source_that_is_not_a_list_is_an_error_before_anything_is_written(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = canned_run(monkeypatch)
    client = RecordingClient()

    with pytest.raises(ValueError, match="must be a list"):
        start(client, SAMPLE_RESOURCES, {"exclusionRules": {"label": "x"}})

    assert client.calls == []
    assert seen.catalog_reads == 0  # the type is checked before anything is read


def test_rules_that_are_too_large_stop_the_run_before_anything_is_read_or_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = canned_run(monkeypatch)
    client = RecordingClient()
    big = [{**FILES, "label": f"r{n}", "operator": "in", "value": ["x" * 100] * 100} for n in range(12)]

    with pytest.raises(RulesTooLargeError, match="startsWith"):
        start(client, SAMPLE_RESOURCES, {"exclusionRules": big})

    assert client.calls == []
    assert seen.catalog_reads == 0 and seen.run_args == []


# ---- the records of the rules, by position


def test_every_rule_has_a_record_in_the_order_it_was_written_across_the_sources() -> None:
    parsed = parse_rules([[EQUIPMENT, TYPO], ["not a rule", FILES]], CATALOG)

    records = rule_records(parsed)

    assert [(r.position, r.status) for r in records] == [
        (0, "applied"),
        (1, "skipped"),
        (2, "skipped"),
        (3, "applied"),
    ]
    assert records[0].definition == EQUIPMENT
    assert records[1].definition == TYPO  # a skipped rule is recorded as it was written, typo and all
    assert (records[1].code, "descripton" in str(records[1].reason)) == ("field-not-found", True)
    assert records[2].definition == {"entry": "not a rule"}  # an entry that is not an object is kept too
    assert records[2].code == "malformed"


def test_an_applied_rule_is_recorded_as_it_was_written_too() -> None:
    written = {**EQUIPMENT, "label": " Old equipment ", "note": "from the steward"}

    [record] = rule_records(parse_rules([[written]], CATALOG))

    assert record.status == "applied"
    assert record.definition == written  # the padding of the label and the extra key are kept


def test_an_applied_rule_records_the_kind_it_is_for_and_a_skipped_one_none() -> None:
    records = rule_records(parse_rules([[EQUIPMENT, TYPO]], CATALOG))

    assert [(record.status, record.kind) for record in records] == [("applied", "equipment"), ("skipped", None)]


def test_a_skipped_rule_is_a_warning_with_its_reason() -> None:
    warnings = rule_warnings(parse_rules([[EQUIPMENT, TYPO, "x"]], CATALOG))

    assert [(w["code"], w["subject"]) for w in warnings] == [
        ("exclusion-rule-skipped", "Spare"),
        ("exclusion-rule-skipped", "rule 2"),  # a rule without a label is named by its position
    ]
    assert "descripton" in warnings[0]["reason"]
    assert warnings[0]["skipCode"] == "field-not-found"
    assert rule_warnings(parse_rules([[EQUIPMENT]], CATALOG)) == []


def test_a_padded_label_is_shown_and_counted_without_its_padding() -> None:
    padded = {**EQUIPMENT, "label": "  Old equipment  "}
    exclusions = {("equipment-asset", "rule:Old equipment", "sp_a", "alpha", None, None): 4}

    [entry] = rule_summary(parse_rules([[padded]], CATALOG), exclusions)

    assert (entry["label"], entry["excluded"]) == ("Old equipment", 4)


def test_a_rule_whose_label_is_only_spaces_is_named_by_its_position_in_the_warning() -> None:
    [warning] = rule_warnings(parse_rules([[{**EQUIPMENT, "label": "   "}]], CATALOG))

    assert warning["subject"] == "rule 0"


def test_the_summary_has_the_excluded_count_of_each_rule_that_applies() -> None:
    parsed = parse_rules([[EQUIPMENT, TYPO]], CATALOG)
    exclusions = {
        ("equipment-asset", "rule:Old equipment", "sp_a", "alpha", None, None): 1,
        ("equipment-asset", "rule:Old equipment", "sp_b", "beta", None, None): 2,
        ("files", "user:file-extension", "sp_a", "alpha", None, None): 5,  # not a rule
    }

    assert rule_summary(parsed, exclusions) == [
        {"position": 0, "label": "Old equipment", "status": "applied", "excluded": 3},
        {
            "position": 1,
            "label": "Spare",
            "status": "skipped",
            "code": "field-not-found",
            "reason": records_reason(parsed, 1),
            "excluded": None,
        },
    ]


def records_reason(parsed: ParsedRules, position: int) -> str | None:
    return next(r.reason for r in rule_records(parsed) if r.position == position)


# ---- compute_metrics


def test_a_run_writes_one_row_per_rule_and_the_rule_exclusions_and_a_warning_for_a_skipped_rule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = run_with(monkeypatch, [EQUIPMENT], [TYPO, FILES])

    rule_rows = rows_of_kind(client, "exclusionRule")
    assert [item["externalId"].split(":", 1)[1] for item in rule_rows] == ["rule:0000", "rule:0001", "rule:0002"]
    assert [json.loads(props(item)["ruleDefinition"])["status"] for item in rule_rows] == [
        "applied",
        "skipped",
        "applied",
    ]
    assert [props(item).get("exclusionCategory") for item in rule_rows] == [
        "rule:Old equipment",
        "rule:Spare",
        "rule:Files",
    ]
    categories = {props(item)["exclusionCategory"] for item in rows_of_kind(client, "exclusion")}
    assert {"rule:Old equipment", "rule:Files"} <= categories  # counted by the metrics
    complete = props(items_of(client)[-1])
    assert complete["status"] == "complete"
    warnings = json.loads(complete["warnings"])
    assert [w["subject"] for w in warnings if w["code"] == "exclusion-rule-skipped"] == ["Spare"]
    assert complete["rowsWritten"] == len(items_of(client)) - 2  # the complete marker counts the rule rows too


def test_the_rules_ask_the_run_for_the_fields_they_name(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = canned_run(monkeypatch)
    by_name = {**EQUIPMENT, "field": "name", "operator": "contains", "value": "E-"}

    start(RecordingClient(), {**SAMPLE_RESOURCES, "exclusionRules": [by_name]}, {})

    [(rules, fields)] = seen.run_args
    assert rules is not None and rules.count == 1
    assert fields == {"equipment": frozenset({"name"})}


def test_a_run_without_rules_is_the_run_it_was(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = canned_run(monkeypatch)
    plain = RecordingClient()
    start(plain, SAMPLE_RESOURCES, {})
    with_nothing = RecordingClient()
    start(with_nothing, {**SAMPLE_RESOURCES, "exclusionRules": []}, {"exclusionRules": None})

    assert seen.run_args == [(), ()]  # compute_run was called with nothing extra
    assert seen.catalog_reads == 0
    assert not rows_of_kind(plain, "exclusionRule")
    assert [item["externalId"].split(":", 1)[1] for item in items_of(plain)] == [
        item["externalId"].split(":", 1)[1] for item in items_of(with_nothing)
    ]  # the same rows, in the same order


def test_a_dry_run_writes_nothing_and_can_show_the_rule_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    canned_run(monkeypatch)
    client = RecordingClient()

    summary = start(
        client, {**SAMPLE_RESOURCES, "exclusionRules": [EQUIPMENT, TYPO]}, {"dry_run": True, "return_rows": True}
    )

    assert client.calls == []
    assert [row["key"] for row in summary["rows"] if row["key"].startswith("rule:")] == ["rule:0000", "rule:0001"]
    assert [w["code"] for w in summary["warnings"] if w["code"] == "exclusion-rule-skipped"] == [
        "exclusion-rule-skipped"
    ]


# ---- validate


def test_validate_returns_each_rule_with_its_status_and_count_and_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    canned_run(monkeypatch)
    client = RecordingClient()

    response = check(client, {**SAMPLE_RESOURCES, "exclusionRules": [EQUIPMENT, TYPO]}, {"exclusionRules": [FILES]})

    assert client.calls == []
    assert [(r["label"], r["status"], r["excluded"]) for r in response["rules"]] == [
        ("Old equipment", "applied", 1),
        ("Spare", "skipped", None),
        ("Files", "applied", 3),
    ]
    assert any(w["code"] == "exclusion-rule-skipped" for w in response["warnings"])


def test_validate_counts_the_entities_a_rule_excludes_not_its_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    canned_run(monkeypatch)
    deep = {"label": "Deep", "appliesTo": "assets", "field": "externalId", "operator": "startsWith", "value": "deep-"}

    response = check(RecordingClient(), {**SAMPLE_RESOURCES, "exclusionRules": [deep]}, {})

    # nine assets, each counted in three dimensions (27 exclusion rows): the count is of entities
    assert [(r["label"], r["excluded"]) for r in response["rules"]] == [("Deep", 9)]


def test_validate_without_rules_answers_as_it_did(monkeypatch: pytest.MonkeyPatch) -> None:
    canned_run(monkeypatch)

    response = check(RecordingClient(), SAMPLE_RESOURCES, {})

    assert set(response) == {"status", "action", "facilities", "metrics", "warnings"}


@pytest.mark.parametrize("applies_to", [["assets"], {"kind": "assets"}, None, 7])
def test_a_rule_whose_applies_to_is_not_text_is_skipped_and_the_run_goes_on(applies_to: object) -> None:
    bad = {**EQUIPMENT, "label": "Bad target", "appliesTo": applies_to}

    assert rule_run._names_other_than([[bad, EQUIPMENT]], CATALOG) is False
    parsed = parse_rules([[bad, EQUIPMENT]], CATALOG)

    assert [skipped.code.value for skipped in parsed.skipped] == ["malformed"]
    assert [applied.rule.label for applied in parsed.applied] == [EQUIPMENT["label"]]
