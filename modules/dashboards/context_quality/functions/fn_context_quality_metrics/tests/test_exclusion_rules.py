"""Exclusion rules: parsing, checking against the fields that exist, and matching one entity (spec 001, sections 4, 5.1
and 5.2). Nothing here touches CDF or a run: the field catalog is a plain mapping."""

import json
from datetime import UTC, datetime

import pytest
from cq.discovery import ENTITY_KEYS
from cq.exclusion_rules import (
    BUILT_IN_KINDS,
    MAX_RULES,
    MAX_RULES_BYTES,
    OPERATORS_BY_TYPE,
    AppliedRule,
    FieldCatalog,
    Operator,
    RulesTooLargeError,
    SkipCode,
    check_count,
    check_size,
    describe_fields,
    parse_rules,
    parse_timestamp,
)

PUMP_A = "space_a:ModelA:v1/Pump"
PUMP_B = "space_b:ModelB:v1/Pump"
CATALOG: FieldCatalog = {
    "assets": {
        "name": "text",
        "description": "text",
        "tags": "textList",
        "source": "relation",
        "tier": "number",
        "isStep": "boolean",
    },
    "equipment": {"name": "text", "description": "text"},
    "files": {"name": "text"},
    PUMP_A: {"facilityCode": "text", "name": "text"},
    PUMP_B: {"name": "text"},
}


def rule(**overrides: object) -> dict[str, object]:
    """A valid rule on assets, with some keys changed or removed (a value of `None` removes the key)."""
    base: dict[str, object] = {
        "label": "Test assets",
        "appliesTo": "assets",
        "field": "externalId",
        "operator": "startsWith",
        "value": "TEST_",
    }
    base.update(overrides)
    return {key: value for key, value in base.items() if value is not None}


def one(raw: dict[str, object]) -> AppliedRule:
    """The one rule that a source with just this rule gives."""
    parsed = parse_rules([[raw]], CATALOG)
    assert len(parsed.applied) == 1, parsed.skipped
    return parsed.applied[0]


def skip_codes(*sources: object) -> list[SkipCode]:
    return [skipped.code for skipped in parse_rules(sources, CATALOG).skipped]


# ---- reading the rules


def test_no_rules_whether_missing_or_null() -> None:
    for sources in ([], [None], [[]], [None, None]):
        parsed = parse_rules(sources, CATALOG)
        assert parsed.applied == ()
        assert parsed.skipped == ()
        assert parsed.count == 0


def test_a_source_that_is_not_a_list_is_an_error() -> None:
    with pytest.raises(ValueError, match="exclusionRules must be a list"):
        parse_rules([{"label": "x"}], CATALOG)


def test_a_valid_rule_is_applied_to_the_kind_it_names() -> None:
    applied = one(rule())
    assert applied.rule.label == "Test assets"
    assert list(applied.targets) == ["assets"]


def test_the_built_in_kinds_match_the_functions_own_entity_kinds() -> None:
    assert set(BUILT_IN_KINDS.values()) == set(ENTITY_KEYS)
    assert BUILT_IN_KINDS["timeSeries"] == "timeseries"
    assert BUILT_IN_KINDS["workOrders"] == "work_orders"


def test_system_fields_exist_on_every_target() -> None:
    for field in ("externalId", "space"):
        assert one(rule(field=field)).targets["assets"].field_type == "text"
    created = one(rule(field="createdTime", operator="before", value="2024-01-01"))
    assert created.targets["assets"].field_type == "timestamp"


def test_a_custom_view_is_named_by_its_short_name_or_in_full() -> None:
    assert list(one(rule(appliesTo=PUMP_A, field="facilityCode")).targets) == [PUMP_A]
    # `Pump` is in two models, but only one of them has the field: the rule applies there and not to the other
    assert list(one(rule(appliesTo="Pump", field="facilityCode")).targets) == [PUMP_A]
    both = one(rule(appliesTo="Pump", field="name"))
    assert set(both.targets) == {PUMP_A, PUMP_B}


# ---- rules that are skipped, and the run goes on with the rest


@pytest.mark.parametrize(
    ("raw", "code"),
    [
        (rule(field="descripton"), SkipCode.FIELD_NOT_FOUND),
        (rule(field="name", operator="before", value="2024-01-01"), SkipCode.OPERATOR_NOT_FOR_TYPE),
        (rule(field="tier", operator="startsWith", value="1"), SkipCode.OPERATOR_NOT_FOR_TYPE),
        (rule(field="source", operator="notEquals", value="x"), SkipCode.OPERATOR_NOT_FOR_TYPE),
        (rule(field="name", operator="in", value="not a list"), SkipCode.BAD_VALUE),
        (rule(field="name", operator="in", value=[]), SkipCode.BAD_VALUE),
        (rule(field="createdTime", operator="before", value="last week"), SkipCode.BAD_VALUE),
        (rule(field="tier", operator="greaterThan", value="three"), SkipCode.BAD_VALUE),
        (rule(field="tier", operator="greaterThan", value=True), SkipCode.BAD_VALUE),
        (rule(field="isStep", operator="equals", value="yes"), SkipCode.BAD_VALUE),
        (rule(value="   "), SkipCode.BAD_VALUE),
        (rule(value=None), SkipCode.BAD_VALUE),
        (rule(label=None), SkipCode.MALFORMED),
        (rule(label="  "), SkipCode.MALFORMED),
        (rule(appliesTo=None), SkipCode.MALFORMED),
        (rule(field=None), SkipCode.MALFORMED),
        (rule(operator=None), SkipCode.MALFORMED),
        (rule(operator="startswith"), SkipCode.MALFORMED),
        (rule(appliesTo="robots"), SkipCode.UNKNOWN_TARGET),
        (rule(appliesTo="Valve"), SkipCode.UNKNOWN_TARGET),
    ],
)
def test_a_rule_that_cannot_be_applied_is_skipped_with_its_reason(raw: dict[str, object], code: SkipCode) -> None:
    parsed = parse_rules([[raw]], CATALOG)
    assert parsed.applied == ()
    assert [skipped.code for skipped in parsed.skipped] == [code]
    assert parsed.skipped[0].reason


def test_an_entry_that_is_not_an_object_is_skipped() -> None:
    assert skip_codes(["just text", 7]) == [SkipCode.MALFORMED, SkipCode.MALFORMED]


def test_one_bad_rule_does_not_stop_the_others() -> None:
    parsed = parse_rules(
        [[rule(label="a"), rule(label="b", field="descripton"), rule(label="c", field="name")]], CATALOG
    )
    assert [applied.rule.label for applied in parsed.applied] == ["a", "c"]
    assert [skipped.label for skipped in parsed.skipped] == ["b"]


def test_a_repeated_label_is_skipped_within_a_source_and_between_two() -> None:
    assert skip_codes([rule(), rule()]) == [SkipCode.DUPLICATE_LABEL]
    deployment, file = [rule(label="Spare")], [rule(label="spare", field="name")]  # labels compare without case
    parsed = parse_rules([deployment, file], CATALOG)
    assert [applied.rule.label for applied in parsed.applied] == ["Spare"]
    assert [skipped.code for skipped in parsed.skipped] == [SkipCode.DUPLICATE_LABEL]


def test_the_deployments_rules_come_before_the_files() -> None:
    parsed = parse_rules([[rule(label="d1"), rule(label="d2")], [rule(label="f1")]], CATALOG)
    assert [applied.rule.label for applied in parsed.applied] == ["d1", "d2", "f1"]


def test_a_rule_keeps_the_name_of_the_source_it_came_from() -> None:
    parsed = parse_rules(
        [[rule(label="d1"), rule(label="d2", field="descripton")], [rule(label="f1"), rule(label="d1")]],
        CATALOG,
        origins=("deployment", "file"),
    )
    assert [(applied.rule.label, applied.source) for applied in parsed.applied] == [
        ("d1", "deployment"),
        ("f1", "file"),
    ]
    assert [(skipped.label, skipped.source) for skipped in parsed.skipped] == [("d2", "deployment"), ("d1", "file")]


def test_without_names_a_rule_has_no_source() -> None:
    assert one(rule()).source is None


def test_one_name_for_each_source_is_required() -> None:
    with pytest.raises(ValueError, match="origins"):
        parse_rules([[rule()], []], CATALOG, origins=("deployment",))


def test_the_available_fields_in_a_reason_are_capped() -> None:
    many = {f"field{n:02d}": "text" for n in range(40)}
    text = describe_fields(many)
    assert len([name for name in text.split(", ") if name != "..."]) <= 10
    assert text.endswith("...")
    assert len(text) <= 300
    assert describe_fields(["b", "a"]) == "a, b"
    reason = parse_rules([[rule(field="nope")]], {"assets": many}).skipped[0].reason
    assert "nope" in reason
    assert len(reason) < 450


# ---- matching one entity


def matches(raw: dict[str, object], value: object) -> bool:
    applied = one(raw)
    return applied.matches(next(iter(applied.targets)), value)


@pytest.mark.parametrize(
    ("operator", "operand", "value", "expected"),
    [
        ("equals", "pump 1", "  PUMP 1 ", True),
        ("equals", "pump 1", "pump 10", False),
        ("notEquals", "pump 1", "pump 10", True),
        ("notEquals", "PUMP 1", "pump 1", False),
        ("startsWith", "test_", "TEST_7", True),
        ("startsWith", "test_", "7_TEST", False),
        ("endsWith", "_old", "Valve_OLD", True),
        ("contains", "SPARE", "a spare part", True),
        ("contains", "spare", "a part", False),
        ("in", ["a", "B"], " b", True),
        ("in", ["a", "B"], "c", False),
    ],
)
def test_text_is_compared_without_case_and_without_surrounding_spaces(
    operator: str, operand: object, value: str, expected: bool
) -> None:
    assert matches(rule(field="name", operator=operator, value=operand), value) is expected


@pytest.mark.parametrize("empty", [None, "", "   ", "\t\n"])
def test_a_missing_or_empty_value_matches_only_is_empty(empty: object) -> None:
    assert matches(rule(field="name", operator="isEmpty", value=None), empty) is True
    assert matches(rule(field="name", operator="isNotEmpty", value=None), empty) is False
    for operator, operand in (("equals", "x"), ("notEquals", "x"), ("contains", "x"), ("in", ["x"])):
        assert matches(rule(field="name", operator=operator, value=operand), empty) is False


def test_exclude_everything_not_from_pi_takes_two_rules() -> None:
    not_pi = rule(label="not PI", field="name", operator="notEquals", value="PI")
    no_source = rule(label="no source", field="name", operator="isEmpty", value=None)
    parsed = parse_rules([[not_pi, no_source]], CATALOG)
    assert [parsed.first_match("assets", {"name": value}) is not None for value in ("PI", "SAP", None)] == [
        False,
        True,
        True,
    ]


def test_a_list_matches_when_one_element_does() -> None:
    includes = rule(field="tags", operator="includes", value="Decommissioned")
    assert matches(includes, ["a", " DECOMMISSIONED "]) is True
    assert matches(includes, ["a", "b"]) is False
    assert matches(includes, []) is False
    in_set = rule(field="tags", operator="in", value=["x", "y"])
    assert matches(in_set, ["a", "Y"]) is True
    assert matches(rule(field="tags", operator="isEmpty", value=None), []) is True
    assert matches(rule(field="tags", operator="isNotEmpty", value=None), ["a"]) is True


def test_numbers_and_booleans() -> None:
    assert matches(rule(field="tier", operator="greaterThan", value=2), 3) is True
    assert matches(rule(field="tier", operator="greaterThan", value=2), 2) is False
    assert matches(rule(field="tier", operator="lessThan", value=2.5), 2) is True
    assert matches(rule(field="tier", operator="equals", value=2), 2) is True
    assert matches(rule(field="tier", operator="notEquals", value=2), 3) is True
    assert matches(rule(field="tier", operator="in", value=[1, 2]), 2) is True
    assert matches(rule(field="tier", operator="equals", value=0), 0) is True  # zero is a value, not an empty one
    assert matches(rule(field="isStep", operator="equals", value=False), False) is True
    assert matches(rule(field="isStep", operator="equals", value=True), False) is False
    assert matches(rule(field="isStep", operator="isEmpty", value=None), None) is True
    assert matches(rule(field="isStep", operator="isEmpty", value=None), False) is False


def test_a_direct_relation_is_compared_by_the_targets_external_id() -> None:
    assert matches(rule(field="source", operator="equals", value="SAP_Test"), "sap_test") is True
    assert matches(rule(field="source", operator="in", value=["a", "sap_test"]), "SAP_TEST") is True
    assert matches(rule(field="source", operator="equals", value="x"), None) is False
    assert matches(rule(field="source", operator="isEmpty", value=None), None) is True


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2024-01-01", datetime(2024, 1, 1, tzinfo=UTC)),  # a date alone is the start of that day in UTC
        ("2024-01-01T10:30:00", datetime(2024, 1, 1, 10, 30, tzinfo=UTC)),  # no offset is read as UTC
        ("2024-01-01T10:30:00+02:00", datetime(2024, 1, 1, 8, 30, tzinfo=UTC)),  # an offset is honoured
        ("2024-01-01T10:30:00Z", datetime(2024, 1, 1, 10, 30, tzinfo=UTC)),
        ("last week", None),
        ("", None),
        (20240101, None),
    ],
)
def test_timestamps(text: object, expected: datetime | None) -> None:
    assert parse_timestamp(text) == expected


def test_before_and_after_compare_instants() -> None:
    before = rule(field="lastUpdatedTime", operator="before", value="2024-01-01")
    assert matches(before, "2023-12-31T23:59:59Z") is True
    assert matches(before, "2024-01-01") is False  # not before itself
    assert matches(before, datetime(2023, 6, 1, tzinfo=UTC)) is True
    assert matches(before, "2024-01-01T02:00:00+03:00") is True  # 2023-12-31T23:00Z
    assert matches(before, "garbage") is False
    after = rule(field="lastUpdatedTime", operator="after", value="2024-01-01T10:00:00+02:00")
    assert matches(after, "2024-01-01T08:00:01Z") is True
    assert matches(after, "2024-01-01T08:00:00Z") is False


def test_a_rule_only_matches_the_targets_it_applies_to() -> None:
    applied = one(rule(appliesTo="Pump", field="facilityCode", operator="equals", value="north"))
    assert applied.matches(PUMP_A, "NORTH") is True
    assert applied.matches(PUMP_B, "north") is False  # that view has no such field
    assert applied.matches("assets", "north") is False


def test_the_first_matching_rule_wins() -> None:
    first = rule(label="first", field="name", operator="contains", value="pump")
    second = rule(label="second", field="name", operator="startsWith", value="pump")
    other_kind = rule(label="files", appliesTo="files", field="name", operator="contains", value="pump")
    parsed = parse_rules([[first, second, other_kind]], CATALOG)
    hit = parsed.first_match("assets", {"name": "Pump 1"})
    assert hit is not None
    assert hit.rule.label == "first"
    files = parsed.first_match("files", {"name": "pump.pdf"})
    assert files is not None
    assert files.rule.label == "files"
    assert parsed.first_match("assets", {"name": "valve"}) is None
    assert parsed.first_match("assets", {}) is None
    assert parsed.first_match("equipment", {"name": "pump"}) is None  # no rule applies to equipment


def test_every_operator_is_covered_by_a_type() -> None:
    assert set().union(*OPERATORS_BY_TYPE.values()) == set(Operator)


# ---- the count and hash of the effective rules (the plan hands them to the shards)


def test_the_digest_changes_with_the_rules_and_with_their_order() -> None:
    a, b = rule(label="a"), rule(label="b", field="name")
    base = parse_rules([[a, b]], CATALOG)
    assert base.count == 2
    assert parse_rules([[a, b]], CATALOG).digest == base.digest
    assert parse_rules([[b, a]], CATALOG).digest != base.digest  # order matters: the first matching rule wins
    assert parse_rules([[a, rule(label="b", field="name", value="x")]], CATALOG).digest != base.digest
    assert parse_rules([[a]], CATALOG).digest != base.digest
    assert len(base.digest) == 12


def test_skipped_rules_do_not_change_the_digest() -> None:
    a = rule(label="a")
    assert parse_rules([[a, rule(label="bad", field="nope")]], CATALOG).digest == parse_rules([[a]], CATALOG).digest
    assert parse_rules([[rule(field="nope")]], CATALOG).count == 0


# ---- the cap on the total size of the rules


def test_the_cap_counts_all_sources_together() -> None:
    check_size([[rule()], None, []])
    big = [rule(label=f"rule {n}", operator="in", value=["x" * 100] * 50) for n in range(8)]
    size = len(json.dumps(big, separators=(",", ":")))
    assert size < MAX_RULES_BYTES < 3 * size
    check_size([big])  # alone it fits
    with pytest.raises(RulesTooLargeError, match="startsWith"):
        check_size([big, big, big])  # the total does not


# ---- inputs found by the independent review: they must be skipped or answered, never raise


def test_a_timestamp_out_of_the_supported_range_is_not_a_timestamp() -> None:
    assert parse_timestamp("0001-01-01T00:00:00+05:00") is None  # converting to UTC leaves the supported range
    assert parse_timestamp("9999-12-31T23:59:59-05:00") is None
    assert skip_codes([rule(field="createdTime", operator="before", value="0001-01-01T00:00:00+05:00")]) == [
        SkipCode.BAD_VALUE
    ]
    before = rule(field="lastUpdatedTime", operator="before", value="2024-01-01")
    assert matches(before, "9999-12-31T23:59:59-05:00") is False  # an entity's odd value does not stop the run


def test_a_number_too_large_for_a_float_is_a_bad_value() -> None:
    assert skip_codes([rule(field="tier", operator="equals", value=10**400)]) == [SkipCode.BAD_VALUE]
    assert skip_codes([rule(field="tier", operator="in", value=[1, 10**400])]) == [SkipCode.BAD_VALUE]


def test_a_skipped_rule_does_not_take_its_label_from_a_later_rule() -> None:
    parsed = parse_rules([[rule(label="a", field="descripton"), rule(label="a", field="name")]], CATALOG)
    assert [applied.rule.label for applied in parsed.applied] == ["a"]
    assert [skipped.code for skipped in parsed.skipped] == [SkipCode.FIELD_NOT_FOUND]
    twice = parse_rules([[rule(label="a"), rule(label="a", field="name")]], CATALOG)
    assert [skipped.code for skipped in twice.skipped] == [SkipCode.DUPLICATE_LABEL]
    assert "applies" in twice.skipped[0].reason  # the earlier rule applies, so "the first one wins" is true


def test_a_list_in_a_set_matches_like_one_in_a_list() -> None:
    includes = rule(field="tags", operator="includes", value="decommissioned")
    assert matches(includes, {"Decommissioned"}) is True
    assert matches(includes, frozenset({"other"})) is False


def test_the_character_cap_on_the_fields_listed_holds() -> None:
    long_names = {f"f{n}_" + "x" * 60: "text" for n in range(10)}  # ten names, but 630 characters
    text = describe_fields(long_names)
    assert len(text) <= 300
    assert len([name for name in text.split(", ") if name != "..."]) < 10
    assert len(describe_fields(["y" * 500])) <= 300  # one name alone can be too long


# ---- found by the second review: odd content must never make the checks raise


def test_measuring_the_size_never_raises_on_odd_content() -> None:
    odd_key = {(1, 2): 1}  # a key that is not text cannot be written as JSON
    date_key = {datetime(2024, 1, 1).date(): 1}  # a YAML date as a key
    for source in ([odd_key], [date_key]):
        check_size([source])  # small: no error of any kind
    huge = {"value": 10**5000}  # past the limit of converting an int to text, so its size cannot be measured
    with pytest.raises(RulesTooLargeError, match="cannot be measured"):
        check_size([[huge]])
    with pytest.raises(RulesTooLargeError):
        check_size([[{(1, 2): "x" * MAX_RULES_BYTES}]])


@pytest.mark.parametrize(
    "raw",
    [
        rule(field="name", operator="equals", value={"a": 1}),
        rule(field="name", operator="in", value=[True]),
        rule(field="name", operator="in", value=[["x"]]),
        rule(field="tier", operator="equals", value=[1]),
    ],
)
def test_a_value_of_the_wrong_shape_is_a_bad_value_not_a_malformed_rule(raw: dict[str, object]) -> None:
    parsed = parse_rules([[raw]], CATALOG)
    assert [skipped.code for skipped in parsed.skipped] == [SkipCode.BAD_VALUE]
    assert "value" in parsed.skipped[0].reason


def test_a_value_that_is_ignored_cannot_make_a_rule_malformed() -> None:
    assert one(rule(field="name", operator="isEmpty", value=[[1]])).rule.operator == Operator.IS_EMPTY


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_a_number_that_is_not_finite_is_a_bad_value(bad: float) -> None:
    assert skip_codes([rule(field="tier", operator="equals", value=bad)]) == [SkipCode.BAD_VALUE]
    assert skip_codes([rule(field="tier", operator="in", value=[1, bad])]) == [SkipCode.BAD_VALUE]


def test_the_cap_on_the_number_of_rules_counts_all_sources_together() -> None:
    few = [rule(label=f"rule {n}") for n in range(MAX_RULES // 2)]
    check_count([few, few])  # exactly the limit
    check_count([None, []])
    with pytest.raises(RulesTooLargeError, match=f"{MAX_RULES} rules"):
        check_count([few, few, [rule(label="one too many")]])


def test_a_label_over_the_stored_size_is_skipped_as_malformed() -> None:
    from cq.exclusion_rules import MAX_LABEL_LENGTH

    rule = {
        "label": "x" * (MAX_LABEL_LENGTH + 1),
        "appliesTo": "assets",
        "field": "name",
        "operator": "equals",
        "value": "a",
    }
    parsed = parse_rules([[rule]], {"assets": {"name": "text"}})

    assert [skipped.code.value for skipped in parsed.skipped] == ["malformed"]
