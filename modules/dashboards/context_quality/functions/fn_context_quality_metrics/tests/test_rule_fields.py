"""What exclusion rules can see: the type of a view property as a rule field type, the fields rules name, and the
values read from an instance. Everything is built from the SDK's own data classes."""

from datetime import UTC, datetime

import pytest
from cognite.client.data_classes.data_modeling import (
    ContainerId,
    DirectRelation,
    DirectRelationReference,
    Edge,
    MappedProperty,
    Node,
    View,
    ViewId,
)
from cognite.client.data_classes.data_modeling.data_types import (
    Boolean,
    Date,
    Enum,
    EnumValue,
    Float32,
    Float64,
    Int32,
    Int64,
    Json,
    PropertyType,
    Text,
    Timestamp,
)
from cognite.client.data_classes.data_modeling.instances import Properties
from cognite.client.data_classes.data_modeling.views import MultiEdgeConnection, ViewProperty
from cq.exclusion_rules import FieldCatalog, parse_rules
from cq.rule_fields import extra_values, field_type, needed_fields, view_fields

VIEW = ViewId("cdf_cdm", "CogniteAsset", "v1")


def mapped(property_type: PropertyType) -> MappedProperty:
    return MappedProperty(ContainerId("cdf_cdm", "Container"), "prop", property_type, True, False, False)


def connection() -> MultiEdgeConnection:
    return MultiEdgeConnection(DirectRelationReference("s", "t"), ViewId("s", "V", "v1"), None, None, None, "outwards")


def a_view(properties: dict[str, ViewProperty]) -> View:
    return View("cdf_cdm", "CogniteAsset", "v1", properties, 0, 0, None, None, None, None, True, "node", True)


def rule(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "label": "r",
        "appliesTo": "assets",
        "field": "name",
        "operator": "contains",
        "value": "x",
    }
    base.update(overrides)
    return {key: value for key, value in base.items() if value is not None}


@pytest.mark.parametrize(
    ("property_type", "expected"),
    [
        (Text(), "text"),
        (Text(is_list=True), "textList"),
        (Int32(), "number"),
        (Int64(), "number"),
        (Float32(), "number"),
        (Float64(), "number"),
        (Int64(is_list=True), None),  # a list of numbers has no operator
        (Boolean(), "boolean"),
        (Boolean(is_list=True), None),
        (Timestamp(), "timestamp"),
        (Date(), "timestamp"),
        (DirectRelation(), "relation"),
        (DirectRelation(is_list=True), None),  # a list of relations is not compared
        (Json(), None),
        (Enum({"a": EnumValue()}), None),
    ],
)
def test_a_property_type_is_a_rule_field_type_or_it_is_not_offered(
    property_type: PropertyType, expected: str | None
) -> None:
    assert field_type(mapped(property_type)) == expected


def test_a_connection_is_not_a_field() -> None:
    assert field_type(connection()) is None


def test_the_fields_of_a_view_are_its_properties_that_a_rule_can_use() -> None:
    fields = view_fields(
        a_view(
            {
                "name": mapped(Text()),
                "tags": mapped(Text(is_list=True)),
                "assets": mapped(DirectRelation(is_list=True)),
                "parent": mapped(DirectRelation()),
                "children": connection(),
            }
        )
    )

    assert fields == {"name": "text", "tags": "textList", "parent": "relation"}


CATALOG: FieldCatalog = {
    "assets": {"name": "text", "description": "text", "tags": "textList"},
    "timeSeries": {"name": "text", "description": "text"},
    "files": {"name": "text"},
    "space_a:ModelA:v1/Pump": {"facilityCode": "text"},
}


def test_the_fields_rules_need_are_listed_per_kind_under_the_functions_own_names() -> None:
    parsed = parse_rules(
        [
            [
                rule(label="a", field="description"),
                rule(label="b", appliesTo="timeSeries", field="description"),
                rule(label="c", appliesTo="space_a:ModelA:v1/Pump", field="facilityCode", operator="equals"),
                rule(label="d", field="tags", operator="includes", value="x"),
            ]
        ],
        CATALOG,
    )

    assert needed_fields(parsed) == {
        "assets": frozenset({"description", "tags"}),
        "timeseries": frozenset({"description"}),  # `timeSeries` in a rule, `timeseries` in the function
        "space_a:ModelA:v1/Pump": frozenset({"facilityCode"}),  # a custom view keeps its name
    }


def test_the_same_field_in_two_rules_is_listed_once_and_skipped_rules_ask_for_nothing() -> None:
    parsed = parse_rules(
        [[rule(label="a", field="description"), rule(label="b", field="description"), rule(label="c", field="nope")]],
        CATALOG,
    )

    assert needed_fields(parsed) == {"assets": frozenset({"description"})}
    assert needed_fields(parse_rules([], CATALOG)) == {}


def test_the_ids_and_the_space_are_not_read_as_properties_but_the_times_are() -> None:
    parsed = parse_rules(
        [
            [
                rule(label="a", field="externalId", operator="startsWith"),
                rule(label="b", field="space", operator="equals"),
                rule(label="c", field="createdTime", operator="before", value="2024-01-01"),
            ]
        ],
        CATALOG,
    )

    # the row already has its id and space; the times are read from the instance
    assert needed_fields(parsed) == {"assets": frozenset({"createdTime"})}


def instance_properties() -> dict[str, object]:
    return {
        "name": "Pump 1",
        "tags": ["a", "b"],
        "parent": {"space": "plant", "externalId": "root"},
        "tier": 2,
        "isStep": False,
    }


def test_the_values_are_read_from_the_properties_and_a_relation_is_its_targets_external_id() -> None:
    created, updated = 1_700_000_000_000, 1_750_000_000_000
    asset = Node("plant", "a1", 1, updated, created, None, Properties({VIEW: instance_properties()}), None)
    names = frozenset({"name", "tags", "parent", "tier", "isStep", "description", "createdTime", "lastUpdatedTime"})

    values = extra_values(asset, instance_properties(), names)

    assert values == {
        "name": "Pump 1",
        "tags": ["a", "b"],
        "parent": "root",
        "tier": 2,
        "isStep": False,
        "description": None,  # not set on the instance: it is there as an empty value, so `isEmpty` can match it
        "createdTime": datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC),
        "lastUpdatedTime": datetime(2025, 6, 15, 15, 6, 40, tzinfo=UTC),
    }


def test_only_the_named_values_are_read() -> None:
    asset = Node("plant", "a1", 1, 0, 0, None, Properties({VIEW: instance_properties()}), None)

    assert extra_values(asset, instance_properties(), frozenset({"tier"})) == {"tier": 2}
    assert extra_values(asset, instance_properties(), frozenset()) == {}


def test_an_edge_has_its_times_too() -> None:
    link = Edge("plant", "l1", 1, ("s", "t"), 1_700_000_000_000, 1_700_000_000_000, ("s", "f"), ("s", "a"), None, None)

    assert extra_values(link, {"status": "Approved"}, frozenset({"status", "createdTime"})) == {
        "status": "Approved",
        "createdTime": datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC),
    }


def test_missing_instance_times_are_none_so_a_rule_can_still_match_on_is_empty() -> None:
    asset = Node("plant", "a1", 1, None, None, None, Properties({VIEW: instance_properties()}), None)

    assert extra_values(asset, instance_properties(), frozenset({"createdTime", "lastUpdatedTime"})) == {
        "createdTime": None,
        "lastUpdatedTime": None,
    }
