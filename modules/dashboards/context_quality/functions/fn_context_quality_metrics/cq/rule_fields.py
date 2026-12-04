"""What exclusion rules can see of an entity: which properties of a view a rule can use, which of them the rules of a
run need, and their values on an instance.

A rule can use a property of a view when it has a type that a rule can compare (`cq.exclusion_rules.FieldType`). A list
of numbers, a list of relations, JSON and the like have no operator, so they are not offered.
"""

from collections.abc import Mapping
from datetime import UTC, datetime

from cognite.client.data_classes.data_modeling import DirectRelation, Edge, MappedProperty, Node, View
from cognite.client.data_classes.data_modeling.data_types import (
    Boolean,
    Date,
    Float32,
    Float64,
    Int32,
    Int64,
    ListablePropertyType,
    Text,
    Timestamp,
)
from cognite.client.data_classes.data_modeling.views import ViewProperty

from cq.exclusion_rules import BUILT_IN_KINDS, FieldType, ParsedRules

# a loaded row has its id and its space already, so a rule on them needs nothing read
_ROW_FIELDS = frozenset({"externalId", "space"})


def field_type(prop: ViewProperty) -> FieldType | None:
    """The type of a view property as a rule field, or None when a rule cannot use it."""
    if not isinstance(prop, MappedProperty):
        return None  # an edge or a reverse relation
    kind = prop.type
    is_list = isinstance(kind, ListablePropertyType) and kind.is_list
    if isinstance(kind, Text):
        return "textList" if is_list else "text"
    if is_list:
        return None
    if isinstance(kind, Int32 | Int64 | Float32 | Float64):
        return "number"
    if isinstance(kind, Boolean):
        return "boolean"
    if isinstance(kind, Timestamp | Date):
        return "timestamp"
    if isinstance(kind, DirectRelation):
        return "relation"
    return None


def view_fields(view: View) -> dict[str, FieldType]:
    """The properties of a view that a rule can use, with their types."""
    fields: dict[str, FieldType] = {}
    for name, prop in view.properties.items():
        usable = field_type(prop)
        if usable is not None:
            fields[name] = usable
    return fields


def needed_fields(parsed: ParsedRules) -> dict[str, frozenset[str]]:
    """The properties to read for the rules that apply, by the kind or view they apply to.

    A kind is named as the function names it (`timeseries`, not the rule's `timeSeries`); a custom view keeps the name
    its rule gave it. The id and the space are not here: a loaded row has them.
    """
    names: dict[str, set[str]] = {}
    for applied in parsed.applied:
        if applied.rule.field in _ROW_FIELDS:
            continue
        for target in applied.targets:
            names.setdefault(BUILT_IN_KINDS.get(target, target), set()).add(applied.rule.field)
    return {target: frozenset(fields) for target, fields in names.items()}


def extra_values(instance: Node | Edge, props: Mapping[str, object], names: frozenset[str]) -> dict[str, object]:
    """The named values of an instance: the times from the instance, the rest from its properties. A property that is
    not set is there as None, so that a rule on `isEmpty` can match it."""
    values: dict[str, object] = {}
    for name in names:
        if name == "createdTime":
            milliseconds = instance.created_time
        elif name == "lastUpdatedTime":
            milliseconds = instance.last_updated_time
        else:
            values[name] = plain_value(props.get(name))
            continue
        values[name] = None if milliseconds is None else instant(milliseconds)
    return values


def instant(milliseconds: int) -> datetime:
    return datetime.fromtimestamp(milliseconds / 1000, tz=UTC)


def plain_value(value: object) -> object:
    """A direct relation as the external id of its target, as a rule compares it; any other value as it is."""
    if isinstance(value, Mapping) and "externalId" in value:
        return value["externalId"]
    return value
