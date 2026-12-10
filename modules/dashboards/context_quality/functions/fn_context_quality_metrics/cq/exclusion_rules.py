"""Exclusion rules: reading them, checking them against the fields that exist, and matching one entity.

A rule removes entities from the measurement: `{label, appliesTo, field, operator, value}` (spec 001). This module only
decides what each rule means. It reads no CDF data and changes no run: the fields that exist come in as a catalog, and
the entity's value comes in as an argument.

A rule that cannot be applied is skipped, with a code and a reason, and the others go on. Only a source that is not a
list at all is an error.

Text is compared without case and without surrounding spaces. A missing or empty value matches only `isEmpty`.
"""

import hashlib
import json
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
)

type FieldType = Literal["text", "textList", "number", "boolean", "timestamp", "relation"]
# kind or view -> its fields and their types. A kind is a name of BUILT_IN_KINDS;
# a custom view is View as the config file names it, written space:model:version/View here.
# The system fields are not listed: every entry has them.
type FieldCatalog = Mapping[str, Mapping[str, FieldType]]
type Operand = str | float | bool | datetime | frozenset[str] | frozenset[float] | None

# What a rule's `appliesTo` calls a kind of entity, and the function's own name for it (cq.discovery.ENTITY_KEYS).
BUILT_IN_KINDS: Mapping[str, str] = {
    "assets": "assets",
    "equipment": "equipment",
    "timeSeries": "timeseries",
    "files": "files",
    "objects3d": "objects3d",
    "workOrders": "work_orders",
    "notifications": "notifications",
    "annotations": "annotations",
}
SYSTEM_FIELDS: Mapping[str, FieldType] = {
    "externalId": "text",
    "space": "text",
    "createdTime": "timestamp",
    "lastUpdatedTime": "timestamp",
}

# The total size of all the rules of a run. They travel in the workflow input and the plan's task, which are limited.
MAX_RULES_BYTES = 100_000
# Each rule is one row in the stream, applied or skipped, and one read of the rows of a run
# returns at most 1000 of them. More rules than this could not be read back by a piece of the run.
MAX_RULES = 900
# A reason lists the fields that exist, so a misspelling is easy to fix. The warnings of a run are limited to 4000
# characters, so the list is capped.
MAX_FIELDS_LISTED = 10
MAX_FIELDS_CHARACTERS = 300
DIGEST_LENGTH = 12


class Operator(StrEnum):
    EQUALS = "equals"
    NOT_EQUALS = "notEquals"
    STARTS_WITH = "startsWith"
    ENDS_WITH = "endsWith"
    CONTAINS = "contains"  # text: a substring
    INCLUDES = "includes"  # a list: one element equals the value
    IN = "in"
    GREATER_THAN = "greaterThan"
    LESS_THAN = "lessThan"
    BEFORE = "before"
    AFTER = "after"
    IS_EMPTY = "isEmpty"
    IS_NOT_EMPTY = "isNotEmpty"


_EMPTINESS = frozenset({Operator.IS_EMPTY, Operator.IS_NOT_EMPTY})
OPERATORS_BY_TYPE: Mapping[FieldType, frozenset[Operator]] = {
    "text": frozenset(
        {
            Operator.EQUALS,
            Operator.NOT_EQUALS,
            Operator.STARTS_WITH,
            Operator.ENDS_WITH,
            Operator.CONTAINS,
            Operator.IN,
        }
    )
    | _EMPTINESS,
    "textList": frozenset({Operator.INCLUDES, Operator.IN}) | _EMPTINESS,
    "number": frozenset({Operator.EQUALS, Operator.NOT_EQUALS, Operator.GREATER_THAN, Operator.LESS_THAN, Operator.IN})
    | _EMPTINESS,
    "boolean": frozenset({Operator.EQUALS}) | _EMPTINESS,
    "timestamp": frozenset({Operator.BEFORE, Operator.AFTER}) | _EMPTINESS,
    # a direct relation is compared by the external ID of its target
    "relation": frozenset({Operator.EQUALS, Operator.IN}) | _EMPTINESS,
}


class SkipCode(StrEnum):
    MALFORMED = "malformed"  # a missing key, an unknown operator, an entry that is not an object
    UNKNOWN_TARGET = "unknown-target"  # `appliesTo` names no kind or view
    FIELD_NOT_FOUND = "field-not-found"  # the field exists in none of the views the rule applies to
    OPERATOR_NOT_FOR_TYPE = "operator-not-for-type"
    BAD_VALUE = "bad-value"  # missing, empty, or of the wrong shape for the operator
    DUPLICATE_LABEL = "duplicate-label"


class RulesTooLargeError(ValueError):
    """The rules of a run, all sources together, are over the cap."""


type _Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, strict=True)]


# A label is stored as the `rule:<label>` exclusion category of every row the rule excludes, and a stored text has a size limit.
MAX_LABEL_LENGTH = 200
type _Label = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=MAX_LABEL_LENGTH, strict=True)
]


class ExclusionRule(BaseModel):
    """A rule as written. Whether it can be applied is decided against the catalog (`parse_rules`)."""

    model_config = ConfigDict(frozen=True, populate_by_name=True)

    label: _Label
    applies_to: _Text = Field(alias="appliesTo")
    field: _Text
    operator: Operator
    value: object = None  # what it may be depends on the operator and the field: see `_operand`


@dataclass(frozen=True)
class SkippedRule:
    label: str | None
    code: SkipCode
    reason: str
    position: int = 0  # the rule's place among all the rules of the run, in order
    entry: object = None  # the rule as it was written
    source: str | None = None  # the name of the source the rule came from, when the sources were named


@dataclass(frozen=True)
class TargetMatcher:
    """What a rule means for one kind or view: the type of its field, the operator and the operand to compare with."""

    field_type: FieldType
    operator: Operator
    operand: Operand


@dataclass(frozen=True)
class AppliedRule:
    rule: ExclusionRule
    targets: Mapping[str, TargetMatcher]  # only the kinds and views that have the field, and that the operator suits
    position: int = 0  # the rule's place among all the rules of the run, in order
    entry: object = None  # the rule as it was written
    source: str | None = None  # the name of the source the rule came from, when the sources were named

    def matches(self, target: str, value: object) -> bool:
        """Whether an entity of this kind or view, whose field has this value, matches the rule."""
        matcher = self.targets.get(target)
        return matcher is not None and _matches(matcher, value)


@dataclass(frozen=True)
class ParsedRules:
    applied: tuple[AppliedRule, ...]
    skipped: tuple[SkippedRule, ...]

    @property
    def count(self) -> int:
        return len(self.applied)

    @property
    def digest(self) -> str:
        """A short hash of the rules that apply. It depends on their **order** (the first matching rule wins), and on
        nothing else: not on the skipped rules, and not on the catalog."""
        text = json.dumps(
            [applied.rule.model_dump(by_alias=True, mode="json") for applied in self.applied],
            separators=(",", ":"),
            sort_keys=True,
        )
        return hashlib.sha256(text.encode()).hexdigest()[:DIGEST_LENGTH]

    def first_match(self, target: str, fields: Mapping[str, object]) -> AppliedRule | None:
        """The first rule, in order, that an entity matches. `fields` holds the entity's values by field name."""
        for applied in self.applied:
            if target in applied.targets and applied.matches(target, fields.get(applied.rule.field)):
                return applied
        return None


def check_lists(sources: Sequence[object]) -> None:
    """Raise `ValueError` when a source is neither a list nor None. Nothing is read or changed."""
    for source in sources:
        _entries(source)


def parse_rules(
    sources: Sequence[object],
    catalog: FieldCatalog,
    same: Mapping[str, str] | None = None,
    origins: Sequence[str] = (),
) -> ParsedRules:
    """Read the rules of every source, in order (the deployment's first, then the file's), and check them.

    Args:
        sources: Each is the raw `exclusionRules` of one source: a list of rules, or None when it has none.
        catalog: The kinds and views that exist, with their fields.
        same: The views of the config file that are a kind's own Core view, by the kind's name. A rule for one is a
            rule for the other, because they are the same nodes.
        origins: A name for each source, in the same order ("deployment", "file"). Each rule keeps the name of its
            source. Empty when the sources are not named; otherwise there must be one for each source.

    Returns:
        The rules that apply, in order, and the ones that were skipped, each with its reason.

    Raises:
        ValueError: A source is neither a list nor None, or `origins` does not name each source.
    """
    if origins and len(origins) != len(sources):
        raise ValueError(f"origins must name each of the {len(sources)} sources, not {len(origins)}")
    applied: list[AppliedRule] = []
    skipped: list[SkippedRule] = []
    labels: set[str] = set()
    entries = [
        (origins[index] if origins else None, entry)
        for index, source in enumerate(sources)
        for entry in _entries(source)
    ]
    for position, (origin, entry) in enumerate(entries):
        result = _read(entry, catalog, labels, same or {})
        if isinstance(result, SkippedRule):
            skipped.append(replace(result, position=position, entry=entry, source=origin))
        else:
            applied.append(replace(result, position=position, entry=entry, source=origin))
    return ParsedRules(tuple(applied), tuple(skipped))


def check_size(sources: Sequence[object]) -> None:
    """Raise `RulesTooLargeError` when the rules of all the sources together are over `MAX_RULES_BYTES`, or hold a
    value whose size cannot be measured. Any other content is measured and does not raise."""
    total = 0
    for source in sources:
        if source is None:
            continue
        size = _size(source)
        if size is None:
            raise RulesTooLargeError(
                "The exclusion rules hold a value that cannot be measured, "
                "so they cannot be checked against the limit "
                f"of {MAX_RULES_BYTES} bytes. Use plain text, numbers and lists."
            )
        total += size
    if total > MAX_RULES_BYTES:
        raise RulesTooLargeError(
            f"The exclusion rules take {total} bytes, and at most {MAX_RULES_BYTES} are allowed. "
            "Use startsWith or contains rules in place of long lists of values."
        )


def _size(source: object) -> int | None:
    """The size of a source as JSON, or its `repr` when it cannot be written as JSON (a key that is not text); None
    when even that fails (an int with thousands of digits)."""
    try:
        return len(json.dumps(source, separators=(",", ":"), default=str))
    except (TypeError, ValueError, OverflowError):
        pass
    try:
        return len(repr(source))
    except (ValueError, OverflowError):
        return None


def check_count(sources: Sequence[object]) -> None:
    """Raise `RulesTooLargeError` when the rules of all the sources together are more than `MAX_RULES`."""
    total = sum(len(source) for source in sources if isinstance(source, list))
    if total > MAX_RULES:
        raise RulesTooLargeError(
            f"At most {MAX_RULES} rules are allowed in a run, and there are {total}. Use fewer, broader rules."
        )


def describe_fields(names: Iterable[str]) -> str:
    """The field names for a reason, sorted and capped in number and in length (see the two constants above)."""
    ordered = sorted(set(names))
    shown = ordered[:MAX_FIELDS_LISTED]
    while True:
        text = ", ".join(shown) + (", ..." if len(shown) < len(ordered) else "")
        if len(text) <= MAX_FIELDS_CHARACTERS:
            return text
        if len(shown) <= 1:  # one name alone is too long
            return text[: MAX_FIELDS_CHARACTERS - 3] + "..."
        shown = shown[:-1]


def parse_timestamp(value: object) -> datetime | None:
    """A date or date-time as an instant, or None. A date alone is the start of that day in UTC, a date-time without an
    offset is UTC, and an offset is honoured."""
    try:
        if isinstance(value, datetime):
            moment = value
        elif isinstance(value, str):
            moment = datetime.fromisoformat(value.strip())
        else:
            return None
        return (moment if moment.tzinfo else moment.replace(tzinfo=UTC)).astimezone(UTC)
    except (ValueError, OverflowError):  # not a date, or an instant that cannot be written in UTC
        return None


# ---- reading one rule


class _BadValueError(ValueError):
    """The value of a rule does not suit its operator and field type."""


def _entries(source: object) -> Sequence[object]:
    if source is None:
        return ()
    if not isinstance(source, list):
        raise ValueError(f"exclusionRules must be a list of rules, not {type(source).__name__}")
    return source


def _read(entry: object, catalog: FieldCatalog, labels: set[str], same: Mapping[str, str]) -> AppliedRule | SkippedRule:
    """One rule, read and checked: the rule with what it means for each kind or view, or why it is skipped.

    `labels` holds the labels already used, case-folded; a label read here is added to it.
    """
    if not isinstance(entry, dict):
        return SkippedRule(None, SkipCode.MALFORMED, f"a rule must be an object, not {type(entry).__name__}")
    try:
        rule = ExclusionRule.model_validate(entry)
    except ValidationError as error:
        label = entry.get("label")
        first = error.errors()[0]
        place = ".".join(str(part) for part in first["loc"])
        return SkippedRule(label if isinstance(label, str) else None, SkipCode.MALFORMED, f"{place}: {first['msg']}")
    if rule.label.casefold() in labels:
        return SkippedRule(rule.label, SkipCode.DUPLICATE_LABEL, "the label is used by an earlier rule that applies")

    targets = _targets(rule.applies_to, catalog)
    if targets:
        targets = _with_same_nodes(targets, catalog, same)
    if not targets:
        known = describe_fields(catalog)
        return SkippedRule(
            rule.label, SkipCode.UNKNOWN_TARGET, f"appliesTo {rule.applies_to!r} is not a kind or view. Known: {known}"
        )
    types = {target: _fields(catalog, target).get(rule.field) for target in targets}
    present = {target: field_type for target, field_type in types.items() if field_type is not None}
    if not present:
        available = describe_fields(name for target in targets for name in _fields(catalog, target))
        where = ", ".join(sorted(targets))
        return SkippedRule(
            rule.label, SkipCode.FIELD_NOT_FOUND, f"field {rule.field!r} not found in {where}. Fields: {available}"
        )
    suited = {
        target: field_type for target, field_type in present.items() if rule.operator in OPERATORS_BY_TYPE[field_type]
    }
    if not suited:
        kinds = ", ".join(sorted(set(present.values())))
        return SkippedRule(
            rule.label, SkipCode.OPERATOR_NOT_FOR_TYPE, f"{rule.operator} does not suit {rule.field!r}, a {kinds} field"
        )
    try:
        matchers = {
            target: TargetMatcher(field_type, rule.operator, _operand(field_type, rule.operator, rule.value))
            for target, field_type in suited.items()
        }
    except _BadValueError as error:
        return SkippedRule(rule.label, SkipCode.BAD_VALUE, str(error))
    labels.add(rule.label.casefold())  # only a rule that applies takes its label, so a skipped one blocks no other
    return AppliedRule(rule, matchers)


def _targets(applies_to: str, catalog: FieldCatalog) -> list[str]:
    """The kinds and views a rule applies to: a kind, a view in full, or a view by its short name."""
    if applies_to in catalog:
        return [applies_to]
    if "/" in applies_to:
        return []
    return [name for name in catalog if "/" in name and name.rsplit("/", 1)[1] == applies_to]


def _with_same_nodes(targets: list[str], catalog: FieldCatalog, same: Mapping[str, str]) -> list[str]:
    """The targets, and every other target that holds the same nodes: a kind and the views of the
    file that are its Core view. An exclusion is about the nodes, so it applies wherever they are counted."""
    kinds = {same[target] for target in targets if target in same} | {
        target for target in targets if target in same.values()
    }
    also = [kind for kind in kinds if kind in catalog] + [
        key for key, kind in same.items() if kind in kinds and key in catalog
    ]
    return list(dict.fromkeys([*targets, *also]))


def _fields(catalog: FieldCatalog, target: str) -> Mapping[str, FieldType]:
    return {**SYSTEM_FIELDS, **catalog[target]}  # a property of the view with a system name is the view's own


def _operand(field_type: FieldType, operator: Operator, value: object) -> Operand:
    """The value of a rule as the thing to compare with, for one field type. Raises `_BadValueError`."""
    if operator in _EMPTINESS:
        return None
    if value is None:
        raise _BadValueError(f"{operator} needs a value")
    if operator is Operator.IN:
        if not isinstance(value, list) or not value:
            raise _BadValueError("in needs a non-empty list of values")
        items = [_scalar(field_type, item) for item in value]
        if field_type == "number":
            return frozenset(item for item in items if isinstance(item, float))
        return frozenset(item for item in items if isinstance(item, str))
    return _scalar(field_type, value)


def _scalar(field_type: FieldType, value: object) -> str | float | bool | datetime:
    if field_type in ("text", "textList", "relation"):
        if not isinstance(value, str) or not _normalise(value):
            raise _BadValueError("the value must be a text that is not empty")
        return _normalise(value)
    if field_type == "number":
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise _BadValueError("the value must be a number")
        try:
            number = float(value)
        except OverflowError:
            raise _BadValueError("the value is too large for a number") from None
        if not math.isfinite(number):
            raise _BadValueError("the value must be a finite number")
        return number
    if field_type == "boolean":
        if not isinstance(value, bool):
            raise _BadValueError("the value must be true or false")
        return value
    moment = parse_timestamp(value) if isinstance(value, str) else None
    if moment is None:
        raise _BadValueError("the value must be an ISO 8601 date or date-time")
    return moment


# ---- matching one entity


def _normalise(text: str) -> str:
    return text.strip().casefold()


def _is_empty(value: object) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, list | tuple | set | frozenset):
        return all(_is_empty(item) for item in value)
    return False


def _matches(matcher: TargetMatcher, value: object) -> bool:
    operator, operand = matcher.operator, matcher.operand
    if operator is Operator.IS_EMPTY:
        return _is_empty(value)
    if operator is Operator.IS_NOT_EMPTY:
        return not _is_empty(value)
    if _is_empty(value):
        return False  # a missing value matches only isEmpty, even for notEquals
    match matcher.field_type:
        case "text" | "relation":
            return isinstance(value, str) and _text_matches(operator, operand, _normalise(value))
        case "textList":
            items = (
                [_normalise(item) for item in value if isinstance(item, str)]
                if isinstance(value, list | tuple | set | frozenset)
                else []
            )
            return any(
                _text_matches(Operator.EQUALS if operator is Operator.INCLUDES else operator, operand, item)
                for item in items
            )
        case "number":
            return (
                not isinstance(value, bool)
                and isinstance(value, int | float)
                and _number_matches(operator, operand, value)
            )
        case "boolean":
            return isinstance(value, bool) and operator is Operator.EQUALS and value is operand
        case "timestamp":
            moment = parse_timestamp(value)
            return moment is not None and isinstance(operand, datetime) and _time_matches(operator, operand, moment)
    return False


def _text_matches(operator: Operator, operand: Operand, text: str) -> bool:
    if operator is Operator.IN:
        return isinstance(operand, frozenset) and text in operand
    if not isinstance(operand, str):
        return False
    match operator:
        case Operator.EQUALS:
            return text == operand
        case Operator.NOT_EQUALS:
            return text != operand
        case Operator.STARTS_WITH:
            return text.startswith(operand)
        case Operator.ENDS_WITH:
            return text.endswith(operand)
        case Operator.CONTAINS:
            return operand in text
    return False


def _number_matches(operator: Operator, operand: Operand, number: float) -> bool:
    if operator is Operator.IN:
        return isinstance(operand, frozenset) and number in operand
    if not isinstance(operand, float):
        return False
    match operator:
        case Operator.EQUALS:
            return number == operand
        case Operator.NOT_EQUALS:
            return number != operand
        case Operator.GREATER_THAN:
            return number > operand
        case Operator.LESS_THAN:
            return number < operand
    return False


def _time_matches(operator: Operator, operand: datetime, moment: datetime) -> bool:
    if operator is Operator.BEFORE:
        return moment < operand
    return operator is Operator.AFTER and moment > operand
