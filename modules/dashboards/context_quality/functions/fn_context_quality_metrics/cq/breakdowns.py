"""Breakdowns: the coverage of an extra link, split by the values of another property of the same view.

A breakdown is written under a model of the config file, next to its links:

    breakdowns:
      - link: TimeSeries.assets
        by: TimeSeries.plant          # text: one bucket per value (a reader shows the `top` biggest, the rest as "Other")
      - link: TimeSeries.assets
        by: TimeSeries.size           # a number: the ranges between the thresholds in `boundaries`
        boundaries: [10, 100]
      - link: TimeSeries.assets
        by: TimeSeries.created        # a datetime: the ranges between the dates in `boundaries`
        boundaries: ["2020-01-01", "2024-01-01"]

An instance with no value for the property is counted in "(not set)". Each bucket has the same three counts as the link.

A bucket has an identity, apart from its label: `v:<value>` for a text value, `r:<index>` for a range (the index in the
order of the boundaries) and `s:notset` for the instances without a value. A real value that reads "Other" or "(not set)"
is therefore a bucket of its own. This module counts every text value and never cuts at `top`: a facility can be counted
in several batches, and the biggest values of one batch need not be those of the whole facility. The reader combines the
batches by identity, then keeps the `top` biggest (the bucket rows of text carry it) and groups the rest as "Other".
"""

from collections import defaultdict
from collections.abc import Mapping
from datetime import UTC, datetime
from itertools import pairwise
from typing import Any, TypedDict

from cq.extra_links import ExtraLink, LinkExcluded, ViewNodes, is_set

NOT_SET = "(not set)"
DEFAULT_TOP = 20
MAX_TEXT_BUCKETS = 1000  # the distinct values one facility may have in one call: more would be a row each
TEXT_ID = "v:"
RANGE_ID = "r:"
NOT_SET_ID = "s:notset"

type BreakdownKey = tuple[str, str, str, str, str]  # model, view, link property, `by` property, facility space


class Bucket(TypedDict):
    id: str  # the identity: TEXT_ID + value, RANGE_ID + index, or NOT_SET_ID
    label: str
    counts: list[int]  # eligible, passing, issue
    top: int | None  # text buckets only: how many a reader keeps


class Breakdown(TypedDict):
    model: str
    view: str
    property: str  # the link
    by: str
    boundaries: list[Any] | None
    top: int


def _view_property(model: str, text: Any, what: str) -> tuple[str, str]:
    parts = text.split(".") if isinstance(text, str) else []
    if len(parts) != 2 or not all(part.strip() for part in parts):
        raise ValueError(f"A breakdown's {what} must be written View.property, not {text!r} (model {model})")
    return parts[0], parts[1]


def _instant(value: Any, name: str) -> datetime:
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str):
        try:
            moment = datetime.fromisoformat(value)
        except ValueError:
            raise ValueError(f"{name}: {value!r} is not a date or a time") from None
    else:
        raise ValueError(f"{name}: {value!r} is not a date or a time")
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _boundaries(model: str, raw: Any, where: str) -> list[Any] | None:
    if raw is None:
        return None
    if not isinstance(raw, list) or not raw:
        raise ValueError(f"The boundaries of {where} must be a non-empty list of numbers or dates ({model})")
    if all(_is_number(item) for item in raw):
        ordered = raw
    elif all(isinstance(item, str) for item in raw):
        ordered = [_instant(item, f"The boundaries of {where}") for item in raw]
    else:
        raise ValueError(f"The boundaries of {where} must be all numbers or all dates, not {raw!r} ({model})")
    if any(low >= high for low, high in pairwise(ordered)):
        raise ValueError(f"The boundaries of {where} must be in strictly ascending order, not {raw!r} ({model})")
    return raw


def parse_breakdowns(raw: Any) -> list[Breakdown]:
    """The `breakdowns` under the models of the payload's `extraLinks`. A malformed one fails the run."""
    found: list[Breakdown] = []
    seen: set[tuple[str, str, str, str]] = set()
    for entry in raw or []:
        if not isinstance(entry, dict) or not entry.get("breakdowns"):
            continue
        model = entry["model"]
        listed = entry["breakdowns"]
        if not isinstance(listed, list):
            raise ValueError(f"The breakdowns of {model} must be a list")
        links = set(entry.get("links") or [])
        for item in listed:
            if not isinstance(item, dict) or "link" not in item:
                raise ValueError(f"A breakdown of {model} needs a link, got {item!r}")
            if "by" not in item:
                raise ValueError(f"A breakdown of {model} needs `by`, the property to split by: {item!r}")
            view, prop = _view_property(model, item["link"], "link")
            by_view, by = _view_property(model, item["by"], "by")
            if item["link"] not in links:
                raise ValueError(f"{item['link']} is not one of the links of {model}, so it cannot be broken down")
            if by_view != view:
                raise ValueError(
                    f"A breakdown splits by a property of the same view as its link: {view}, not {by_view}"
                )
            if (model, view, prop, by) in seen:
                raise ValueError(f"{model} lists the breakdown of {view}.{prop} by {view}.{by} more than once")
            seen.add((model, view, prop, by))
            top = item.get("top", DEFAULT_TOP)
            if not isinstance(top, int) or isinstance(top, bool) or top < 1:
                raise ValueError(f"top of a breakdown must be a whole number of at least 1, not {top!r} ({model})")
            found.append(
                {
                    "model": model,
                    "view": view,
                    "property": prop,
                    "by": by,
                    "boundaries": _boundaries(model, item.get("boundaries"), f"{view}.{prop} by {by}"),
                    "top": top,
                }
            )
    return found


def breakdown_properties(specs: list[Breakdown]) -> dict[tuple[str, str], set[str]]:
    """(model, view) -> the properties the breakdowns split by, to be read with the view's instances."""
    wanted: dict[tuple[str, str], set[str]] = defaultdict(set)
    for spec in specs:
        wanted[(spec["model"], spec["view"])].add(spec["by"])
    return dict(wanted)


def breakdown_links(specs: list[Breakdown]) -> list[ExtraLink]:
    return [{"model": spec["model"], "view": spec["view"], "property": spec["property"]} for spec in specs]


def _range_labels(boundaries: list[Any]) -> list[str]:
    edges = [str(item) for item in boundaries]
    return [
        f"< {edges[0]}",
        *(f"{low} to < {high}" for low, high in pairwise(edges)),
        f"≥ {edges[-1]}",
    ]


def _bucket(spec: Breakdown, value: Any, labels: list[str]) -> tuple[str, str]:
    """The identity and the label of the bucket a value belongs to."""
    name = f"{spec['view']}.{spec['by']}"
    boundaries = spec["boundaries"]
    if boundaries is None:
        if not isinstance(value, str):
            raise ValueError(
                f"{name} has a value that is not text: {value!r}. Give boundaries to split a number or date"
            )
        return f"{TEXT_ID}{value}", value
    if _is_number(boundaries[0]):
        if not _is_number(value):
            raise ValueError(f"{name} has a value that is not a number: {value!r}")
        point, edges = value, boundaries
    else:
        point, edges = _instant(value, name), [_instant(item, name) for item in boundaries]
    index = sum(1 for edge in edges if point >= edge)
    return f"{RANGE_ID}{index:03d}", labels[index]


def _present(value: Any) -> bool:
    return value is not None and value != ""


def break_down(
    specs: list[Breakdown],
    nodes: ViewNodes,
    facility_spaces: Mapping[str, str],
    excluded: LinkExcluded | None = None,
) -> dict[BreakdownKey, list[Bucket]]:
    """-> {(model, view, link, by, facility space): the buckets}, ranges in the order of the boundaries, text biggest
    first, "(not set)" last.

    Counts like `extra_links.count_links`: the instances in the facilities, except those exclusion rules remove.
    """
    result: dict[BreakdownKey, list[Bucket]] = {}
    for spec in specs:
        removed = (excluded or {}).get((spec["model"], spec["view"]), {})
        labels = _range_labels(spec["boundaries"]) if spec["boundaries"] else []
        per_space: dict[str, dict[str, Bucket]] = defaultdict(dict)
        for space, external_id, props in nodes.get((spec["model"], spec["view"]), []):
            if space not in facility_spaces or (space, external_id) in removed:
                continue
            value = props.get(spec["by"])
            identity, label = _bucket(spec, value, labels) if _present(value) else (NOT_SET_ID, NOT_SET)
            bucket = per_space[space].setdefault(
                identity,
                {
                    "id": identity,
                    "label": label,
                    "counts": [0, 0, 0],
                    "top": spec["top"] if identity.startswith(TEXT_ID) else None,
                },
            )
            bucket["counts"][0] += 1
            bucket["counts"][1 if is_set(props.get(spec["property"])) else 2] += 1
        for space, buckets in per_space.items():
            if sum(1 for identity in buckets if identity.startswith(TEXT_ID)) > MAX_TEXT_BUCKETS:
                raise ValueError(
                    f"{spec['view']}.{spec['by']} has more than {MAX_TEXT_BUCKETS} distinct values in {space}. "
                    "Split by a property with fewer values, or give boundaries"
                )
            result[(spec["model"], spec["view"], spec["property"], spec["by"], space)] = sorted(
                buckets.values(), key=_order
            )
    return result


def _order(bucket: Bucket) -> tuple[bool, int, str]:
    """Ranges by index, text by size (biggest first), the instances without a value last."""
    text = bucket["id"].startswith(TEXT_ID)
    return (bucket["id"] == NOT_SET_ID, -bucket["counts"][0] if text else 0, bucket["id"])
