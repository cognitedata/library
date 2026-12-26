"""Breakdowns: a link's coverage split by the values of another property of the same view."""

from datetime import UTC, datetime
from typing import Any

import pytest
from cognite.client.data_classes.data_modeling.data_types import Boolean, Date, Float64, Int64, Text, Timestamp
from cq import runner
from cq.breakdowns import Breakdown, Bucket, break_down, parse_breakdowns
from cq.config import build_config
from cq.extra_links import ViewNodes
from cq.reader import _check_boundaries
from cq.writer import breakdown_rows
from parity_dataset import build_dataset
from sample_rules import SAMPLE_RESOURCES
from test_runner import RecordingClient, canned_run, props, records

MODEL = "my_space:MyModel:v1"
CORE = "cdf_cdm:CogniteCore:v1"
SET = {"space": "ref", "externalId": "a1"}


def entry(*breakdowns: dict[str, Any]) -> list[dict[str, Any]]:
    return [{"model": MODEL, "links": ["TimeSeries.assets"], "breakdowns": list(breakdowns)}]


def nodes(*rows: tuple[str, dict[str, Any]]) -> ViewNodes:
    return {(MODEL, "TimeSeries"): [("sp", xid, props) for xid, props in rows]}


def counted(buckets: list[Bucket]) -> dict[str, list[int]]:
    """The buckets by identity, for a comparison."""
    return {bucket["id"]: bucket["counts"] for bucket in buckets}


def test_a_breakdown_names_the_link_and_the_property_to_split_by() -> None:
    raw = entry({"link": "TimeSeries.assets", "by": "TimeSeries.plant"})

    assert parse_breakdowns(raw) == [
        {"model": MODEL, "view": "TimeSeries", "property": "assets", "by": "plant", "boundaries": None, "top": 20}
    ]


def test_no_breakdowns_is_an_empty_list() -> None:
    assert parse_breakdowns([{"model": MODEL, "links": ["TimeSeries.assets"]}]) == []
    assert parse_breakdowns(None) == []


@pytest.mark.parametrize(
    ("bad", "message"),
    [
        ({"by": "TimeSeries.plant"}, "link"),
        ({"link": "TimeSeries.assets"}, "by"),
        ({"link": "TimeSeries.other", "by": "TimeSeries.plant"}, "not one of the links"),
        ({"link": "TimeSeries.assets", "by": "File.plant"}, "same view"),
        ({"link": "TimeSeries.assets", "by": "plant"}, "View.property"),
        ({"link": "TimeSeries.assets", "by": "TimeSeries.plant", "boundaries": []}, "boundaries"),
        ({"link": "TimeSeries.assets", "by": "TimeSeries.plant", "boundaries": [5, 1]}, "ascending"),
        ({"link": "TimeSeries.assets", "by": "TimeSeries.plant", "top": 0}, "top"),
    ],
)
def test_a_malformed_breakdown_is_rejected_with_a_message_that_names_the_problem(
    bad: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        parse_breakdowns(entry(bad))


def test_text_is_one_bucket_per_value_and_an_instance_without_a_value_is_not_set() -> None:
    spec: Breakdown = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.plant"}))[0]
    data = nodes(
        ("a", {"plant": "North", "assets": [SET]}),
        ("b", {"plant": "North", "assets": []}),
        ("c", {"plant": "South", "assets": SET}),
        ("d", {"assets": SET}),
    )

    buckets = break_down([spec], data, {"sp": "Site"})[(MODEL, "TimeSeries", "assets", "plant", "sp")]

    assert [(b["id"], b["label"], b["counts"], b["top"]) for b in buckets] == [
        ("v:North", "North", [2, 1, 1], 20),
        ("v:South", "South", [1, 1, 0], 20),
        ("s:notset", "(not set)", [1, 1, 0], None),
    ]


def test_text_is_never_cut_at_top_so_that_batches_of_a_facility_add_up_to_the_whole() -> None:
    """The biggest values of one batch need not be those of the facility: with top 1, A=5, B=4 in one batch and A=3,
    B=6 in the other make B=10 the biggest, which no batch alone shows."""
    spec = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.plant", "top": 1}))[0]
    first = [(f"a{i}", {"plant": "A", "assets": SET}) for i in range(5)] + [
        (f"b{i}", {"plant": "B", "assets": SET}) for i in range(4)
    ]
    second = [(f"c{i}", {"plant": "A", "assets": SET}) for i in range(3)] + [
        (f"d{i}", {"plant": "B", "assets": SET}) for i in range(6)
    ]
    key = (MODEL, "TimeSeries", "assets", "plant", "sp")

    whole = counted(break_down([spec], nodes(*first, *second), {"sp": "Site"})[key])
    parts = [counted(break_down([spec], nodes(*part), {"sp": "Site"})[key]) for part in (first, second)]
    summed = {i: [sum(p[i][n] for p in parts) for n in range(3)] for i in parts[0]}

    assert whole == {"v:A": [8, 8, 0], "v:B": [10, 10, 0]}
    assert summed == whole


def test_a_real_value_that_reads_other_or_not_set_is_a_bucket_of_its_own() -> None:
    spec = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.plant", "top": 1}))[0]
    data = nodes(
        ("a", {"plant": "Other", "assets": SET}),
        ("b", {"plant": "Other", "assets": SET}),
        ("c", {"plant": "B", "assets": SET}),
        ("d", {"plant": "(not set)", "assets": SET}),
        ("e", {"assets": SET}),
    )

    buckets = break_down([spec], data, {"sp": "Site"})[(MODEL, "TimeSeries", "assets", "plant", "sp")]

    assert counted(buckets) == {
        "v:Other": [2, 2, 0],
        "v:(not set)": [1, 1, 0],
        "v:B": [1, 1, 0],
        "s:notset": [1, 1, 0],
    }
    assert sum(b["counts"][0] for b in buckets) == 5


def test_the_same_link_and_property_cannot_be_broken_down_twice() -> None:
    twice = entry(
        {"link": "TimeSeries.assets", "by": "TimeSeries.size", "boundaries": [5]},
        {"link": "TimeSeries.assets", "by": "TimeSeries.size", "boundaries": [10]},
    )

    with pytest.raises(ValueError, match="more than once"):
        parse_breakdowns(twice)


def test_one_link_can_be_broken_down_by_different_properties() -> None:
    both = entry(
        {"link": "TimeSeries.assets", "by": "TimeSeries.plant"},
        {"link": "TimeSeries.assets", "by": "TimeSeries.size", "boundaries": [10]},
    )

    assert [spec["by"] for spec in parse_breakdowns(both)] == ["plant", "size"]


def test_a_facility_with_too_many_distinct_values_fails_the_run_naming_the_property(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("cq.breakdowns.MAX_TEXT_BUCKETS", 3)
    spec = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.plant"}))[0]
    data = nodes(*((f"n{i}", {"plant": f"P{i}", "assets": SET}) for i in range(4)))

    with pytest.raises(ValueError, match=r"TimeSeries\.plant"):
        break_down([spec], data, {"sp": "Site"})


@pytest.mark.parametrize(
    ("kind", "boundaries", "message"),
    [
        (Timestamp(), None, "give boundaries"),
        (Date(), [1, 2], "must be dates"),
        (Int64(), ["2020-01-01"], "must be numbers"),
        (Float64(), None, "give boundaries"),
        (Text(), [5], "remove its boundaries"),
        (Boolean(), None, "not text, a number or a date"),
    ],
)
def test_the_boundaries_must_fit_the_type_of_the_property(
    kind: Any, boundaries: list[Any] | None, message: str
) -> None:
    spec: Breakdown = {
        "model": MODEL,
        "view": "TimeSeries",
        "property": "assets",
        "by": "size",
        "boundaries": boundaries,
        "top": 20,
    }

    with pytest.raises(ValueError, match=message):
        _check_boundaries(spec, kind, "TimeSeries.size")


def test_boundaries_that_fit_the_property_pass() -> None:
    base: Breakdown = {
        "model": MODEL,
        "view": "TimeSeries",
        "property": "assets",
        "by": "x",
        "boundaries": None,
        "top": 20,
    }
    _check_boundaries(base, Text(), "TimeSeries.x")
    _check_boundaries({**base, "boundaries": [1, 2.5]}, Float64(), "TimeSeries.x")
    _check_boundaries({**base, "boundaries": ["2020-01-01"]}, Timestamp(), "TimeSeries.x")


def test_an_invalid_breakdown_never_reaches_the_core_read(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("the Core entities were read before the breakdowns were checked")

    def bad_view(*_args: Any, **_kwargs: Any) -> Any:
        raise ValueError("The property TimeSeries.plant to break down by does not exist")

    monkeypatch.setattr(runner, "compute_run", refuse)
    monkeypatch.setattr(runner, "validate_extra_links", bad_view)
    payload = {"extraLinks": entry({"link": "TimeSeries.assets", "by": "TimeSeries.plant"})}

    with pytest.raises(ValueError, match="does not exist"):
        runner.compute_metrics(RecordingClient(), build_config(SAMPLE_RESOURCES), payload)  # type: ignore[arg-type]


def test_numbers_fall_in_the_ranges_between_the_thresholds() -> None:
    spec = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.size", "boundaries": [10, 100]}))[0]
    data = nodes(
        ("a", {"size": 3, "assets": SET}),
        ("b", {"size": 10, "assets": []}),
        ("c", {"size": 99.5, "assets": SET}),
        ("d", {"size": 100, "assets": SET}),
    )

    buckets = break_down([spec], data, {"sp": "Site"})[(MODEL, "TimeSeries", "assets", "size", "sp")]

    assert [(b["id"], b["label"], b["counts"], b["top"]) for b in buckets] == [
        ("r:000", "< 10", [1, 1, 0], None),
        ("r:001", "10 to < 100", [2, 1, 1], None),
        ("r:002", "≥ 100", [1, 1, 0], None),
    ]


def test_datetimes_fall_in_the_ranges_between_the_dates() -> None:
    spec = parse_breakdowns(
        entry({"link": "TimeSeries.assets", "by": "TimeSeries.created", "boundaries": ["2020-01-01", "2024-01-01"]})
    )[0]
    data = nodes(
        ("a", {"created": "2019-06-01T00:00:00+00:00", "assets": SET}),
        ("b", {"created": datetime(2022, 3, 1, tzinfo=UTC), "assets": []}),
        ("c", {"created": "2025-01-01", "assets": SET}),
    )

    buckets = break_down([spec], data, {"sp": "Site"})[(MODEL, "TimeSeries", "assets", "created", "sp")]

    assert [(b["label"], b["counts"]) for b in buckets] == [
        ("< 2020-01-01", [1, 1, 0]),
        ("2020-01-01 to < 2024-01-01", [1, 0, 1]),
        ("≥ 2024-01-01", [1, 1, 0]),
    ]


def test_instances_outside_the_facilities_and_excluded_ones_are_not_counted() -> None:
    spec = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.plant"}))[0]
    data: ViewNodes = {
        (MODEL, "TimeSeries"): [
            ("sp", "a", {"plant": "N", "assets": [SET]}),
            ("sp", "gone", {"plant": "N", "assets": []}),
            ("elsewhere", "b", {"plant": "N", "assets": []}),
        ]
    }

    result = break_down([spec], data, {"sp": "Site"}, {(MODEL, "TimeSeries"): {("sp", "gone"): "rule"}})

    assert {key: counted(buckets) for key, buckets in result.items()} == {
        (MODEL, "TimeSeries", "assets", "plant", "sp"): {"v:N": [1, 1, 0]}
    }


def test_a_value_that_is_not_a_number_fails_the_run_with_a_message_naming_it() -> None:
    spec = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.size", "boundaries": [10]}))[0]

    with pytest.raises(ValueError, match="size"):
        break_down([spec], nodes(("a", {"size": "big", "assets": SET})), {"sp": "Site"})


def test_a_breakdown_is_written_as_one_row_per_bucket_with_the_identity_of_the_bucket() -> None:
    counts = {
        (MODEL, "TimeSeries", "assets", "plant", "sp"): [
            {"id": "v:North", "label": "North", "counts": [2, 1, 1], "top": 7},
            {"id": "v:Other", "label": "Other", "counts": [1, 1, 0], "top": 7},
            {"id": "s:notset", "label": "(not set)", "counts": [1, 1, 0], "top": None},
        ]
    }

    rows = breakdown_rows(counts, {"sp": "Site"})

    assert [props["entityLabel"] for _key, props in rows] == ["North", "Other", "(not set)"]
    _key, first = rows[0]
    assert first | {} == {
        "rowKind": "linkBreakdown",
        "metricId": "assets",
        "dimensionId": f"{MODEL}/TimeSeries",
        "subKey": "plant",
        "entityId": "v:North",
        "entityLabel": "North",
        "reportingUnitId": "sp",
        "facilityId": "Site",
        "eligibleCount": 2,
        "passingCount": 1,
        "issueCount": 1,
        "valueSum": 7,
    }
    assert [props["entityId"] for _key, props in rows] == ["v:North", "v:Other", "s:notset"]
    assert "valueSum" not in rows[2][1]
    assert len({key for key, _props in rows}) == 3


def test_a_run_writes_the_breakdown_rows_next_to_the_link_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    canned_run(monkeypatch)
    facility = next(iter(build_dataset()[0]["facility_spaces"]))
    asked: list[list[Breakdown]] = []

    def load(_client: Any, _links: list[Any], breakdowns: list[Breakdown]) -> ViewNodes:
        asked.append(breakdowns)
        return {
            (CORE, "CogniteTimeSeries"): [
                (facility, "a", {"description": "N", "assets": [SET]}),
                (facility, "b", {"description": "N", "assets": []}),
            ]
        }

    monkeypatch.setattr(runner, "load_extra_links", load)
    client = RecordingClient()
    payload = {
        "extraLinks": [
            {
                "model": CORE,
                "links": ["CogniteTimeSeries.assets"],
                "breakdowns": [{"link": "CogniteTimeSeries.assets", "by": "CogniteTimeSeries.description"}],
            }
        ]
    }

    runner.compute_metrics(client, build_config(SAMPLE_RESOURCES), payload)  # type: ignore[arg-type]

    assert [spec["by"] for spec in asked[0]] == ["description"]
    rows = [props(item) for item in records(client) if props(item)["rowKind"] == "linkBreakdown"]
    assert [(r["entityLabel"], r["eligibleCount"], r["passingCount"]) for r in rows] == [("N", 2, 1)]
