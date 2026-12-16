"""Breakdowns: a link's coverage split by the values of another property of the same view."""

from datetime import UTC, datetime
from typing import Any

import pytest
from cq import runner
from cq.breakdowns import Breakdown, break_down, parse_breakdowns
from cq.config import build_config
from cq.extra_links import ViewNodes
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

    assert break_down([spec], data, {"sp": "Site"}) == {
        (MODEL, "TimeSeries", "assets", "plant", "sp"): {
            "North": [2, 1, 1],
            "South": [1, 1, 0],
            "(not set)": [1, 1, 0],
        }
    }


def test_text_buckets_beyond_top_are_grouped_as_other_biggest_first() -> None:
    spec = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.plant", "top": 1}))[0]
    data = nodes(
        ("a", {"plant": "A", "assets": SET}),
        ("b", {"plant": "A", "assets": SET}),
        ("c", {"plant": "B", "assets": SET}),
        ("d", {"plant": "C", "assets": []}),
    )

    buckets = break_down([spec], data, {"sp": "Site"})[(MODEL, "TimeSeries", "assets", "plant", "sp")]

    assert buckets == {"A": [2, 2, 0], "Other": [2, 1, 1]}


def test_numbers_fall_in_the_ranges_between_the_thresholds() -> None:
    spec = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.size", "boundaries": [10, 100]}))[0]
    data = nodes(
        ("a", {"size": 3, "assets": SET}),
        ("b", {"size": 10, "assets": []}),
        ("c", {"size": 99.5, "assets": SET}),
        ("d", {"size": 100, "assets": SET}),
    )

    buckets = break_down([spec], data, {"sp": "Site"})[(MODEL, "TimeSeries", "assets", "size", "sp")]

    assert buckets == {"< 10": [1, 1, 0], "10 to < 100": [2, 1, 1], "≥ 100": [1, 1, 0]}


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

    assert buckets == {"< 2020-01-01": [1, 1, 0], "2020-01-01 to < 2024-01-01": [1, 0, 1], "≥ 2024-01-01": [1, 1, 0]}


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

    assert result == {(MODEL, "TimeSeries", "assets", "plant", "sp"): {"N": [1, 1, 0]}}


def test_a_value_that_is_not_a_number_fails_the_run_with_a_message_naming_it() -> None:
    spec = parse_breakdowns(entry({"link": "TimeSeries.assets", "by": "TimeSeries.size", "boundaries": [10]}))[0]

    with pytest.raises(ValueError, match="size"):
        break_down([spec], nodes(("a", {"size": "big", "assets": SET})), {"sp": "Site"})


def test_a_breakdown_is_written_as_one_row_per_bucket_in_the_order_of_the_buckets() -> None:
    counts = {(MODEL, "TimeSeries", "assets", "plant", "sp"): {"North": [2, 1, 1], "(not set)": [1, 1, 0]}}

    rows = breakdown_rows(counts, {"sp": "Site"})

    assert [props["entityLabel"] for _key, props in rows] == ["North", "(not set)"]
    _key, first = rows[0]
    assert first | {} == {
        "rowKind": "linkBreakdown",
        "metricId": "assets",
        "dimensionId": f"{MODEL}/TimeSeries",
        "subKey": "plant",
        "entityId": "000",
        "entityLabel": "North",
        "reportingUnitId": "sp",
        "facilityId": "Site",
        "eligibleCount": 2,
        "passingCount": 1,
        "issueCount": 1,
    }
    assert len({key for key, _props in rows}) == 2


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
