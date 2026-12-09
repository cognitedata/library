"""Instance reads must pass the whole cap to the SDK and filter inclusively on the start time."""

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from cognite.client.data_classes import filters
from cognite.client.data_classes.data_modeling import ViewId
from config import VIEW_ID_MAPPING, DataTypeConfig, runtime
from data_retrieval import (
    FetchRequest,
    PaginationRequest,
    _build_created_time_filter,
    _paginate,
    fetch_instances_for_data_type,
    node_property,
)

_FILTER = filters.Equals(["node", "space"], "x")


def _client_with_rows(total: int) -> tuple[MagicMock, list[int | None]]:
    """Client whose ``instances.list`` has the pinned SDK 7 shape: no cursor kwarg, at most ``limit`` rows."""
    limits: list[int | None] = []

    def list_instances(
        instance_type: str = "node",
        include_typing: bool = False,
        sources: Any = None,
        space: str | None = None,
        limit: int | None = 25,
        sort: Any = None,
        filter: Any = None,
    ) -> list[int]:
        limits.append(limit)
        return list(range(min(limit if limit is not None else total, total)))

    client = MagicMock()
    client.data_modeling.instances.list.side_effect = list_instances
    return client, limits


def test_reads_past_one_page() -> None:
    # Arrange
    client, _ = _client_with_rows(2500)
    # Act
    rows, truncated, had_more = _paginate(client, PaginationRequest(None, _FILTER, max_instances=15_000))
    # Assert
    assert len(rows) == 2500
    assert not truncated
    assert not had_more


def test_cap_sets_truncation() -> None:
    # Arrange
    client, limits = _client_with_rows(1500)
    # Act
    rows, truncated, had_more = _paginate(client, PaginationRequest(None, _FILTER, max_instances=1000))
    # Assert
    assert len(rows) == 1000
    assert truncated
    assert had_more
    assert limits == [1001]


def test_exactly_at_cap_is_not_truncated() -> None:
    # Arrange
    client, _ = _client_with_rows(1000)
    # Act
    rows, truncated, had_more = _paginate(client, PaginationRequest(None, _FILTER, max_instances=1000))
    # Assert
    assert len(rows) == 1000
    assert not truncated
    assert not had_more


def test_start_is_inclusive() -> None:
    # Arrange
    # Act
    flt = _build_created_time_filter(datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 2, tzinfo=UTC))
    # Assert
    assert "gte" in str(flt.dump())


def test_fetch_passes_view_filter_space_and_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    view = ViewId("schema", "Asset", "v1")
    config = DataTypeConfig("assets", "Assets", view, "", [])
    client = MagicMock()
    client.data_modeling.instances.list.return_value = ["first", "second", "extra"]
    monkeypatch.setattr(runtime, "max_instances_per_datatype", 2)
    monkeypatch.setattr(runtime, "summary_space", "summaries")
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = datetime(2026, 1, 2, tzinfo=UTC)

    # Act
    rows, truncated, had_more = fetch_instances_for_data_type(
        client, FetchRequest("assets", config, start, end, "source")
    )

    # Assert
    assert rows == ["first", "second"]
    assert truncated and had_more
    arguments = client.data_modeling.instances.list.call_args.kwargs
    assert arguments["sources"] == view
    assert arguments["space"] == "source"
    assert arguments["limit"] == 3
    assert arguments["instance_type"] == "node"
    assert arguments["include_typing"] is True
    assert arguments["filter"].dump() == _build_created_time_filter(start, end).dump()


def test_node_property_returns_value_or_none(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    view = ViewId("schema", "Asset", "v1")
    monkeypatch.setitem(VIEW_ID_MAPPING, "assets", view)
    node = SimpleNamespace(properties={view: {"name": "Pump"}})

    # Act & Assert
    assert node_property(node, "assets", "name") == "Pump"
    assert node_property(node, "assets", "missing") is None
    assert node_property(node, "unknown", "name") is None
    assert node_property(SimpleNamespace(properties={}), "assets", "name") is None
