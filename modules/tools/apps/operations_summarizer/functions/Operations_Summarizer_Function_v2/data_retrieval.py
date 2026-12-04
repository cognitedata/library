"""
Data retrieval for Operations Summarizer v2.

Mirrors ``src/utils/summaryGenerationCore/fetchInstances.ts``:
- ``node.createdTime`` range filter for all data types
- Excludes instances in SUMMARY_SPACE
- Caps at MAX_INSTANCES_PER_DATATYPE per type
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from cognite.client import CogniteClient
from cognite.client.data_classes import filters
from cognite.client.data_classes.data_modeling import ViewId
from config import (
    DATA_TYPE_CONFIGS,
    VIEW_ID_MAPPING,
    DataTypeConfig,
    runtime,
)
from logging_utils import log


@dataclass(frozen=True)
class PaginationRequest:
    view_id: ViewId | None
    filter_obj: filters.Filter
    space: str | None = None
    max_instances: int | None = None


@dataclass(frozen=True)
class FetchRequest:
    data_type: str
    config: DataTypeConfig
    start_dt: datetime
    end_dt: datetime
    space: str | None = None


def _to_epoch_ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _exclude_summary_space_filter():
    return filters.Not(filters.Equals(property=["node", "space"], value=runtime.summary_space))


def _build_created_time_filter(start_dt: datetime, end_dt: datetime) -> filters.Filter:
    """Match fetchInstances.ts base filter exactly."""
    return filters.And(
        filters.Range(
            property=["node", "createdTime"],
            gte=_to_epoch_ms(start_dt),
            lt=_to_epoch_ms(end_dt),
        ),
        _exclude_summary_space_filter(),
    )


def node_property(node: Any, data_type: str, property_name: str) -> Any | None:
    """Extract a property value from a CDF node."""
    try:
        view_id = VIEW_ID_MAPPING.get(data_type)
        if view_id is None:
            cfg = DATA_TYPE_CONFIGS.get(data_type)
            view_id = cfg.view_id if cfg is not None else None
        if view_id is None:
            return None

        props = node.properties.get(view_id)
        if props is None:
            return None

        return props.get(property_name)
    except (AttributeError, KeyError, TypeError):
        return None


def _paginate(client: CogniteClient, request: PaginationRequest) -> tuple[list[Any], bool, bool]:
    """Read up to ``max_instances`` instances; ``instances.list`` pages internally up to ``limit``.

    One extra row is requested so a result larger than the cap proves more data exists in CDF.

    Returns (rows, truncated, had_more_in_cdf).
    """
    max_instances = request.max_instances
    if max_instances is None:
        max_instances = runtime.max_instances_per_datatype

    response = client.data_modeling.instances.list(
        instance_type="node",
        space=request.space,
        sources=request.view_id,
        filter=request.filter_obj,
        include_typing=True,
        limit=max_instances + 1,
    )
    rows = list(response) if response else []
    truncated = len(rows) > max_instances
    return rows[:max_instances], truncated, truncated


def fetch_instances_for_data_type(client: CogniteClient, request: FetchRequest) -> tuple[list[Any], bool, bool]:
    """Fetch instances for one data type using node.createdTime filter.

    Returns (rows, truncated, had_more_in_cdf).
    """
    view_id = request.config.view_id
    filter_obj = _build_created_time_filter(request.start_dt, request.end_dt)

    log("INFO", f"  FETCH {request.data_type} | time_path=node.createdTime")
    rows, truncated, had_more = _paginate(client, PaginationRequest(view_id, filter_obj, request.space))
    log("INFO", f"  -> {len(rows)} {request.data_type} nodes" + (" (truncated)" if truncated else ""))
    return rows, truncated, had_more
