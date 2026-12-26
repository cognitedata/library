"""Reads the source views from the data model into plain dicts."""

import re
import time
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any

from cognite.client import CogniteClient
from cognite.client.data_classes.aggregations import Count
from cognite.client.data_classes.data_modeling import DirectRelation, Edge, MappedProperty, Node, ViewId
from cognite.client.data_classes.data_modeling import filters as f
from cognite.client.data_classes.data_modeling.data_types import Date, Float32, Float64, Int32, Int64, Text, Timestamp
from cognite.client.data_classes.data_modeling.instances import InstanceSort
from cognite.client.data_classes.filters import Filter
from cognite.client.exceptions import CogniteAPIError

from cq.batching import CHARSET, CountLeaves, Leaf, SampleId, counter, leaf_filter, split_leaves
from cq.breakdowns import Breakdown, breakdown_properties
from cq.discovery import ENTITY_KEYS, count_entities_by_space, discover_facility_spaces
from cq.exclusion_rules import BUILT_IN_KINDS, FieldType
from cq.extra_links import ExtraLink, ViewNodes
from cq.resilience import limited, note, retrying, slice_label, time_left, working_on
from cq.rule_fields import extra_values, instant, view_fields
from cq.types import (
    LoadedData,
    Ref,
    RunConfig,
)

CDM, IDM = "cdf_cdm", "cdf_idm"


def _view(space: str, xid: str) -> ViewId:
    return ViewId(space, xid, "v1")


RETRIEVE_CHUNK = 500
RETRIEVE_MIN_CHUNK = 25
# The SDK asks for 1000 instances in every request and cannot be told otherwise. When even listing the ids of a slice
# times out, they are asked for in requests of these sizes, one size after the other, until one is light enough.
PAGE_SIZES = (500, 250, 100)
# A size is only started when this many seconds of the call are left: its first request alone can take that long to time
# out
PAGE_STEP_SECONDS = 60.0

# A view whose instances are only reduced (see `Keep`) is read this many instances per request. Each page is reduced
# before the next is asked for, so what a call holds at once is a page, however many instances the view has.
LINK_PAGE = 500

# What to keep of an instance: (space, external id, its properties in the view, its created and last updated times in
# milliseconds, None when the service did not say) -> the value to keep. Used where only a few of an instance's
# properties are needed, so that the rest is never held: a configured view can be wide.
type Keep = Callable[[str, str, Mapping[str, Any], tuple[int | None, int | None]], Any]


def _list_slice(
    client: CogniteClient,
    instance_type: str,
    view: ViewId,
    spaces: list[str] | None,
    part: Filter | dict[str, Any] | None,
    in_index_order: bool | None = None,
    keep: Keep | None = None,
) -> list[Any]:
    """The instances of a view that match one slice filter, or what `keep` makes of each when it is given.

    A read with no filter is sorted by the whole order of the service's (space, externalId) index, which lets it page
    with cursors from that index instead of scanning. A slice of a batch is not sorted: with the filter on external
    ids and the view's data, the service answered a sorted read of 100 instances with a timeout after 13 seconds and
    the same read unsorted in under one. `in_index_order` says it either way: a slice that the service times out on
    unsorted is read once sorted, in case the service answers that one, before it is cut finer or read by id."""
    if in_index_order is None:
        in_index_order = part is None
    if keep is not None:
        return _list_slice_reduced(client, instance_type, view, spaces, part, in_index_order, keep)
    order = [InstanceSort([instance_type, "space"]), InstanceSort([instance_type, "externalId"])]
    return list(
        client.data_modeling.instances.list(
            instance_type=instance_type,
            sources=view,
            space=spaces,
            filter=part,
            sort=order if in_index_order else None,
            limit=-1,
        )
    )


def _list_slice_reduced(
    client: CogniteClient,
    instance_type: str,
    view: ViewId,
    spaces: list[str] | None,
    part: Filter | dict[str, Any] | None,
    in_index_order: bool,
    keep: Keep,
) -> list[Any]:
    """`_list_slice` for a read that keeps only part of each instance: `LINK_PAGE` instances at a time from the list
    endpoint, each reduced by `keep` as it arrives and then dropped. The SDK's `list` holds every instance in full
    before it returns, and its page iterator is neither retried nor held to the read slots, so this makes the request
    itself, as `_id_pairs_in_pages` does."""
    flt = Filter.load(part) if isinstance(part, dict) else part
    if spaces is not None:
        in_spaces = f.SpaceFilter(spaces, instance_type)
        flt = in_spaces if flt is None else in_spaces & flt
    request: dict[str, Any] = {
        "instanceType": instance_type,
        "includeTyping": False,
        "sources": [
            {"source": {"type": "view", "space": view.space, "externalId": view.external_id, "version": view.version}}
        ],
        "limit": LINK_PAGE,
    }
    if flt is not None:
        request["filter"] = flt.dump(camel_case_property=False)
    if in_index_order:
        request["sort"] = [
            InstanceSort([instance_type, "space"]).dump(),
            InstanceSort([instance_type, "externalId"]).dump(),
        ]
    post = retrying(limited(client.post))
    url = f"/api/v1/projects/{client.config.project}/models/instances/list"
    key = f"{view.external_id}/{view.version}"
    kept: list[Any] = []
    cursor: str | None = None
    while True:
        response = post(url, json={**request, "cursor": cursor} if cursor else request).json()
        for item in response["items"]:
            props = item.get("properties", {}).get(view.space, {}).get(key)
            if props is not None:
                times = (item.get("createdTime"), item.get("lastUpdatedTime"))
                kept.append(keep(item["space"], item["externalId"], props, times))
        cursor = response.get("nextCursor")
        if not cursor:
            return kept


def _id_pairs_in_pages(
    client: CogniteClient, instance_type: str, spaces: list[str] | None, part: Filter | dict[str, Any] | None, page: int
) -> list[tuple[str, str]]:
    """The (space, external id) of every instance that matches a slice, asked for `page` at a time, following the
    cursor of each response to the next page until the service gives none. It is the request the SDK sends for
    `instances.list(limit=-1)`, with a limit of our own: the SDK's is always 1000."""
    flt = Filter.load(part) if isinstance(part, dict) else part
    if spaces is not None:
        flt = f.SpaceFilter(spaces, instance_type) & flt
    request: dict[str, Any] = {
        "instanceType": instance_type,
        "includeTyping": False,
        "sort": [InstanceSort([instance_type, "space"]).dump(), InstanceSort([instance_type, "externalId"]).dump()],
        "filter": flt.dump(camel_case_property=False),
        "limit": page,
    }
    post = retrying(client.post)
    url = f"/api/v1/projects/{client.config.project}/models/instances/list"
    pairs: list[tuple[str, str]] = []
    cursor: str | None = None
    while True:
        response = post(url, json={**request, "cursor": cursor} if cursor else request).json()
        pairs.extend((item["space"], item["externalId"]) for item in response["items"])
        cursor = response.get("nextCursor")
        if not cursor:
            return pairs


def _id_pairs(
    client: CogniteClient, instance_type: str, spaces: list[str] | None, part: Filter | dict[str, Any] | None
) -> list[tuple[str, str]]:
    """The (space, external id) of every instance that matches a slice. A request that times out is made again with a
    smaller page (`PAGE_SIZES`); each size starts the listing over, so no instance is listed twice or left out. A size
    is not started when the call has too little time left (cq.resilience): the last timeout is raised instead."""
    try:
        ids = client.data_modeling.instances.list(
            instance_type=instance_type,
            space=spaces,
            filter=part,
            sort=[InstanceSort([instance_type, "space"]), InstanceSort([instance_type, "externalId"])],
            limit=-1,
        )
        return [(item.space, item.external_id) for item in ids]
    except CogniteAPIError as error:
        if error.code != 408:
            raise
        timeout = error
    for page in PAGE_SIZES:
        if time_left() < PAGE_STEP_SECONDS:
            raise timeout
        note(f"ids in pages of {page}")
        try:
            return _id_pairs_in_pages(client, instance_type, spaces, part, page)
        except CogniteAPIError as error:
            if error.code != 408:
                raise
            timeout = error
    raise timeout


# Slices of a batch, and chunks of ids, are read on this many threads. The requests themselves are held to the call's
# `READ_SLOTS` (cq.resilience), so the threads do not add up to more reads at once than the project allows.
READ_THREADS = 4


# A slice the service times out on is cut finer, by the next characters of its external ids, into slices of about this
# many instances, and those are read together: listing the ids of one big slice page after page is what ran past the
# call's time, and smaller slices are listed side by side.
SLICE_CUT_TARGET = 5000
SLICE_CUT_SECONDS = 45.0


def _prefix_of(part: Filter | dict[str, Any] | None) -> str | None:
    """The text a slice filter is the prefix of, or None for any other filter."""
    body = part.dump() if hasattr(part, "dump") else part
    prefix = body.get("prefix") if isinstance(body, dict) else None
    return prefix["value"] if isinstance(prefix, dict) and isinstance(prefix.get("value"), str) else None


def _cut_slice(client: CogniteClient, instance_type: str, view: ViewId, space: str, text: str) -> list[Leaf]:
    """The slices a big prefix slice is cut into (cq.batching), or none when it is small or cannot be cut. The service
    counts the slices; it does not read them."""
    count_leaves, sample_id = leaf_tools(client, view, space, edge=instance_type == "edge")
    try:
        total = count_leaves([("prefix", text)])[0]
        if total <= SLICE_CUT_TARGET:
            return []
        deadline = time.monotonic() + SLICE_CUT_SECONDS
        return [
            leaf
            for leaf, _ in split_leaves(total, SLICE_CUT_TARGET, count_leaves, sample_id, deadline, ("prefix", text))
        ]
    except CogniteAPIError:
        return []


def _in_parallel[T, R](work: Callable[[T], R], items: list[T]) -> list[R]:
    """`work` of each item, in the order of the items."""
    if len(items) <= 1:
        return [work(item) for item in items]
    with ThreadPoolExecutor(max_workers=READ_THREADS) as pool:
        return list(pool.map(work, items))


def _list_slice_by_id(
    client: CogniteClient,
    instance_type: str,
    view: ViewId,
    spaces: list[str] | None,
    part: Filter | dict[str, Any] | None,
    keep: Keep | None = None,
) -> list[Any]:
    """The same instances, found another way: list only the ids that match the slice (no "has data" filter, which makes
    the service scan the view's whole container), then read the properties of those ids in chunks. An instance that has
    no data in the view comes back without its properties, and the callers skip it."""
    pairs = _id_pairs(client, instance_type, spaces, part)
    chunks = [pairs[start : start + RETRIEVE_CHUNK] for start in range(0, len(pairs), RETRIEVE_CHUNK)]
    return [
        instance
        for found in _in_parallel(lambda chunk: _retrieve(client, instance_type, view, chunk, keep), chunks)
        for instance in found
    ]


def _retrieve(
    client: CogniteClient,
    instance_type: str,
    view: ViewId,
    pairs: list[tuple[str, str]],
    keep: Keep | None = None,
) -> list[Any]:
    """The properties of some instances in a view, or what `keep` makes of them. A chunk that times out is read again
    as two halves, down to `RETRIEVE_MIN_CHUNK`, because a smaller read is lighter on a busy project."""
    try:
        if instance_type == "edge":
            return list(client.data_modeling.instances.retrieve(edges=pairs, sources=view).edges)
        nodes = client.data_modeling.instances.retrieve(nodes=pairs, sources=view).nodes
        if keep is None:
            return list(nodes)
        return [
            keep(node.space, node.external_id, props, (node.created_time, node.last_updated_time))
            for node in nodes
            if node.properties and (props := node.properties.get(view))
        ]
    except CogniteAPIError as error:
        if error.code != 408 or len(pairs) <= RETRIEVE_MIN_CHUNK:
            raise
        note("properties read in halves")
        half = len(pairs) // 2
        return _retrieve(client, instance_type, view, pairs[:half], keep) + _retrieve(
            client, instance_type, view, pairs[half:], keep
        )


def _read_slice(
    client: CogniteClient,
    instance_type: str,
    view: ViewId,
    spaces: list[str] | None,
    part: Filter | dict[str, Any] | None,
    keep: Keep | None = None,
) -> list[Any]:
    """One slice of a view's instances (reduced by `keep`, when given). If the service times out on it (the "has data" filter makes it scan the whole
    container), a slice is read by id (`_list_slice_by_id`), and a read with no filter, which has no slice to list by
    id,
    is cut into one slice per first character of the external id (the same cut as `cq.batching`, which covers every
    instance exactly once) and each of those is read the same way."""
    with working_on(slice_label(part)):
        try:
            return _list_slice(client, instance_type, view, spaces, part, keep=keep)
        except CogniteAPIError as error:
            if error.code != 408:
                raise
            if part is not None:
                try:
                    found = _list_slice(client, instance_type, view, spaces, part, in_index_order=True, keep=keep)
                    note("slice read sorted")
                    return found
                except CogniteAPIError as sorted_error:
                    if sorted_error.code != 408:
                        raise
                text = _prefix_of(part)
                finer = (
                    _cut_slice(client, instance_type, view, spaces[0], text)
                    if text and spaces and len(spaces) == 1
                    else []
                )
                if len(finer) > 1:
                    note("slice cut finer")
                    edge = instance_type == "edge"
                    return [
                        instance
                        for found in _in_parallel(
                            lambda leaf: _read_slice(
                                client, instance_type, view, spaces, leaf_filter(leaf, edge), keep
                            ),
                            finer,
                        )
                        for instance in found
                    ]
                note("read by id")
                return _list_slice_by_id(client, instance_type, view, spaces, part, keep)
            note("cut by first character")
    by_first_character: list[Leaf] = [("prefix", char) for char in CHARSET] + [("rest", "")]
    found: list[Any] = []
    for leaf in by_first_character:
        found.extend(_read_slice(client, instance_type, view, spaces, leaf_filter(leaf, instance_type == "edge"), keep))
    return found


def _list_instances(
    client: CogniteClient,
    instance_type: str,
    view: ViewId,
    spaces: list[str] | None,
    flt: Filter | None,
    keep: Keep | None = None,
) -> list[Any]:
    """Every instance of a view that matches `flt` (or what `keep` makes of each). A batch's filter is an OR of slices of external ids; the service
    cannot page through an OR efficiently and times out on a big space, so each slice is read on its own. The slices do
    not overlap, so nothing is read twice. A slice that times out is read as `_read_slice` says."""
    body = flt.dump() if flt is not None else None
    parts: list[Any] = body["or"] if body is not None and "or" in body else [flt]
    return [
        instance
        for found in _in_parallel(lambda part: _read_slice(client, instance_type, view, spaces, part, keep), parts)
        for instance in found
    ]


def _nodes(
    client: CogniteClient, space: str, xid: str, spaces: list[str] | None = None, flt: Filter | None = None
) -> list[tuple[Node, dict[str, Any]]]:
    """Nodes of one view. spaces=None reads every space, which is how discovery finds the data. `flt` narrows them."""
    v = _view(space, xid)
    out: list[tuple[Node, dict[str, Any]]] = []
    for n in _list_instances(client, "node", v, spaces, flt):
        props = n.properties.get(v)
        if props is not None:
            out.append((n, props))
    return out


_MISSING_VIEW = re.compile(r"views? do(?:es)? not exist", re.IGNORECASE)


def _optional_nodes(
    client: CogniteClient,
    space: str,
    xid: str,
    unavailable: list[str],
    spaces: list[str] | None = None,
    flt: Filter | None = None,
) -> list[tuple[Node, dict[str, Any]]]:
    """Nodes of a view the project may not have. Only "the view does not exist" counts as unavailable.

    Any other failure (permissions, server errors, a malformed request) is raised, so a run never reports an optional
    source as absent when it simply could not be read.
    """
    try:
        return _nodes(client, space, xid, spaces, flt)
    except CogniteAPIError as error:
        if error.code == 400 and _MISSING_VIEW.search(str(error.message)):
            unavailable.append(f"{space}.{xid}")
            return []
        raise


def _ref(value: Any) -> Ref | None:
    """Direct relation dict -> (space, externalId) or None."""
    if isinstance(value, dict) and value.get("externalId"):
        return value.get("space"), value["externalId"]
    return None


def _ts(value: Any) -> datetime | None:
    """DMS timestamps arrive as ISO strings (or datetimes); normalise to aware UTC."""
    if value is None:
        return None
    dt = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def _refs(value: Any) -> list[Ref]:
    return [r for r in (_ref(v) for v in (value or [])) if r]


def _labels(client: CogniteClient, xid: str) -> dict[Ref, str]:
    """(space, externalId) -> display label (name, else code, else externalId) for a classification view."""
    return {
        (n.space, n.external_id): p.get("name") or p.get("code") or n.external_id for n, p in _nodes(client, CDM, xid)
    }


def _only[T: dict[str, Any]](entities: list[T], facility_spaces: dict[str, str]) -> list[T]:
    return [e for e in entities if e["space"] in facility_spaces]


def _with_extra[T: dict[str, Any]](row: T, instance: Node | Edge, props: dict[str, Any], names: frozenset[str]) -> T:
    """The row, with the values of the fields that rules name (cq.rule_fields) when there are any."""
    if names:
        row["extra"] = extra_values(instance, props, names)
    return row


def core_catalog(client: CogniteClient) -> dict[str, dict[str, FieldType]]:
    """The fields a rule can use, per kind of entity, under the names a rule gives the kinds. A kind whose view the
    project does not have (the maintenance views are optional) is left out."""
    ids = {name: _view(*KIND_VIEWS[kind][:2]) for name, kind in BUILT_IN_KINDS.items()}
    found = {
        (view.space, view.external_id): view
        for view in client.data_modeling.views.retrieve(
            list(ids.values()), include_inherited_properties=True, all_versions=False
        )
    }
    return {
        name: view_fields(found[(view_id.space, view_id.external_id)])
        for name, view_id in ids.items()
        if (view_id.space, view_id.external_id) in found
    }


def _load(
    client: CogniteClient,
    spaces: list[str] | None,
    kinds: frozenset[str] | None = None,
    flt: Filter | None = None,
    fields: Mapping[str, frozenset[str]] | None = None,
) -> dict[str, Any]:
    """The reference nodes, and the entities of `spaces` (every space when None), as plain dicts.

    `kinds` limits which entity lists are read (all when None) and `flt` narrows them to a slice by external id.
    `fields` says, per kind, which more properties to keep on the rows, for the exclusion rules (cq.rule_fields).
    """

    def want(kind: str) -> bool:
        return kinds is None or kind in kinds

    def named(kind: str) -> frozenset[str]:
        return (fields or {}).get(kind, frozenset())

    d: dict[str, Any] = {}
    unavailable: list[str] = []
    # reference nodes are found wherever they live; entities reference them by (space, externalId)
    d["asset_types"] = {(n.space, n.external_id): p.get("code") for n, p in _nodes(client, CDM, "CogniteAssetType")}
    d["equipment_types"] = {
        (n.space, n.external_id): p.get("code") for n, p in _nodes(client, CDM, "CogniteEquipmentType")
    }
    d["file_categories"] = {
        (n.space, n.external_id): p.get("code") for n, p in _nodes(client, CDM, "CogniteFileCategory")
    }
    d["class_labels"] = {
        "assetType": _labels(client, "CogniteAssetType"),
        "assetClass": _labels(client, "CogniteAssetClass"),
        "equipmentType": _labels(client, "CogniteEquipmentType"),
        "fileCategory": _labels(client, "CogniteFileCategory"),
    }
    d["assets"] = [
        _with_extra(
            {
                "space": n.space,
                "id": n.external_id,
                "name": p.get("name"),
                "tags": p.get("tags") or [],
                "parent": _ref(p.get("parent")),
                "type": _ref(p.get("type")),
                "aclass": _ref(p.get("assetClass")),
                "object3d": _ref(p.get("object3D")),
            },
            n,
            p,
            named("assets"),
        )
        for n, p in (_nodes(client, CDM, "CogniteAsset", spaces, flt) if want("assets") else [])
    ]
    d["equipment"] = [
        _with_extra(
            {
                "space": n.space,
                "id": n.external_id,
                "name": p.get("name"),
                "tags": p.get("tags") or [],
                "asset": _ref(p.get("asset")),
                "etype": _ref(p.get("equipmentType")),
                "serial": p.get("serialNumber"),
                "manufacturer": p.get("manufacturer"),
            },
            n,
            p,
            named("equipment"),
        )
        for n, p in (_nodes(client, CDM, "CogniteEquipment", spaces, flt) if want("equipment") else [])
    ]
    d["timeseries"] = [
        _with_extra(
            {
                "space": n.space,
                "id": n.external_id,
                "name": p.get("name"),
                "description": p.get("description"),
                "assets": _refs(p.get("assets")),
                "unit": p.get("sourceUnit"),
            },
            n,
            p,
            named("timeseries"),
        )
        for n, p in (_nodes(client, CDM, "CogniteTimeSeries", spaces, flt) if want("timeseries") else [])
    ]
    d["files"] = [
        _with_extra(
            {
                "space": n.space,
                "id": n.external_id,
                "name": p.get("name"),
                "description": p.get("description"),
                "source_id": p.get("sourceId"),
                "category": _ref(p.get("category")),
                "assets": _refs(p.get("assets")),
            },
            n,
            p,
            named("files"),
        )
        for n, p in (_nodes(client, CDM, "CogniteFile", spaces, flt) if want("files") else [])
    ]
    d["objects3d"] = [
        _with_extra(
            {
                "space": n.space,
                "id": n.external_id,
                "name": p.get("name"),
                "bbox": all(p.get(k) is not None for k in ("xMin", "xMax", "yMin", "yMax", "zMin", "zMax")),
            },
            n,
            p,
            named("objects3d"),
        )
        for n, p in (_nodes(client, CDM, "Cognite3DObject", spaces, flt) if want("objects3d") else [])
    ]
    d["work_orders"] = [
        _with_extra(
            {
                "space": n.space,
                "id": n.external_id,
                "name": p.get("name"),
                "main_asset": _ref(p.get("mainAsset")),
                "completed": p.get("endTime") is not None,
            },
            n,
            p,
            named("work_orders"),
        )
        for n, p in (
            _optional_nodes(client, IDM, "CogniteMaintenanceOrder", unavailable, spaces, flt)
            if want("work_orders")
            else []
        )
    ]
    d["notifications"] = [
        _with_extra(
            {
                "space": n.space,
                "id": n.external_id,
                "name": p.get("name"),
                "asset": _ref(p.get("asset")),
                "work_order": _ref(p.get("maintenanceOrder")),
            },
            n,
            p,
            named("notifications"),
        )
        for n, p in (
            _optional_nodes(client, IDM, "CogniteNotification", unavailable, spaces, flt)
            if want("notifications")
            else []
        )
    ]
    av = _view(CDM, "CogniteDiagramAnnotation")
    d["annotations"] = []
    edges = _list_instances(client, "edge", av, spaces, flt) if want("annotations") else []
    for e in edges:
        p = e.properties.get(av)
        if p is None:
            continue
        d["annotations"].append(
            _with_extra(
                {
                    "space": e.space,
                    "id": e.external_id,
                    "file": (e.start_node.space, e.start_node.external_id),
                    "asset": (e.end_node.space, e.end_node.external_id),
                    "confidence": p.get("confidence"),
                    "status": p.get("status"),
                    "created": _ts(p.get("sourceCreatedTime")),
                },
                e,
                p,
                named("annotations"),
            )
        )
    d["unavailable_sources"] = unavailable
    d["entity_counts_by_space"] = count_entities_by_space(d)
    return d


def load_all(client: CogniteClient, cfg: RunConfig, fields: Mapping[str, frozenset[str]] | None = None) -> LoadedData:
    """Every entity of the project, with the facilities discovered from where they live. One call reads everything.
    `fields` are the more properties the rows keep for the exclusion rules, per kind (see `_load`)."""
    d = _load(client, None, None, None, fields)
    # facilities come from where the entities are; everything outside them is dropped from scoring
    d["facility_spaces"] = discover_facility_spaces(d["entity_counts_by_space"], cfg)
    for key in ENTITY_KEYS:
        d[key] = _only(d[key], d["facility_spaces"])
    return d  # type: ignore[return-value]


def load_batch(
    client: CogniteClient,
    space: str,
    facility: str,
    kinds: frozenset[str],
    flt: Filter | None = None,
    fields: Mapping[str, frozenset[str]] | None = None,
) -> LoadedData:
    """The entities of some kinds in one space, optionally only those that match `flt`: what one batch counts.

    The kinds not asked for are empty lists. What the batch's entities link to outside it is answered separately
    (cq.lookups).
    """
    d = _load(client, [space], kinds, flt, fields)
    d["facility_spaces"] = {space: facility}
    return d  # type: ignore[return-value]


def load_shard(
    client: CogniteClient,
    facility_spaces: dict[str, str],
    kinds: frozenset[str] | None = None,
    fields: Mapping[str, frozenset[str]] | None = None,
) -> LoadedData:
    """The entities of the given facility spaces only: what one shard of a run counts. The facilities were found by the
    plan, so nothing is discovered here. An entity that links to one outside these spaces has no such entity loaded.
    `kinds` limits which kinds are read (all when None), for a run that is for some dimensions only."""
    d = _load(client, list(facility_spaces), kinds, None, fields)
    d["facility_spaces"] = dict(facility_spaces)
    return d  # type: ignore[return-value]


# (kind, view space, view, optional, edge): the views whose instances count towards a space being a facility
_COUNTED_VIEWS = (
    ("assets", CDM, "CogniteAsset", False, False),
    ("equipment", CDM, "CogniteEquipment", False, False),
    ("timeseries", CDM, "CogniteTimeSeries", False, False),
    ("files", CDM, "CogniteFile", False, False),
    ("objects3d", CDM, "Cognite3DObject", False, False),
    ("work_orders", IDM, "CogniteMaintenanceOrder", True, False),
    ("notifications", IDM, "CogniteNotification", True, False),
    ("annotations", CDM, "CogniteDiagramAnnotation", False, True),
)
# kind -> (view space, view, edge): where a kind's instances live
KIND_VIEWS = {kind: (space, xid, edge) for kind, space, xid, _optional, edge in _COUNTED_VIEWS}


def _counts_by_space(client: CogniteClient, view: ViewId, *, edge: bool = False) -> dict[str, int]:
    """Instances of a view per instance space, counted by the data modeling service without reading any instance."""
    result = client.data_modeling.instances.aggregate(
        view, Count("externalId"), group_by="space", instance_type="edge" if edge else "node", limit=1000
    )
    return {str(item.group["space"]): int(item.aggregates[0].value) for item in result}


def count_kinds_by_space_remote(client: CogniteClient) -> tuple[dict[str, dict[str, int]], list[str]]:
    """-> ({kind: {space: instances}}, optional views the project does not have).

    The figures `load_all` derives from reading everything (`count_entities_by_space`), kind by kind, at the cost of a
    few
    aggregate calls, so a run can be planned without loading the project.
    """
    by_kind: dict[str, dict[str, int]] = {}
    unavailable: list[str] = []
    for kind, space, xid, optional, edge in _COUNTED_VIEWS:
        try:
            by_kind[kind] = _counts_by_space(client, _view(space, xid), edge=edge)
        except CogniteAPIError as error:
            if optional and error.code == 400 and _MISSING_VIEW.search(str(error.message)):
                unavailable.append(f"{space}.{xid}")
                by_kind[kind] = {}
                continue
            raise
    return by_kind, unavailable


def leaf_tools(client: CogniteClient, view: ViewId, space: str, *, edge: bool = False) -> tuple[CountLeaves, SampleId]:
    """How `cq.batching.split_leaves` looks at one kind of one space: counting a leaf, and naming one instance of it."""
    instance_type = "edge" if edge else "node"

    def count_one(leaf: Leaf) -> int:
        result = client.data_modeling.instances.aggregate(
            view, Count("externalId"), filter=leaf_filter(leaf, edge), space=[space], instance_type=instance_type
        )
        return int(result.value or 0)

    timed_out = False

    def sample_id(leaf: Leaf) -> str | None:
        # The first id in order: on a big space the service answers that from its (space, externalId) index, where an
        # unordered or unfiltered read of one instance can time out. The sort must be that index's whole order, space
        # first, or the service sorts at query time. An empty prefix is every instance, so no filter.
        #
        # Naming a sample only lets the split skip the characters every id shares. When the service times out on it
        # (a read that must walk past many instances without data in the view), no sample is given, here and for the
        # rest of this kind, and the split goes on one character at a time, which counts the same slices.
        nonlocal timed_out
        if timed_out:
            return None
        everything = leaf == ("prefix", "")
        try:
            found = client.data_modeling.instances.list(
                instance_type=instance_type,
                sources=view,
                space=[space],
                filter=None if everything else leaf_filter(leaf, edge),
                sort=[InstanceSort([instance_type, "space"]), InstanceSort([instance_type, "externalId"])],
                limit=1,
            )
        except CogniteAPIError as error:
            if error.code != 408:
                raise
            timed_out = True
            return None
        return found[0].external_id if found else None

    return counter(count_one), sample_id


def validate_extra_links(
    client: CogniteClient, links: list[ExtraLink], breakdowns: list[Breakdown] | None = None
) -> dict[tuple[str, str], ViewId]:
    """(model, view) -> the view, for every view the extra links name.

    Each model is looked up once with its views inlined, and every link is checked against it first: the view must be in
    the model and the property must be a direct relation (or a list of them). A wrong name fails the run before any
    instance is read, and the message names what was found. A breakdown splits by a property of its view that holds one
    value: not a relation, not a list.
    """
    view_ids: dict[tuple[str, str], ViewId] = {}
    for model in dict.fromkeys(link["model"] for link in links):
        space, xid, version = model.split(":")
        found = client.data_modeling.data_models.retrieve((space, xid, version), inline_views=True)
        if not found:
            raise ValueError(f"The data model {model} was not found in this project")
        views = {view.external_id: view for view in found[0].views or [] if not isinstance(view, ViewId)}
        for link in (link for link in links if link["model"] == model):
            view = views.get(link["view"])
            if view is None:
                raise ValueError(
                    f"The view {link['view']} is not in {model}. Its views are: {', '.join(sorted(views)) or 'none'}"
                )
            definition = view.properties.get(link["property"])
            name = f"{link['view']}.{link['property']}"
            if definition is None:
                raise ValueError(f"The property {name} does not exist in {model}")
            if not (isinstance(definition, MappedProperty) and isinstance(definition.type, DirectRelation)):
                raise ValueError(f"{name} is not a direct relation, so it is not a link")
            view_ids[(model, link["view"])] = view.as_id()
        for spec in (spec for spec in breakdowns or [] if spec["model"] == model):
            by = views[spec["view"]].properties.get(spec["by"]) if spec["view"] in views else None
            name = f"{spec['view']}.{spec['by']}"
            if by is None:
                raise ValueError(f"The property {name} to break down by does not exist in {model}")
            if not isinstance(by, MappedProperty) or isinstance(by.type, DirectRelation) or by.type.is_list:
                raise ValueError(f"{name} cannot be broken down by: it must hold a single text, number or date")
            _check_boundaries(spec, by.type, name)
    return view_ids


def _check_boundaries(spec: Breakdown, kind: object, name: str) -> None:
    """A breakdown's boundaries must fit the type of the property: numbers for a number, dates for a date or timestamp,
    none for text. A number or a date cannot be split by value, so it needs boundaries."""
    boundaries = spec["boundaries"]
    if isinstance(kind, Text):
        if boundaries is not None:
            raise ValueError(f"{name} holds text, so it is split by value: remove its boundaries")
        return
    if isinstance(kind, Int32 | Int64 | Float32 | Float64):
        wants, given = "numbers", boundaries is not None and all(isinstance(b, int | float) for b in boundaries)
    elif isinstance(kind, Date | Timestamp):
        wants, given = "dates", boundaries is not None and all(isinstance(b, str) for b in boundaries)
    else:
        raise ValueError(f"{name} cannot be broken down by: its type is not text, a number or a date")
    if boundaries is None:
        raise ValueError(f"{name} holds {wants}: give boundaries to split it into ranges")
    if not given:
        raise ValueError(f"{name} holds {wants}, so its boundaries must be {wants}")


def count_extra_link_instances(
    client: CogniteClient, view_ids: dict[tuple[str, str], ViewId]
) -> dict[tuple[str, str], dict[str, int]]:
    """(model, view) -> {space: instances}, without reading the instances."""
    return {key: _counts_by_space(client, view_id) for key, view_id in view_ids.items()}


def load_extra_links(
    client: CogniteClient,
    links: list[ExtraLink],
    spaces: list[str] | None = None,
    flt: Filter | None = None,
    fields: Mapping[str, frozenset[str]] | None = None,
    breakdowns: list[Breakdown] | None = None,
) -> ViewNodes:
    """The nodes of every view the extra links name, from `spaces` (every space when None), narrowed by `flt`.

    `fields` says, per `model/View`, which more values the exclusion rules need: the times of a node, which are not
    properties, are added to its properties when a rule names them (a property of the view with that name wins).

    Every space is readable, not only the Core facilities, because the models in the config can hold their instances in
    spaces that have no Core entity (see extra_links.extra_facility_spaces, which decides which become facilities).
    The links are validated first (`validate_extra_links`).
    """
    view_ids = validate_extra_links(client, links, breakdowns)
    split_by = breakdown_properties(breakdowns or [])
    nodes: ViewNodes = {}
    for key, view_id in view_ids.items():
        rule_names = (fields or {}).get(f"{key[0]}/{key[1]}") or frozenset()
        # what the counts, the lists and the rules read of a node: its links, its name for the label, and the values
        # the rules name
        wanted = (
            {link["property"] for link in links if (link["model"], link["view"]) == key}
            | {"name"}
            | rule_names
            | split_by.get(key, set())
        )

        def keep(
            space: str,
            external_id: str,
            props: Mapping[str, Any],
            times: tuple[int | None, int | None],
            wanted: frozenset[str] | set[str] = wanted,
            rule_names: frozenset[str] = rule_names,
        ) -> Any:
            kept = {name: props[name] for name in wanted if name in props}
            for name, milliseconds in zip(("createdTime", "lastUpdatedTime"), times, strict=True):
                if name in rule_names and name not in props:  # a property of the view with that name wins
                    kept[name] = None if milliseconds is None else instant(milliseconds)
            return space, external_id, kept

        nodes[key] = _list_instances(client, "node", view_id, spaces, flt, keep)
    return nodes
