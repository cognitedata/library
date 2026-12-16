"""Reading the views of the extra links, against the Cognite SDK's own data classes (the client is a fake)."""

import gc
import weakref
from types import SimpleNamespace
from typing import Any

import pytest
from cognite.client.data_classes.data_modeling import (
    ContainerId,
    DataModel,
    DirectRelation,
    MappedProperty,
    Node,
    Text,
    View,
    ViewId,
)
from cognite.client.data_classes.data_modeling.instances import Properties
from cq import reader
from cq.breakdowns import Breakdown
from cq.extra_links import ExtraLink
from cq.reader import load_extra_links

CORE = "cdf_cdm:CogniteCore:v1"
ASSET = ViewId("cdf_cdm", "CogniteAsset", "v1")
BOX = ContainerId("cdf_cdm", "CogniteAsset")


def prop(kind: Any) -> MappedProperty:
    return MappedProperty(BOX, "p", kind, True, False, False)


def asset_view() -> View:
    properties = {
        "type": prop(DirectRelation()),
        "tags": prop(Text(is_list=True)),
        "assets": prop(DirectRelation(is_list=True)),
        "name": prop(Text()),
    }
    return View("cdf_cdm", "CogniteAsset", "v1", properties, 0, 0, None, None, None, None, True, "node", True)  # type: ignore[arg-type]


class FakeModels:
    def __init__(self, models: list[DataModel[View]]) -> None:
        self.models, self.calls = models, []  # type: ignore[var-annotated]

    def retrieve(self, ids: Any, inline_views: bool = False) -> list[DataModel[View]]:
        self.calls.append((ids, inline_views))
        return self.models


class Item(dict):  # type: ignore[type-arg]
    """An instance as the service sends it. A dict subclass, so that a test can see whether it is still alive."""


class FakeInstances:
    """The service's list endpoint: pages of the nodes that have data in the view. The SDK's own `list` is not here, so
    a read that goes through it fails."""

    def __init__(self, nodes: list[Node]) -> None:
        self.nodes = nodes
        self.posts: list[dict[str, Any]] = []
        self.seen: list[weakref.ref[Item]] = []
        self.alive_at_request: list[int] = []

    def post(self, url: str, json: dict[str, Any]) -> Any:
        self.posts.append({"url": url, **json})
        gc.collect()
        self.alive_at_request.append(sum(1 for item in self.seen if item() is not None))
        view = json["sources"][0]["source"]
        ref = ViewId(view["space"], view["externalId"], view["version"])
        found = [node for node in self.nodes if ref in (node.properties or {})]
        start = int(json["cursor"]) if json.get("cursor") else 0
        page = [
            Item(
                space=node.space,
                externalId=node.external_id,
                properties={ref.space: {f"{ref.external_id}/{ref.version}": dict(node.properties[ref])}},
            )
            for node in found[start : start + json["limit"]]
        ]
        self.seen.extend(weakref.ref(item) for item in page)
        more = start + json["limit"] < len(found)
        body = {"items": page, **({"nextCursor": str(start + json["limit"])} if more else {})}
        return SimpleNamespace(json=lambda: body)


class FakeClient:
    def __init__(self, models: list[DataModel[View]], nodes: list[Node] | None = None) -> None:
        self.data_modeling = type("DM", (), {})()
        self.data_modeling.data_models = FakeModels(models)
        self.data_modeling.instances = FakeInstances(nodes or [])
        self.config = SimpleNamespace(project="p")

    def post(self, url: str, json: dict[str, Any]) -> Any:
        return self.data_modeling.instances.post(url, json)


def core(views: list[View] | None = None) -> DataModel[View]:
    return DataModel(
        "cdf_cdm", "CogniteCore", "v1", True, 0, 0, None, None, views if views is not None else [asset_view()]
    )


def asset(space: str, xid: str, **props: Any) -> Node:
    return Node(space, xid, 1, 0, 0, None, Properties({ASSET: props}), None)


def links(*names: str) -> list[ExtraLink]:
    return [{"model": CORE, "view": "CogniteAsset", "property": name} for name in names]


def test_the_nodes_of_each_view_are_read_once_from_every_space() -> None:
    client = FakeClient([core()], [asset("plant", "a1", type={"space": "r", "externalId": "t"}), asset("plant", "a2")])

    nodes = load_extra_links(client, links("type", "assets"))  # type: ignore[arg-type]

    assert nodes == {
        (CORE, "CogniteAsset"): [("plant", "a1", {"type": {"space": "r", "externalId": "t"}}), ("plant", "a2", {})]
    }
    [post] = client.data_modeling.instances.posts
    assert post["url"].endswith("/models/instances/list")
    assert post["instanceType"] == "node"
    assert post["sources"] == [
        {"source": {"type": "view", "space": "cdf_cdm", "externalId": "CogniteAsset", "version": "v1"}}
    ]
    assert "filter" not in post


def test_a_node_keeps_only_what_the_links_and_the_label_need() -> None:
    wide = {f"field{n}": "x" * 100 for n in range(50)}
    client = FakeClient(
        [core()], [asset("plant", "a1", type={"space": "r", "externalId": "t"}, name="Pump", tags=["a"], **wide)]
    )

    nodes = load_extra_links(client, links("type"))  # type: ignore[arg-type]

    assert nodes[(CORE, "CogniteAsset")] == [
        ("plant", "a1", {"type": {"space": "r", "externalId": "t"}, "name": "Pump"})
    ]


def test_a_view_is_read_a_page_at_a_time_and_a_page_is_dropped_once_it_is_reduced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(reader, "LINK_PAGE", 100)
    client = FakeClient([core()], [asset("plant", f"a{n}", name=f"n{n}") for n in range(450)])

    nodes = load_extra_links(client, links("type"))  # type: ignore[arg-type]

    assert [xid for _space, xid, _props in nodes[(CORE, "CogniteAsset")]] == [f"a{n}" for n in range(450)]
    instances = client.data_modeling.instances
    assert [post["limit"] for post in instances.posts] == [100] * 5
    # when a page is asked for, at most the page before it is still held, however many pages there are
    assert max(instances.alive_at_request) <= 100


def test_the_model_is_looked_up_with_its_views_inlined() -> None:
    client = FakeClient([core()])

    load_extra_links(client, links("type"))  # type: ignore[arg-type]

    ids, inline = client.data_modeling.data_models.calls[0]
    assert inline is True
    assert ids == ("cdf_cdm", "CogniteCore", "v1")


def test_a_model_that_does_not_exist_fails_the_run_before_any_instance_is_read() -> None:
    client = FakeClient([])

    with pytest.raises(ValueError, match=r"cdf_cdm:CogniteCore:v1.*not found"):
        load_extra_links(client, links("type"))  # type: ignore[arg-type]
    assert client.data_modeling.instances.posts == []


def test_a_view_that_is_not_in_the_model_is_rejected_and_the_views_that_are_listed() -> None:
    client = FakeClient([core()])
    wrong: list[ExtraLink] = [{"model": CORE, "view": "CogniteWidget", "property": "type"}]

    with pytest.raises(ValueError, match=r"CogniteWidget.*CogniteAsset"):
        load_extra_links(client, wrong)  # type: ignore[arg-type]


def test_a_property_that_does_not_exist_is_rejected() -> None:
    with pytest.raises(ValueError, match=r"CogniteAsset\.nope"):
        load_extra_links(FakeClient([core()]), links("nope"))  # type: ignore[arg-type]


def test_a_property_that_is_not_a_link_is_rejected() -> None:
    with pytest.raises(ValueError, match=r"CogniteAsset\.name.*not a direct relation"):
        load_extra_links(FakeClient([core()]), links("name"))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match=r"CogniteAsset\.tags.*not a direct relation"):
        load_extra_links(FakeClient([core()]), links("tags"))  # type: ignore[arg-type]


def test_a_list_of_direct_relations_is_a_link() -> None:
    client = FakeClient([core()], [asset("plant", "a1", assets=[{"space": "r", "externalId": "x"}])])

    nodes = load_extra_links(client, links("assets"))  # type: ignore[arg-type]

    assert nodes[(CORE, "CogniteAsset")] == [("plant", "a1", {"assets": [{"space": "r", "externalId": "x"}]})]


def test_no_links_reads_nothing() -> None:
    client = FakeClient([core()])

    assert load_extra_links(client, []) == {}  # type: ignore[arg-type]
    assert client.data_modeling.data_models.calls == []


def test_the_fallbacks_of_a_timed_out_slice_reduce_too(monkeypatch: pytest.MonkeyPatch) -> None:
    from cognite.client.exceptions import CogniteAPIError
    from cq import resilience

    kept: list[Any] = []

    def times_out(*_args: Any, **_kwargs: Any) -> list[Any]:
        raise CogniteAPIError("timed out", code=408)

    def by_id(_client: Any, _type: str, _view: ViewId, _spaces: Any, _part: Any, keep: Any) -> list[Any]:
        kept.append(keep)
        return []

    monkeypatch.setattr(reader, "_list_slice", times_out)
    monkeypatch.setattr(reader, "_cut_slice", lambda *_a: [])
    monkeypatch.setattr(reader, "_list_slice_by_id", by_id)
    resilience.begin_call()
    part = {"prefix": {"property": ["node", "externalId"], "value": "3"}}

    reader._read_slice(None, "node", ASSET, ["plant"], part, keep=len)  # type: ignore[arg-type]

    assert kept == [len]


def test_nodes_read_by_id_are_reduced_as_well() -> None:
    wide = {f"field{n}": "x" * 100 for n in range(50)}
    node = asset("plant", "a1", type={"space": "r", "externalId": "t"}, **wide)
    retrieved = SimpleNamespace(nodes=[node])
    client = SimpleNamespace(
        data_modeling=SimpleNamespace(instances=SimpleNamespace(retrieve=lambda **_kwargs: retrieved))
    )

    found = reader._retrieve(
        client,  # type: ignore[arg-type]
        "node",
        ASSET,
        [("plant", "a1")],
        keep=lambda space, xid, props, _times: (space, xid, props["type"]),
    )

    assert found == [("plant", "a1", {"space": "r", "externalId": "t"})]


def test_a_slice_read_by_id_hands_keep_to_each_chunk(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []

    def retrieve(_client: Any, _type: str, _view: ViewId, chunk: Any, keep: Any) -> list[Any]:
        seen.append(keep)
        return [keep("plant", xid, {}, (None, None)) for _space, xid in chunk]

    monkeypatch.setattr(reader, "_id_pairs", lambda *_a: [("plant", "a1"), ("plant", "a2")])
    monkeypatch.setattr(reader, "_retrieve", retrieve)

    found = reader._list_slice_by_id(
        None, "node", ASSET, ["plant"], None, lambda space, xid, _props, _times: (space, xid)
    )  # type: ignore[arg-type]

    assert found == [("plant", "a1"), ("plant", "a2")]
    assert len(seen) == 1


def split_by(prop_name: str) -> list[Breakdown]:
    return [{"model": CORE, "view": "CogniteAsset", "property": "type", "by": prop_name, "boundaries": None, "top": 20}]


def test_the_property_a_breakdown_splits_by_is_read_with_the_nodes() -> None:
    client = FakeClient([core()], [asset("plant", "a1", name="North", type={"space": "r", "externalId": "t"})])

    nodes = load_extra_links(client, links("type"), breakdowns=split_by("name"))  # type: ignore[arg-type]

    assert nodes[(CORE, "CogniteAsset")] == [
        ("plant", "a1", {"type": {"space": "r", "externalId": "t"}, "name": "North"})
    ]


def test_a_breakdown_by_a_missing_relation_or_list_property_is_rejected() -> None:
    with pytest.raises(ValueError, match=r"CogniteAsset\.nope.*does not exist"):
        load_extra_links(FakeClient([core()]), links("type"), breakdowns=split_by("nope"))  # type: ignore[arg-type]
    for bad in ("assets", "tags"):
        with pytest.raises(ValueError, match=rf"CogniteAsset\.{bad}.*cannot be broken down by"):
            load_extra_links(FakeClient([core()]), links("type"), breakdowns=split_by(bad))  # type: ignore[arg-type]
