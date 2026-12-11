"""Promote fails on API errors it cannot recover from and never loses annotations on a failed search."""

import sys
from unittest.mock import MagicMock

import pytest
from cognite.client.data_classes.data_modeling import (
    DirectRelationReference,
    EdgeApply,
    EdgeId,
    NodeOrEdgeData,
    ViewId,
)
from cognite.client.exceptions import CogniteAPIError
from services.entity_search_service import EntitySearchService
from services.promote_service import GeneralPromoteService, MatchedEntity
from test_promote_relocate import ASSET_LINK, _config

SOFT_DELETE_LIMIT_MESSAGE = (
    "Exceeded maximum number of soft deleted instances per project. "
    "The maximum number of soft deleted instances for your project is 10000000."
)


def _edge(view_id: object, text: str | None) -> MagicMock:
    edge = MagicMock()
    edge.space = "patterns"
    edge.external_id = f"pattern:file:{text}"
    edge.start_node.space = "plant_a"
    edge.start_node.external_id = "PID-1"
    edge.type.external_id = ASSET_LINK
    edge.properties = {view_id: {"startNodeText": text, "tags": []}}
    return edge


def test_search_error_propagates_instead_of_reading_as_no_match() -> None:
    client = MagicMock()
    client.data_modeling.instances.search.side_effect = CogniteAPIError("unavailable", code=503)
    service = EntitySearchService(_config(), client, MagicMock())

    with pytest.raises(CogniteAPIError):
        service.find_global_entity(["P-101"], service.target_entities_view_id, "plant_a", "P-101")


def test_failed_search_does_not_delete_the_edge() -> None:
    config = _config()
    view_id = config.data_model_views.core_annotation_view.as_view_id()
    client = MagicMock()
    service = GeneralPromoteService(client, config, MagicMock(), MagicMock(), MagicMock(), MagicMock())
    service._get_promote_candidates = MagicMock(return_value=[_edge(view_id, "P-101")])
    service._find_entity_with_cache = MagicMock(side_effect=CogniteAPIError("unavailable", code=503))

    with pytest.raises(CogniteAPIError):
        service.run()

    client.data_modeling.instances.delete.assert_not_called()


def test_permission_error_on_candidates_is_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    service = GeneralPromoteService(MagicMock(), _config(), MagicMock(), MagicMock(), MagicMock(), MagicMock())
    service._get_promote_candidates = MagicMock(side_effect=CogniteAPIError("forbidden", code=403))

    with pytest.raises(CogniteAPIError):
        service.run()


def test_transient_error_on_candidates_is_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    promote_module = sys.modules[GeneralPromoteService.__module__]

    monkeypatch.setattr(promote_module.time, "sleep", lambda seconds: None)
    service = GeneralPromoteService(MagicMock(), _config(), MagicMock(), MagicMock(), MagicMock(), MagicMock())
    service._get_promote_candidates = MagicMock(side_effect=CogniteAPIError("busy", code=429))

    assert service.run() is None


def test_edge_without_text_is_rejected_so_it_is_not_selected_again() -> None:
    config = _config()
    view_id = config.data_model_views.core_annotation_view.as_view_id()
    edge = _edge(view_id, None)
    client = MagicMock()
    client.raw.rows.retrieve.return_value = None
    service = GeneralPromoteService(client, config, MagicMock(), MagicMock(), MagicMock(), MagicMock())
    service._get_promote_candidates = MagicMock(return_value=[edge])

    service.run()

    if service.delete_rejected_edges:
        client.data_modeling.instances.delete.assert_called_once_with(edges=[EdgeId(edge.space, edge.external_id)])
    else:
        applied = client.data_modeling.instances.apply.call_args.kwargs["edges"]
        assert [e.external_id for e in applied] == [edge.external_id]


def _writable_edge(view_id: ViewId, text: str) -> MagicMock:
    edge = _edge(view_id, text)
    edge.as_write.return_value = EdgeApply(
        space="patterns",
        external_id=edge.external_id,
        type=DirectRelationReference(space="cdf_cdm", external_id=ASSET_LINK),
        start_node=DirectRelationReference(space="plant_a", external_id="PID-1"),
        end_node=DirectRelationReference(space="patterns", external_id="pattern_sink"),
        sources=[NodeOrEdgeData(source=view_id, properties={"startNodeText": text, "tags": []})],
    )
    return edge


def _service_with_matches(
    client: MagicMock, edges: list[MagicMock], matches: dict[str, list[MatchedEntity]]
) -> GeneralPromoteService:
    client.raw.rows.retrieve.return_value = None
    service = GeneralPromoteService(client, _config(), MagicMock(), MagicMock(), MagicMock(), MagicMock())
    service._get_promote_candidates = MagicMock(return_value=edges)
    service._scope_values_by_file = MagicMock(return_value={})
    service._find_entity_with_cache = MagicMock(side_effect=lambda text, *args, **kwargs: matches[text])
    return service


def _applied_edges(client: MagicMock) -> list[EdgeApply]:
    if not client.data_modeling.instances.apply.called:
        return []
    return client.data_modeling.instances.apply.call_args.kwargs["edges"]


def _raw_keys(client: MagicMock) -> list[str]:
    if not client.raw.rows.insert.called:
        return []
    return [row.key for row in client.raw.rows.insert.call_args.kwargs["row"]]


def test_soft_delete_limit_rejects_edge_in_place_and_stops() -> None:
    view_id = _config().data_model_views.core_annotation_view.as_view_id()
    edge = _writable_edge(view_id, "P-101")
    client = MagicMock()
    client.data_modeling.instances.delete.side_effect = CogniteAPIError(SOFT_DELETE_LIMIT_MESSAGE, code=400)
    service = _service_with_matches(client, [edge], {"P-101": []})

    assert service.run() == "Blocked"

    applied = _applied_edges(client)
    assert [e.external_id for e in applied] == [edge.external_id]
    assert applied[0].space == "patterns"
    assert applied[0].sources is not None
    props = applied[0].sources[0].properties or {}
    assert props.get("status") == "Rejected"
    assert "PromoteAttempted" in (props.get("tags") or [])
    assert _raw_keys(client) == [edge.external_id]


def test_soft_delete_limit_defers_promoted_edge() -> None:
    view_id = _config().data_model_views.core_annotation_view.as_view_id()
    edge = _writable_edge(view_id, "P-101")
    client = MagicMock()
    client.data_modeling.instances.delete.side_effect = CogniteAPIError(SOFT_DELETE_LIMIT_MESSAGE, code=400)
    service = _service_with_matches(client, [edge], {"P-101": [MatchedEntity(space="plant_a", external_id="asset-1")]})

    assert service.run() == "Blocked"

    assert _applied_edges(client) == []
    assert _raw_keys(client) == []
    # Counted on the run that writes the promotion, not on this one.
    service.tracker.add_edges.assert_called_once_with(promoted=0, rejected=0, ambiguous=0)


def test_soft_delete_limit_does_not_count_deferred_ambiguous_edge() -> None:
    view_id = _config().data_model_views.core_annotation_view.as_view_id()
    edge = _writable_edge(view_id, "P-101")
    edge.type = DirectRelationReference(space="cdf_cdm", external_id=ASSET_LINK)
    edge.start_node = DirectRelationReference(space="plant_a", external_id="PID-1")
    client = MagicMock()
    client.data_modeling.instances.delete.side_effect = CogniteAPIError(SOFT_DELETE_LIMIT_MESSAGE, code=400)
    service = _service_with_matches(
        client,
        [edge],
        {
            "P-101": [
                MatchedEntity(space="plant_a", external_id="asset-a"),
                MatchedEntity(space="plant_a", external_id="asset-b"),
            ]
        },
    )

    assert service.run() == "Blocked"

    assert _applied_edges(client) == []
    service.tracker.add_edges.assert_called_once_with(promoted=0, rejected=0, ambiguous=0)


def test_soft_delete_limit_with_unknown_delete_results_is_raised() -> None:
    view_id = _config().data_model_views.core_annotation_view.as_view_id()
    edge = _writable_edge(view_id, "P-101")
    client = MagicMock()
    client.data_modeling.instances.delete.side_effect = CogniteAPIError(
        SOFT_DELETE_LIMIT_MESSAGE, code=400, unknown=[edge.external_id]
    )
    service = _service_with_matches(client, [edge], {"P-101": [MatchedEntity(space="plant_a", external_id="asset-1")]})

    with pytest.raises(CogniteAPIError):
        service.run()

    client.data_modeling.instances.apply.assert_not_called()


def test_soft_delete_limit_keeps_promotions_whose_delete_succeeded() -> None:
    view_id = _config().data_model_views.core_annotation_view.as_view_id()
    deleted = _writable_edge(view_id, "P-101")
    refused = _writable_edge(view_id, "P-202")
    client = MagicMock()
    client.data_modeling.instances.delete.side_effect = CogniteAPIError(
        SOFT_DELETE_LIMIT_MESSAGE, code=400, successful=[deleted.external_id]
    )
    service = _service_with_matches(
        client,
        [deleted, refused],
        {
            "P-101": [MatchedEntity(space="plant_a", external_id="asset-1")],
            "P-202": [MatchedEntity(space="plant_a", external_id="asset-2")],
        },
    )

    assert service.run() == "Blocked"

    applied = _applied_edges(client)
    assert [(e.space, e.external_id, e.end_node.external_id) for e in applied] == [
        ("plant_a", deleted.external_id, "asset-1")
    ]
    assert _raw_keys(client) == [deleted.external_id]


def test_other_delete_error_is_raised() -> None:
    view_id = _config().data_model_views.core_annotation_view.as_view_id()
    edge = _writable_edge(view_id, "P-101")
    client = MagicMock()
    client.data_modeling.instances.delete.side_effect = CogniteAPIError("Invalid edge", code=400)
    service = _service_with_matches(client, [edge], {"P-101": []})

    with pytest.raises(CogniteAPIError):
        service.run()

    client.data_modeling.instances.apply.assert_not_called()
