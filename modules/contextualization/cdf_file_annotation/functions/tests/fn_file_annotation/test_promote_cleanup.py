"""Promote deletes rejected edges left on the sink node when CDF refused their delete in an earlier run."""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from cognite.client.data_classes.data_modeling import EdgeId, EdgeList
from cognite.client.exceptions import CogniteAPIError
from services.promote_service import GeneralPromoteService
from test_promote_errors import SOFT_DELETE_LIMIT_MESSAGE
from test_promote_relocate import _config

FIRST_IDS = [EdgeId("patterns", "pattern:file:a"), EdgeId("patterns", "pattern:file:b")]
SECOND_IDS = [EdgeId("patterns", "pattern:file:c")]


def _leftovers(ids: list[EdgeId]) -> MagicMock:
    leftovers = MagicMock()
    leftovers.as_ids.return_value = ids
    return leftovers


def _service(client: MagicMock) -> GeneralPromoteService:
    return GeneralPromoteService(client, _config(), MagicMock(), MagicMock(), MagicMock(), MagicMock())


def _deadline() -> datetime:
    return datetime.now(UTC) + timedelta(minutes=5)


def test_deletes_leftover_rejected_edges_until_none_are_left() -> None:
    client = MagicMock()
    client.data_modeling.instances.list.side_effect = [_leftovers(FIRST_IDS), _leftovers(SECOND_IDS), EdgeList([])]

    _service(client).delete_leftover_rejected_edges(_deadline())

    deleted = [c.kwargs["edges"] for c in client.data_modeling.instances.delete.call_args_list]
    assert deleted == [FIRST_IDS, SECOND_IDS]


def test_stops_when_the_listing_returns_the_batch_just_deleted() -> None:
    client = MagicMock()
    client.data_modeling.instances.list.return_value = _leftovers(FIRST_IDS)

    _service(client).delete_leftover_rejected_edges(_deadline())

    client.data_modeling.instances.delete.assert_called_once_with(edges=FIRST_IDS)


@pytest.mark.parametrize("stale_ids", [FIRST_IDS[::-1], FIRST_IDS[1:], [*SECOND_IDS, FIRST_IDS[0]]])
def test_stops_when_the_listing_returns_any_edge_already_deleted(stale_ids: list[EdgeId]) -> None:
    client = MagicMock()
    client.data_modeling.instances.list.side_effect = [_leftovers(FIRST_IDS), _leftovers(stale_ids), EdgeList([])]

    _service(client).delete_leftover_rejected_edges(_deadline())

    client.data_modeling.instances.delete.assert_called_once_with(edges=FIRST_IDS)


def test_does_nothing_after_the_deadline() -> None:
    client = MagicMock()

    _service(client).delete_leftover_rejected_edges(datetime.now(UTC) - timedelta(seconds=1))

    client.data_modeling.instances.list.assert_not_called()


def test_stops_quietly_while_deletes_are_refused() -> None:
    client = MagicMock()
    client.data_modeling.instances.list.return_value = _leftovers(FIRST_IDS)
    client.data_modeling.instances.delete.side_effect = CogniteAPIError(SOFT_DELETE_LIMIT_MESSAGE, code=400)
    service = _service(client)

    service.delete_leftover_rejected_edges(_deadline())

    client.data_modeling.instances.delete.assert_called_once_with(edges=FIRST_IDS)
    service.logger.warning.assert_called_once()


def test_stops_quietly_on_transient_errors() -> None:
    client = MagicMock()
    client.data_modeling.instances.list.side_effect = CogniteAPIError("unavailable", code=503)
    service = _service(client)

    service.delete_leftover_rejected_edges(_deadline())

    service.logger.warning.assert_called_once()
    client.data_modeling.instances.delete.assert_not_called()


def test_raises_other_delete_errors() -> None:
    client = MagicMock()
    client.data_modeling.instances.list.return_value = _leftovers(FIRST_IDS)
    client.data_modeling.instances.delete.side_effect = CogniteAPIError("Invalid edge", code=400)

    with pytest.raises(CogniteAPIError):
        _service(client).delete_leftover_rejected_edges(_deadline())


def test_skipped_when_rejected_edges_are_kept() -> None:
    client = MagicMock()
    service = _service(client)
    service.delete_rejected_edges = False

    service.delete_leftover_rejected_edges(_deadline())

    client.data_modeling.instances.list.assert_not_called()
    client.data_modeling.instances.delete.assert_not_called()
