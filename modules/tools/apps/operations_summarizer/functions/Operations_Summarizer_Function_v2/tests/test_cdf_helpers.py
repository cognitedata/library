"""Characterize agent upsert and space helper behaviour."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import yaml
from cdf_helpers import AgentSpec, CDFHelper, ensure_space_exists
from cognite.client.exceptions import CogniteAPIError


def test_create_agent_upserts_the_requested_fields() -> None:
    # Arrange
    client = MagicMock()
    client.agents.upsert.return_value = SimpleNamespace(external_id="returned-agent")
    helper = CDFHelper(client)

    # Act
    result = helper.create_agent(AgentSpec("agent", "name", "description", "instructions", "model", tools=[]))

    # Assert
    assert result == "returned-agent"
    client.agents.upsert.assert_called_once()
    agent = client.agents.upsert.call_args.kwargs["agents"]
    assert agent.external_id == "agent"
    assert agent.name == "name"
    assert agent.description == "description"
    assert agent.instructions == "instructions"
    assert agent.model == "model"
    assert agent.tools == []


def test_create_agent_propagates_upsert_failure() -> None:
    # Arrange
    client = MagicMock()
    client.agents.upsert.side_effect = RuntimeError("upsert failed")

    # Act & Assert
    with pytest.raises(RuntimeError, match="upsert failed"):
        CDFHelper(client).create_agent(AgentSpec("agent", "name", "description", "instructions", "model"))


def test_ensure_space_exists_does_not_apply_on_403() -> None:
    # Arrange
    client = MagicMock()
    client.data_modeling.spaces.retrieve.side_effect = CogniteAPIError(message="Insufficient capabilities", code=403)

    # Act & Assert
    with pytest.raises(CogniteAPIError) as exc_info:
        ensure_space_exists(client, "ops_summaries")

    assert exc_info.value.code == 403
    client.data_modeling.spaces.apply.assert_not_called()


def test_ensure_space_exists_creates_space_on_404() -> None:
    # Arrange
    client = MagicMock()
    client.data_modeling.spaces.retrieve.side_effect = CogniteAPIError(message="Not found", code=404)

    # Act
    created = ensure_space_exists(client, "ops_summaries")

    # Assert
    assert created is True
    client.data_modeling.spaces.apply.assert_called_once()


def test_ensure_space_exists_creates_space_on_empty_retrieve() -> None:
    # Arrange
    client = MagicMock()
    client.data_modeling.spaces.retrieve.return_value = None

    # Act
    created = ensure_space_exists(client, "ops_summaries")

    # Assert
    assert created is True
    client.data_modeling.spaces.apply.assert_called_once()


def test_shipped_group_grants_data_models_acl_on_summary_space() -> None:
    # Arrange
    group_path = Path(__file__).resolve().parents[3] / "auth" / "apps.operations-summarizer.Group.yaml"
    raw = (
        group_path.read_text(encoding="utf-8")
        .replace("{{ ops_summaries_space }}", "ops_summaries")
        .replace("{{ ops_data_instances_space }}", "inst_data")
    )
    group = yaml.safe_load(raw)

    # Act
    summary_actions: set[str] = set()
    for cap in group["capabilities"]:
        dm_acl = cap.get("dataModelsAcl")
        if dm_acl and "ops_summaries" in dm_acl["scope"]["spaceIdScope"]["spaceIds"]:
            summary_actions.update(dm_acl["actions"])

    # Assert
    assert {"READ", "WRITE"}.issubset(summary_actions)
