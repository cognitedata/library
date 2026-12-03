"""Characterize agent upsert before changing its signature."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from cdf_helpers import AgentSpec, CDFHelper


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
