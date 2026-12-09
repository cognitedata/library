"""Tests for agent lookup by external ID."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from agent_utils import ensure_agent_exists
from config import runtime

CONFIG_ID = "operation_summarizer_helper_agent"


def make_client(existing: list[SimpleNamespace]) -> MagicMock:
    client = MagicMock()
    client.agents.list.return_value = existing
    client.agents.upsert.side_effect = lambda agents: SimpleNamespace(external_id=agents.external_id)
    client.config.project = "proj"
    client.get.return_value.json.return_value = {"languageModels": [{"name": "cognite/balanced"}]}
    return client


@pytest.fixture(autouse=True)
def configured_runtime() -> None:
    runtime.helper_agent_name = "Operation Summarizer Agent"
    runtime.helper_agent_external_id = CONFIG_ID
    runtime.agent_instructions = "instructions"


def test_ignores_name_match() -> None:
    # Arrange
    other = SimpleNamespace(external_id="someone_elses_agent", name="Operation Summarizer Agent")
    client = make_client([other])
    # Act & Assert
    assert ensure_agent_exists(client) == CONFIG_ID
    assert client.agents.upsert.call_args.kwargs["agents"].external_id == CONFIG_ID


def test_unknown_agent_id_raises() -> None:
    # Arrange
    client = make_client([SimpleNamespace(external_id=CONFIG_ID, name="x")])
    # Act & Assert
    with pytest.raises(ValueError, match="Agent 'missing' not found"):
        ensure_agent_exists(client, agent_id="missing")
    client.agents.upsert.assert_not_called()


def test_creates_with_config_external_id() -> None:
    # Arrange
    client = make_client([])
    # Act & Assert
    assert ensure_agent_exists(client) == CONFIG_ID
    assert client.agents.upsert.call_args.kwargs["agents"].external_id == CONFIG_ID


def test_reuses_existing_config_agent() -> None:
    # Arrange
    client = make_client([SimpleNamespace(external_id=CONFIG_ID, name="renamed")])
    # Act & Assert
    assert ensure_agent_exists(client) == CONFIG_ID
    client.agents.upsert.assert_not_called()


def test_creates_agent_with_configured_default_language_model(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    monkeypatch.setattr(runtime, "default_language_model", "cognite/balanced", raising=False)
    client = make_client([])
    client.get.return_value.json.return_value = {
        "languageModels": [
            {"name": "anthropic/claude-3-5-sonnet"},
            {"name": "cognite/balanced"},
        ]
    }

    # Act
    ensure_agent_exists(client)

    # Assert
    created_agent = client.agents.upsert.call_args.kwargs["agents"]
    assert created_agent.model == "cognite/balanced"


def test_falls_back_to_first_supported_model_when_default_language_model_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    monkeypatch.setattr(runtime, "default_language_model", "", raising=False)
    client = make_client([])
    client.get.return_value.json.return_value = {
        "languageModels": [
            {"name": "anthropic/claude-3-5-sonnet"},
            {"name": "cognite/balanced"},
        ]
    }

    # Act
    ensure_agent_exists(client)

    # Assert
    created_agent = client.agents.upsert.call_args.kwargs["agents"]
    assert created_agent.model == "anthropic/claude-3-5-sonnet"
