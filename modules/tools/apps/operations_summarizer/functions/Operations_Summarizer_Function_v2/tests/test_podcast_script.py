"""Characterize podcast-agent selection before changing its inputs."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from cdf_helpers import AgentSpec
from podcast_config import PODCAST_AGENT_NAME
from podcast_script import ensure_podcast_agent


def test_reuses_explicit_podcast_agent() -> None:
    # Arrange
    helper = MagicMock()
    helper.get_agents.return_value = ([SimpleNamespace(external_id="chosen")], [])

    # Act
    result = ensure_podcast_agent(helper, "chosen", "instructions")

    # Assert
    assert result == "chosen"
    helper.create_agent.assert_not_called()


def test_reuses_default_agent_by_name() -> None:
    # Arrange
    helper = MagicMock()
    helper.get_agents.return_value = ([SimpleNamespace(name=PODCAST_AGENT_NAME, external_id="existing")], [])

    # Act
    result = ensure_podcast_agent(helper)

    # Assert
    assert result == "existing"
    helper.create_agent.assert_not_called()


def test_creates_podcast_agent_with_available_model() -> None:
    # Arrange
    client = MagicMock()
    client.config.project = "test"
    helper = MagicMock()
    helper.client = client
    helper.get_agents.return_value = ([], [])
    helper.get_supported_model_names.return_value = ["model"]
    helper.create_agent.return_value = "created"

    # Act
    result = ensure_podcast_agent(helper, instructions="instructions")

    # Assert
    assert result == "created"
    helper.create_agent.assert_called_once_with(
        AgentSpec(
            external_id="test_podcast_script_generator_agent",
            name=PODCAST_AGENT_NAME,
            description="AI agent that rewrites operations summaries into natural podcast scripts.",
            instructions="instructions",
            model="model",
            tools=[],
        )
    )


def test_missing_models_fails_without_creating_agent() -> None:
    # Arrange
    helper = MagicMock()
    helper.get_agents.return_value = ([], [])
    helper.get_supported_model_names.return_value = []

    # Act & Assert
    with pytest.raises(RuntimeError, match="No supported language models"):
        ensure_podcast_agent(helper)

    helper.create_agent.assert_not_called()
