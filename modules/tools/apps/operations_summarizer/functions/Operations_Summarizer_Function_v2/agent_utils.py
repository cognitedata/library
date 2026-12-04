"""
Agent creation and management utilities for Operations Summarizer v2.
"""

from cdf_helpers import AgentSpec, CDFHelper
from cognite.client import CogniteClient
from config import runtime
from logging_utils import log


def ensure_agent_exists(
    client: CogniteClient,
    agent_id: str | None = None,
    instructions: str | None = None,
) -> str:
    """Ensure that an agent exists, creating the configured helper agent if necessary.

    Agents are matched by external ID only. The default is the config node
    ``agent.externalId``.

    Args:
        client: Cognite client.
        agent_id: Explicit agent external ID. Must exist.
        instructions: Agent system instructions. Falls back to the config node.

    Returns:
        External ID of the agent to use.

    Raises:
        ValueError: ``agent_id`` is given but no such agent exists.
        RuntimeError: The helper agent could not be created.
    """
    cdf_helper = CDFHelper(client)
    agents, _ = cdf_helper.get_agents()
    existing_ids = {agent.external_id for agent in agents}

    if agent_id:
        if agent_id not in existing_ids:
            raise ValueError(f"Agent '{agent_id}' not found")
        log("INFO", "Using provided agent")
        return agent_id

    external_id = runtime.helper_agent_external_id
    if external_id in existing_ids:
        log("INFO", "Found existing helper agent")
        return external_id

    try:
        configured_model = runtime.default_language_model.strip()
        if configured_model:
            model = configured_model
        else:
            supported_models = cdf_helper.get_supported_model_names()
            if not supported_models:
                raise RuntimeError("No supported language models available")
            model = supported_models[0]

        created_id = cdf_helper.create_agent(
            AgentSpec(
                external_id=external_id,
                name=runtime.helper_agent_name,
                description="AI agent for summarizing operations data.",
                instructions=instructions or runtime.agent_instructions,
                model=model,
                tools=[],
            )
        )
        log("INFO", "Created new helper agent")
        return created_id

    except Exception as e:
        log("ERROR", "Failed to create helper agent", include_traceback=True)
        raise RuntimeError(f"Could not ensure agent exists: {e}") from e
