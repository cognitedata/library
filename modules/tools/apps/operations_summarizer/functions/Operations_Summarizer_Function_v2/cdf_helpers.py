"""
CDF helper classes and functions for Operations Summarizer v2.
"""

from dataclasses import dataclass
from typing import Any

from cognite.client import CogniteClient
from cognite.client.data_classes.agents import AgentList, AgentUpsert, Message
from cognite.client.data_classes.data_modeling import SpaceApply
from cognite.client.exceptions import CogniteAPIError
from logging_utils import log


@dataclass(frozen=True)
class AgentSpec:
    external_id: str
    name: str
    description: str
    instructions: str
    model: str
    tools: list[dict[str, object]] | None = None


class CDFHelper:
    """Helper class for CDF agent management and AI API interactions."""

    def __init__(self, client: CogniteClient):
        self.client = client

    def get_agents(self) -> tuple[AgentList, list[str]]:
        try:
            agents = self.client.agents.list()
            return agents, []
        except Exception:
            log("ERROR", "Error getting agents", include_traceback=True)
            return AgentList([]), []

    def get_supported_model_names(self) -> list[str]:
        try:
            url = f"/api/v1/projects/{self.client.config.project}/ai/services/availability"
            resp = self.client.get(url)
            resp.raise_for_status()
            data = resp.json()
            return sorted([lm["name"] for lm in data["languageModels"]])
        except Exception:
            log("ERROR", "Error getting supported models", include_traceback=True)
            return ["azure/gpt-4.1", "azure/gpt-4.1-mini"]

    def create_agent(self, spec: AgentSpec) -> str:
        try:
            agent = AgentUpsert(
                external_id=spec.external_id,
                name=spec.name,
                description=spec.description,
                instructions=spec.instructions,
                model=spec.model,
                tools=spec.tools or [],
            )
            created_agent = self.client.agents.upsert(agents=agent)
            log("INFO", "Created agent")
            return created_agent.external_id
        except Exception:
            log("ERROR", "Error creating agent", include_traceback=True)
            raise

    def agent_chat(self, external_id: str, messages: list[Any]) -> Any:
        sdk_messages = [_to_sdk_message(m) for m in messages]
        return self.client.agents.chat(agent_external_id=external_id, messages=sdk_messages)


def _to_sdk_message(message: Message | dict) -> Message:
    """Accept either an SDK Message or the legacy {content: {text}} dict."""
    if isinstance(message, Message):
        return message
    return Message(content=message["content"]["text"])


def ensure_space_exists(client: CogniteClient, space: str) -> bool:
    """Check if a space exists and create it only when missing (404 or empty retrieve)."""
    try:
        existing = client.data_modeling.spaces.retrieve(space)
        if existing:
            log("INFO", "Space already exists")
            return True
    except CogniteAPIError as exc:
        if exc.code != 404:
            log("ERROR", f"Space lookup failed with status {exc.code}", include_traceback=True)
            raise
        log("INFO", "Space not found (404); attempting to create it")

    try:
        client.data_modeling.spaces.apply(
            SpaceApply(
                space=space,
                name=space,
                description="Space for storing operation summaries",
            )
        )
        log("INFO", "Created space")
        return True
    except CogniteAPIError:
        log("ERROR", "Error creating space", include_traceback=True)
        raise
