"""
Podcast script generation via CDF AI agent.

Sends the operations summary to the Podcast Script Generator agent and
returns the spoken-word script suitable for TTS.
"""

import re
from typing import Any

import config
from cdf_helpers import CDFHelper
from cognite.client.data_classes.agents import Message, TextContent
from logging_utils import log
from utils import UNTRUSTED_DATA_INSTRUCTION, wrap_untrusted_data

_SPEAKER_PREFIX_RE = re.compile(
    r"^[ \t]*[\*_\[]*"
    r"(?:podcast\s+host|co-?host|host|narrator|speaker(?:\s+\d+)?|announcer|presenter|voice[\s-]?over)"
    r"[\*_\]]*\s*:\s*[\*_]*[ \t]*",
    re.IGNORECASE | re.MULTILINE,
)


def strip_speaker_prefixes(script: str) -> str:
    """Remove leading speaker labels (e.g. ``Host:``, ``**Narrator:**``) from script lines."""
    return _SPEAKER_PREFIX_RE.sub("", script).strip()


def extract_ai_content(response: Any) -> str:
    """Extract text content from a CDF agent chat response.

    Handles AgentChatResponse SDK objects via the text_ property,
    with a fallback for legacy dict-shaped responses.
    """
    if not response:
        return ""

    if isinstance(response, str):
        return response

    # SDK AgentChatResponse — text is a convenience property returning str | None
    if hasattr(response, "text"):
        return response.text or ""

    # Legacy dict fallback
    if isinstance(response, dict):
        resp_block = response.get("response")
        if resp_block and isinstance(resp_block, dict):
            messages = resp_block.get("messages", [])
            if messages:
                content = messages[0].get("content")
                if isinstance(content, str):
                    return content
                if isinstance(content, dict) and "text" in content:
                    return content["text"]

        choices = response.get("choices", [])
        if choices:
            msg = choices[0].get("message", {})
            if isinstance(msg.get("content"), str):
                return msg["content"]

    return ""


def ensure_podcast_agent(
    cdf_helper: CDFHelper,
    agent_id: str | None = None,
    instructions: str | None = None,
) -> str:
    """Resolve the podcast agent strictly by configured external ID.

    Uses ``agent_id`` when provided, otherwise ``config.runtime.helper_agent_external_id``.
    Never looks up agents by name and never auto-creates agents.

    Args:
        cdf_helper: CDF helper wrapping the Cognite client.
        agent_id: Optional explicit agent external ID.
        instructions: Unused; retained for call-site compatibility.

    Returns:
        The resolved agent's external ID.

    Raises:
        ValueError: No external ID is configured or the agent does not exist.
    """
    _ = instructions
    target_id = (agent_id or config.runtime.helper_agent_external_id or "").strip()
    if not target_id:
        raise ValueError("Podcast agent external ID is not configured")

    agents, _ = cdf_helper.get_agents()
    existing_ids = {agent.external_id for agent in agents}
    if target_id not in existing_ids:
        raise ValueError(f"Podcast agent '{target_id}' not found")

    log("INFO", "Using configured podcast agent")
    return target_id


def generate_podcast_script(
    cdf_helper: CDFHelper,
    agent_id: str,
    summary_markdown: str,
) -> str:
    """Send an operations summary to the podcast agent and return the script."""
    wrapped_summary = wrap_untrusted_data(summary_markdown)
    prompt = (
        f"{UNTRUSTED_DATA_INSTRUCTION}\n\n"
        "Here is the operations summary. Rewrite it as a spoken podcast script.\n"
        "Output ONLY the spoken words — do not include speaker labels or prefixes "
        'such as "Host:", "Narrator:", or "Speaker:".\n\n'
        f"{wrapped_summary}"
    )

    response = cdf_helper.agent_chat(
        agent_id,
        [
            Message(content=TextContent(text=prompt)),
        ],
    )

    script = strip_speaker_prefixes(extract_ai_content(response))
    if not script:
        raise RuntimeError("Podcast agent returned an empty script")

    return script
