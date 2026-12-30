"""Conversation projections used by graph request nodes."""

from __future__ import annotations

from typing import Sequence

from langchain_core.messages import BaseMessage, HumanMessage

from origintracer_agent.conversation_context import (
    recent_conversation_context,
)
from origintracer_agent.state import InvestigationState


def _message_text(message: BaseMessage) -> str:
    """
    Return readable text from a message with either string or block content.
    """
    content = message.content
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        return "\n".join(
            str(block.get("text", ""))
            for block in content
            if isinstance(block, dict)
            and block.get("type") == "text"
        ).strip()
    return str(content).strip()


def _latest_human_message(
    messages: Sequence[BaseMessage],
) -> HumanMessage | None:
    """Find the latest user message in a checkpointed conversation."""
    for message in reversed(messages):
        if isinstance(message, HumanMessage):
            return message
    return None


def _recent_classifier_context(
    messages: Sequence[BaseMessage], latest: HumanMessage
) -> list[dict[str, str]]:
    """Keep classifier history bounded while retaining older user context."""
    return recent_conversation_context(
        messages, exclude_message=latest
    )


def _latest_investigation_question(
    state: InvestigationState,
) -> str:
    """Return the latest request in the saved investigation, if any."""
    questions = state.get("questions", [])
    return str(questions[-1]) if questions else ""


def _previous_investigation_question(
    state: InvestigationState,
) -> str:
    """Return the previous request within the active investigation."""
    questions = state.get("questions", [])
    return str(questions[-2]) if len(questions) > 1 else ""
