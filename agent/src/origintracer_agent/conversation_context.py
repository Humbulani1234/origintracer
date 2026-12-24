from __future__ import annotations

from collections.abc import Sequence

from langchain_core.messages import (
    AIMessage,
    BaseMessage,
    HumanMessage,
)
from langchain_core.messages.utils import trim_messages

_RECENT_MESSAGE_LIMIT = 8
_RECENT_TOKEN_BUDGET = 2_200
_EARLIER_USER_TURN_LIMIT = 3
_EARLIER_USER_TURN_CHAR_LIMIT = 1_200
_EARLIER_USER_CONTEXT_CHAR_BUDGET = 3_600
_RECENT_MESSAGE_CHAR_LIMIT = 4_800


def recent_conversation_context(
    messages: Sequence[BaseMessage],
    *,
    exclude_message: BaseMessage | None = None,
) -> list[dict[str, str]]:
    """Build bounded same-thread context while retaining older user intent.

    LangGraph checkpoints retain the complete transcript. This projection
    gives model calls a token-bounded recent window plus the opening request
    and up to two earlier user turns that may contain clarifications.
    """
    rows: list[tuple[int, str, str]] = []
    for index, message in enumerate(messages):
        if message is exclude_message:
            break
        if isinstance(message, HumanMessage):
            role = "user"
        elif (
            isinstance(message, AIMessage)
            and not message.tool_calls
        ):
            role = "assistant"
        else:
            continue
        text = _message_text(message)
        if text:
            rows.append((index, role, text))

    if not rows:
        return []

    recent_rows = rows[-_RECENT_MESSAGE_LIMIT:]
    recent_messages = [
        (HumanMessage if role == "user" else AIMessage)(
            content=_clip_text(text, _RECENT_MESSAGE_CHAR_LIMIT),
            id=f"origintracer-context-{index}",
        )
        for index, role, text in recent_rows
    ]
    bounded_recent = trim_messages(
        recent_messages,
        max_tokens=_RECENT_TOKEN_BUDGET,
        token_counter="approximate",
        strategy="last",
        start_on="human",
    )
    recent_indices = {
        int(message.id.removeprefix("origintracer-context-"))
        for message in bounded_recent
        if isinstance(message.id, str)
        and message.id.startswith("origintracer-context-")
    }

    earlier_users = [
        row
        for row in rows
        if row[0] not in recent_indices and row[1] == "user"
    ]
    opening_user = next(
        (row for row in rows if row[1] == "user"), None
    )
    important_earlier: list[tuple[int, str, str]] = []
    if opening_user and opening_user[0] not in recent_indices:
        important_earlier.append(opening_user)
    important_earlier.extend(
        row
        for row in earlier_users[-2:]
        if row[0] != (opening_user[0] if opening_user else None)
    )
    important_earlier = sorted(
        {row[0]: row for row in important_earlier}.values(),
        key=lambda row: row[0],
    )[:_EARLIER_USER_TURN_LIMIT]

    earlier_context: list[dict[str, str]] = []
    remaining_chars = _EARLIER_USER_CONTEXT_CHAR_BUDGET
    for _, role, text in important_earlier:
        if remaining_chars <= 0:
            break
        char_limit = min(
            _EARLIER_USER_TURN_CHAR_LIMIT, remaining_chars
        )
        clipped = _clip_text(text, char_limit)
        earlier_context.append(
            {"role": role, "content": clipped}
        )
        remaining_chars -= len(clipped)

    recent_context = [
        {
            "role": (
                "user"
                if isinstance(message, HumanMessage)
                else "assistant"
            ),
            "content": _message_text(message),
        }
        for message in bounded_recent
    ]
    return earlier_context + recent_context


def _message_text(message: BaseMessage) -> str:
    """Return readable text without serializing multimodal payloads."""
    content = message.content
    if isinstance(content, str):
        return " ".join(content.split())
    if isinstance(content, list):
        parts = [
            block.get("text", "")
            for block in content
            if isinstance(block, dict)
            and isinstance(block.get("text"), str)
        ]
        return " ".join(" ".join(parts).split())
    return ""


def _clip_text(text: str, max_chars: int) -> str:
    """Keep both ends of a long turn within its character budget."""
    marker = "\n[…middle omitted…]\n"
    if len(text) <= max_chars:
        return text
    available = max(0, max_chars - len(marker))
    if available == 0:
        return text[:max_chars]
    head_chars = available // 2
    tail_chars = available - head_chars
    return text[:head_chars] + marker + text[-tail_chars:]
