"""Haiku 5.5 thinks by default; plain-text calls must turn it off."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from clear_pipeline.providers.llm import AnthropicProvider


@pytest.mark.parametrize(
    ("model", "expected"),
    [("claude-haiku-5-5", {"type": "disabled"}), ("claude-sonnet-4-6", None)],
)
def test_complete_text_thinking_setting(model, expected):
    provider = AnthropicProvider(role="context", model=model, api_key="k")
    provider._client = MagicMock()
    provider._client.messages.create.return_value = SimpleNamespace(
        content=[SimpleNamespace(type="text", text="prefix")],
        usage=SimpleNamespace(input_tokens=1, output_tokens=1),
        stop_reason="end_turn",
    )

    assert provider.complete_text(system="s", user="u", max_tokens=200) == "prefix"
    assert provider._client.messages.create.call_args.kwargs.get("thinking") == expected
