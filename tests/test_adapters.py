from __future__ import annotations

import sys
from unittest.mock import MagicMock, patch

import httpx
import pytest

pytest.importorskip("anthropic", reason="anthropic provider extra not installed")
pytest.importorskip("openai", reason="openai provider extra not installed")
pytest.importorskip("cohere", reason="cohere provider extra not installed")
pytest.importorskip("google.genai", reason="google-genai provider extra not installed")
pytest.importorskip("mistralai.client", reason="mistralai provider extra not installed")

from ncp.adapters.anthropic import AnthropicAdapter
from ncp.adapters.base import (
    NCPAdapterConfigurationError,
    NCPAdapterError,
    NCPAdapterResponseError,
    NCPAdapterTimeoutError,
)
from ncp.adapters.cohere import CohereAdapter
from ncp.adapters.gemini import GeminiAdapter
from ncp.adapters.mistral import MistralAdapter
from ncp.adapters.ollama import OllamaAdapter
from ncp.adapters.openai import OpenAIAdapter

NCP_CTX = "You are a helpful assistant."
USER_TURN = "What is the capital of France?"


def _mock_anthropic_msg(text: str, *, usage: MagicMock | None = None) -> MagicMock:
    content_block = MagicMock()
    content_block.type = "text"
    content_block.text = text
    msg = MagicMock()
    msg.content = [content_block]
    if usage is not None:
        msg.usage = usage
    return msg


def _mock_anthropic_usage(
    *,
    input_tokens: int = 10,
    output_tokens: int = 5,
    cache_read_input_tokens: int = 0,
    cache_creation_input_tokens: int = 0,
) -> MagicMock:
    usage = MagicMock()
    usage.input_tokens = input_tokens
    usage.output_tokens = output_tokens
    usage.cache_read_input_tokens = cache_read_input_tokens
    usage.cache_creation_input_tokens = cache_creation_input_tokens
    return usage


# Context with a stable prefix ahead of the every-turn [NCP:BUDGET] block,
# matching ncp/encoder.py's WI-10 block ordering (CONSCIOUS/SUBCONSCIOUS/
# WHISPERS, then BUDGET last).
NCP_CTX_WITH_BUDGET = (
    "[NCP:CONSCIOUS]\nid:agent-1 role:worker ncp_v:1\n\n"
    "[NCP:BUDGET] ctx_used:0.1 elapsed:2s pressure:low"
)


class TestAnthropicAdapter:
    def test_call(self) -> None:
        adapter = AnthropicAdapter(api_key="test-key", model="claude-sonnet-4-20250514")
        with patch.object(adapter._client.messages, "create") as mock_create:
            mock_create.return_value = _mock_anthropic_msg("Paris")
            result = adapter.call(NCP_CTX, USER_TURN)

        assert result == "Paris"
        # NCP_CTX has no [NCP:BUDGET] marker, so this hits the fallback
        # path: the whole string as one cached block (see
        # AnthropicAdapter._split_stable_prefix).
        mock_create.assert_called_once_with(
            model="claude-sonnet-4-20250514",
            max_tokens=4096,
            system=[{"type": "text", "text": NCP_CTX, "cache_control": {"type": "ephemeral"}}],
            messages=[{"role": "user", "content": USER_TURN}],
        )

    def test_call_splits_stable_prefix_from_budget_block(self) -> None:
        adapter = AnthropicAdapter(api_key="test-key", model="claude-sonnet-4-20250514")
        with patch.object(adapter._client.messages, "create") as mock_create:
            mock_create.return_value = _mock_anthropic_msg("Paris")
            adapter.call(NCP_CTX_WITH_BUDGET, USER_TURN)

        kwargs = mock_create.call_args.kwargs
        system_blocks = kwargs["system"]
        assert isinstance(system_blocks, list)
        assert len(system_blocks) == 2

        stable_block, budget_block = system_blocks
        idx = NCP_CTX_WITH_BUDGET.find("[NCP:BUDGET]")
        assert stable_block == {
            "type": "text",
            "text": NCP_CTX_WITH_BUDGET[:idx],
            "cache_control": {"type": "ephemeral"},
        }
        # The volatile budget block must NOT carry cache_control -- caching
        # it would defeat the point, since it changes every turn.
        assert budget_block == {"type": "text", "text": NCP_CTX_WITH_BUDGET[idx:]}
        assert "cache_control" not in budget_block

    def test_call_disables_prompt_caching_when_configured_off(self) -> None:
        adapter = AnthropicAdapter(
            api_key="test-key", model="claude-sonnet-4-20250514", enable_prompt_caching=False
        )
        with patch.object(adapter._client.messages, "create") as mock_create:
            mock_create.return_value = _mock_anthropic_msg("Paris")
            adapter.call(NCP_CTX_WITH_BUDGET, USER_TURN)

        kwargs = mock_create.call_args.kwargs
        assert kwargs["system"] == NCP_CTX_WITH_BUDGET

    def test_call_extracts_cache_write_and_read_usage(self) -> None:
        adapter = AnthropicAdapter(api_key="test-key", model="claude-sonnet-4-20250514")
        usage = _mock_anthropic_usage(
            input_tokens=100,
            output_tokens=20,
            cache_read_input_tokens=50,
            cache_creation_input_tokens=1200,
        )
        with patch.object(adapter._client.messages, "create") as mock_create:
            mock_create.return_value = _mock_anthropic_msg("Paris", usage=usage)
            adapter.call(NCP_CTX_WITH_BUDGET, USER_TURN)

        assert adapter.last_usage is not None
        assert adapter.last_usage.input_tokens == 100
        assert adapter.last_usage.output_tokens == 20
        assert adapter.last_usage.cache_read_tokens == 50
        assert adapter.last_usage.cache_write_tokens == 1200

    def test_stream(self) -> None:
        adapter = AnthropicAdapter(api_key="test-key", model="claude-sonnet-4-20250514")

        def _events() -> object:
            for text in ["Hel", "lo", " Paris"]:
                delta = MagicMock()
                delta.type = "text_delta"
                delta.text = text
                event = MagicMock()
                event.type = "content_block_delta"
                event.delta = delta
                yield event

        class _FakeStream:
            def __iter__(self) -> object:
                return _events()

            def __enter__(self) -> _FakeStream:
                return self

            def __exit__(self, *a: object) -> None:
                pass

        with patch.object(adapter._client.messages, "stream") as mock_stream:
            mock_stream.return_value = _FakeStream()
            result = list(adapter.stream(NCP_CTX, USER_TURN))

        assert result == ["Hel", "lo", " Paris"]

    def test_stream_splits_stable_prefix_from_budget_block(self) -> None:
        adapter = AnthropicAdapter(api_key="test-key", model="claude-sonnet-4-20250514")

        class _FakeStream:
            def __iter__(self) -> object:
                return iter(())

            def __enter__(self) -> _FakeStream:
                return self

            def __exit__(self, *a: object) -> None:
                pass

            def get_final_message(self) -> MagicMock:
                return _mock_anthropic_msg("")

        with patch.object(adapter._client.messages, "stream") as mock_stream:
            mock_stream.return_value = _FakeStream()
            list(adapter.stream(NCP_CTX_WITH_BUDGET, USER_TURN))

        kwargs = mock_stream.call_args.kwargs
        system_blocks = kwargs["system"]
        idx = NCP_CTX_WITH_BUDGET.find("[NCP:BUDGET]")
        assert system_blocks == [
            {
                "type": "text",
                "text": NCP_CTX_WITH_BUDGET[:idx],
                "cache_control": {"type": "ephemeral"},
            },
            {"type": "text", "text": NCP_CTX_WITH_BUDGET[idx:]},
        ]

    def test_stream_wraps_errors_raised_on_manager_entry(self) -> None:
        # anthropic's Messages.stream() only builds a deferred
        # MessageStreamManager; the real HTTP request happens on
        # __enter__(). A provider failure there (auth, rate limit,
        # connection, timeout) must still surface as NCPAdapterError, not
        # a raw anthropic.* exception escaping the adapter's error contract.
        adapter = AnthropicAdapter(api_key="test-key", model="claude-sonnet-4-20250514")

        import anthropic

        class _FailingStreamManager:
            def __enter__(self) -> _FailingStreamManager:
                raise anthropic.APIConnectionError(request=MagicMock())

            def __exit__(self, *a: object) -> bool:
                return False

        with patch.object(adapter._client.messages, "stream") as mock_stream:
            mock_stream.return_value = _FailingStreamManager()
            with pytest.raises(NCPAdapterError, match="Anthropic call failed"):
                list(adapter.stream(NCP_CTX, USER_TURN))

    def test_ctx_window(self) -> None:
        assert AnthropicAdapter(api_key="x").ctx_window == 200000


class TestOpenAIAdapter:
    def test_call(self) -> None:
        adapter = OpenAIAdapter(api_key="test-key")
        choice = MagicMock()
        choice.message.content = "Paris"
        resp = MagicMock()
        resp.choices = [choice]

        with patch.object(adapter._client.chat.completions, "create") as mock_create:
            mock_create.return_value = resp
            result = adapter.call(NCP_CTX, USER_TURN)

        assert result == "Paris"
        mock_create.assert_called_once()
        kwargs = mock_create.call_args[1]
        assert kwargs["model"] == "gpt-4o"
        assert len(kwargs["messages"]) == 2
        assert kwargs["messages"][0]["content"] == NCP_CTX
        assert kwargs["messages"][1]["content"] == USER_TURN

    def test_stream(self) -> None:
        adapter = OpenAIAdapter(api_key="test-key")
        chunks = ["Par", "is"]

        def _chunks() -> object:
            for text in chunks:
                delta = MagicMock()
                delta.content = text
                choice = MagicMock()
                choice.delta = delta
                yield type("Chunk", (), {"choices": [choice]})()

        with patch.object(adapter._client.chat.completions, "create") as mock_create:
            mock_create.return_value = _chunks()
            result = list(adapter.stream(NCP_CTX, USER_TURN))

        assert result == chunks

    def test_ctx_window_default(self) -> None:
        assert OpenAIAdapter(api_key="x").ctx_window == 128000

    def test_ctx_window_known_model(self) -> None:
        adapter = OpenAIAdapter(api_key="x", model="gpt-4.1")
        assert adapter.ctx_window == 1047576


class TestOllamaAdapter:
    def test_call(self) -> None:
        adapter = OllamaAdapter(model="llama3.1")
        choice = MagicMock()
        choice.message.content = "Paris"
        resp = MagicMock()
        resp.choices = [choice]

        with patch.object(adapter._client.chat.completions, "create") as mock_create:
            mock_create.return_value = resp
            result = adapter.call(NCP_CTX, USER_TURN)

        assert result == "Paris"
        mock_create.assert_called_once()
        kwargs = mock_create.call_args[1]
        assert kwargs["model"] == "llama3.1"

    def test_stream_raises(self) -> None:
        adapter = OllamaAdapter()
        with pytest.raises(NotImplementedError):
            list(adapter.stream(NCP_CTX, USER_TURN))

    def test_ctx_window(self) -> None:
        assert OllamaAdapter().ctx_window == 8192


class TestGeminiAdapter:
    @pytest.fixture(autouse=True)
    def _mock_google_genai(self):
        mock_genai = MagicMock()
        mock_google = MagicMock()
        mock_google.genai = mock_genai
        with patch.dict(sys.modules, {"google": mock_google, "google.genai": mock_genai}):
            yield mock_genai

    def test_call(self) -> None:
        adapter = GeminiAdapter(api_key="test-key", model="gemini-2.0-flash")
        resp = MagicMock()
        resp.text = "Paris"

        with patch.object(adapter._client.models, "generate_content", return_value=resp) as mock_gen:
            result = adapter.call(NCP_CTX, USER_TURN)

        assert result == "Paris"
        mock_gen.assert_called_once()
        _, kwargs = mock_gen.call_args
        assert kwargs["model"] == "gemini-2.0-flash"
        assert NCP_CTX in kwargs["contents"]
        assert USER_TURN in kwargs["contents"]

    def test_stream_raises(self) -> None:
        adapter = GeminiAdapter(api_key="test-key")
        with pytest.raises(NotImplementedError):
            list(adapter.stream(NCP_CTX, USER_TURN))

    def test_ctx_window(self) -> None:
        assert GeminiAdapter(api_key="x").ctx_window == 1000000


class TestMistralAdapter:
    def test_call(self) -> None:
        adapter = MistralAdapter(api_key="test-key", model="mistral-large-latest")
        choice = MagicMock()
        choice.message.content = "Paris"
        resp = MagicMock()
        resp.choices = [choice]

        with patch.object(adapter._client.chat, "complete") as mock_complete:
            mock_complete.return_value = resp
            result = adapter.call(NCP_CTX, USER_TURN)

        assert result == "Paris"
        mock_complete.assert_called_once()
        kwargs = mock_complete.call_args[1]
        assert kwargs["model"] == "mistral-large-latest"

    def test_stream_raises(self) -> None:
        adapter = MistralAdapter(api_key="x")
        with pytest.raises(NotImplementedError):
            list(adapter.stream(NCP_CTX, USER_TURN))

    def test_ctx_window(self) -> None:
        assert MistralAdapter(api_key="x").ctx_window == 128000


class TestCohereAdapter:
    def test_call(self) -> None:
        adapter = CohereAdapter(api_key="test-key", model="command-a-03-2025")
        resp = MagicMock()
        resp.text = "Paris"

        with patch.object(adapter._client, "chat") as mock_chat:
            mock_chat.return_value = resp
            result = adapter.call(NCP_CTX, USER_TURN)

        assert result == "Paris"
        mock_chat.assert_called_once()
        kwargs = mock_chat.call_args[1]
        assert kwargs["model"] == "command-a-03-2025"

    def test_stream_raises(self) -> None:
        adapter = CohereAdapter(api_key="x")
        with pytest.raises(NotImplementedError):
            list(adapter.stream(NCP_CTX, USER_TURN))

    def test_ctx_window(self) -> None:
        assert CohereAdapter(api_key="x").ctx_window == 128000


class TestGoldenContextParity:
    """Parity check 1: same context + user turn gives a clean response on all 6."""

    GOLDEN_CTX = "You are a geography expert. Answer concisely in one word."
    GOLDEN_TURN = "Capital of France?"

    def test_anthropic(self) -> None:
        adapter = AnthropicAdapter(api_key="test-key")
        with patch.object(adapter._client.messages, "create") as mock_create:
            mock_create.return_value = _mock_anthropic_msg("Paris")
            result = adapter.call(self.GOLDEN_CTX, self.GOLDEN_TURN)
        assert isinstance(result, str)
        assert len(result) > 0

    def test_openai(self) -> None:
        adapter = OpenAIAdapter(api_key="test-key")
        choice = MagicMock()
        choice.message.content = "Paris"
        resp = MagicMock()
        resp.choices = [choice]

        with patch.object(adapter._client.chat.completions, "create") as mock_create:
            mock_create.return_value = resp
            result = adapter.call(self.GOLDEN_CTX, self.GOLDEN_TURN)
        assert isinstance(result, str)
        assert len(result) > 0

    def test_ollama(self) -> None:
        adapter = OllamaAdapter()
        choice = MagicMock()
        choice.message.content = "Paris"
        resp = MagicMock()
        resp.choices = [choice]

        with patch.object(adapter._client.chat.completions, "create") as mock_create:
            mock_create.return_value = resp
            result = adapter.call(self.GOLDEN_CTX, self.GOLDEN_TURN)
        assert isinstance(result, str)
        assert len(result) > 0

    def test_gemini(self) -> None:
        mock_genai = MagicMock()
        mock_google = MagicMock()
        mock_google.genai = mock_genai
        with patch.dict(sys.modules, {"google": mock_google, "google.genai": mock_genai}):
            adapter = GeminiAdapter(api_key="test-key")
        resp = MagicMock()
        resp.text = "Paris"

        with patch.object(adapter._client.models, "generate_content", return_value=resp):
            result = adapter.call(self.GOLDEN_CTX, self.GOLDEN_TURN)
        assert isinstance(result, str)
        assert len(result) > 0

    def test_mistral(self) -> None:
        adapter = MistralAdapter(api_key="test-key")
        choice = MagicMock()
        choice.message.content = "Paris"
        resp = MagicMock()
        resp.choices = [choice]

        with patch.object(adapter._client.chat, "complete") as mock_complete:
            mock_complete.return_value = resp
            result = adapter.call(self.GOLDEN_CTX, self.GOLDEN_TURN)
        assert isinstance(result, str)
        assert len(result) > 0

    def test_cohere(self) -> None:
        adapter = CohereAdapter(api_key="test-key")
        resp = MagicMock()
        resp.text = "Paris"

        with patch.object(adapter._client, "chat") as mock_chat:
            mock_chat.return_value = resp
            result = adapter.call(self.GOLDEN_CTX, self.GOLDEN_TURN)
        assert isinstance(result, str)
        assert len(result) > 0


class TestErrorSemantics:
    """Parity check 4: adapter handles errors gracefully."""

    def test_openai_timeout_raises(self) -> None:
        adapter = OpenAIAdapter(api_key="test-key")
        with patch.object(adapter._client.chat.completions, "create") as mock_create:
            import openai

            mock_create.side_effect = openai.APITimeoutError(request=httpx.Request("POST", "https://example.invalid"))
            with pytest.raises(NCPAdapterTimeoutError, match="OpenAI timed out"):
                adapter.call(NCP_CTX, USER_TURN)

    def test_anthropic_timeout_raises(self) -> None:
        adapter = AnthropicAdapter(api_key="test-key")
        with patch.object(adapter._client.messages, "create") as mock_create:
            import anthropic

            mock_create.side_effect = anthropic.APITimeoutError("timed out")
            with pytest.raises(NCPAdapterTimeoutError, match="Anthropic timed out"):
                adapter.call(NCP_CTX, USER_TURN)

    def test_anthropic_stream_timeout_raises(self) -> None:
        # Regression: stream()'s real network call happens inside the
        # ``with`` block, not the ``.stream()`` builder call — a timeout
        # there must still map to NCPAdapterTimeoutError like call() does.
        adapter = AnthropicAdapter(api_key="test-key")
        import anthropic

        class _TimingOutStreamManager:
            def __enter__(self) -> _TimingOutStreamManager:
                raise anthropic.APITimeoutError(request=MagicMock())

            def __exit__(self, *a: object) -> bool:
                return False

        with patch.object(adapter._client.messages, "stream") as mock_stream:
            mock_stream.return_value = _TimingOutStreamManager()
            with pytest.raises(NCPAdapterTimeoutError, match="Anthropic timed out"):
                list(adapter.stream(NCP_CTX, USER_TURN))

    def test_ollama_timeout_raises(self) -> None:
        adapter = OllamaAdapter()
        with patch.object(adapter._client.chat.completions, "create") as mock_create:
            import openai

            mock_create.side_effect = openai.APITimeoutError(request=httpx.Request("POST", "https://example.invalid"))
            with pytest.raises(NCPAdapterTimeoutError, match="Ollama timed out"):
                adapter.call(NCP_CTX, USER_TURN)

    def test_gemini_timeout_raises(self) -> None:
        mock_genai = MagicMock()
        mock_google = MagicMock()
        mock_google.genai = mock_genai
        with patch.dict(sys.modules, {"google": mock_google, "google.genai": mock_genai}):
            adapter = GeminiAdapter(api_key="test-key")
        with patch.object(adapter._client.models, "generate_content", side_effect=TimeoutError("timed out")):
            with pytest.raises(NCPAdapterTimeoutError, match="Gemini timed out"):
                adapter.call(NCP_CTX, USER_TURN)

    def test_mistral_timeout_raises(self) -> None:
        adapter = MistralAdapter(api_key="test-key")
        with patch.object(adapter._client.chat, "complete") as mock_complete:
            mock_complete.side_effect = TimeoutError("timed out")
            with pytest.raises(NCPAdapterTimeoutError, match="Mistral timed out"):
                adapter.call(NCP_CTX, USER_TURN)

    def test_cohere_timeout_raises(self) -> None:
        adapter = CohereAdapter(api_key="test-key")
        with patch.object(adapter._client, "chat") as mock_chat:
            mock_chat.side_effect = TimeoutError("timed out")
            with pytest.raises(NCPAdapterTimeoutError, match="Cohere timed out"):
                adapter.call(NCP_CTX, USER_TURN)

    def test_openai_empty_response_raises_adapter_response_error(self) -> None:
        adapter = OpenAIAdapter(api_key="test-key")
        choice = MagicMock()
        choice.message.content = None
        resp = MagicMock()
        resp.choices = [choice]

        with patch.object(adapter._client.chat.completions, "create") as mock_create:
            mock_create.return_value = resp
            with pytest.raises(NCPAdapterResponseError, match="empty text response"):
                adapter.call(NCP_CTX, USER_TURN)

    def test_openai_missing_api_key_raises_configuration_error(self) -> None:
        with pytest.raises(NCPAdapterConfigurationError, match="OPENAI_API_KEY"):
            OpenAIAdapter(api_key="")

    def test_cohere_wraps_non_timeout_provider_error(self) -> None:
        adapter = CohereAdapter(api_key="test-key")
        with patch.object(adapter._client, "chat") as mock_chat:
            mock_chat.side_effect = RuntimeError("provider boom")
            with pytest.raises(NCPAdapterError, match="Cohere call failed"):
                adapter.call(NCP_CTX, USER_TURN)
