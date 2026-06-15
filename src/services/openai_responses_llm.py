import asyncio
from typing import Any, Mapping, Optional

import httpx
from loguru import logger
from openai import APITimeoutError, AsyncOpenAI, DefaultAsyncHttpxClient
from openai._types import NOT_GIVEN

from pipecat.adapters.services.open_ai_adapter import OpenAILLMAdapter
from pipecat.frames.frames import (
    LLMContextFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMMessagesFrame,
    LLMUpdateSettingsFrame,
)
from pipecat.metrics.metrics import LLMTokenUsage
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.openai_llm_context import OpenAILLMContext, OpenAILLMContextFrame
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.llm_service import LLMService


class OpenAIResponsesLLMService(LLMService):
    """LLM service backed by the OpenAI Responses API.

    This avoids Chat Completions for keys restricted to the Responses endpoint.
    """

    adapter_class = OpenAILLMAdapter

    def __init__(
        self,
        *,
        model: str,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        organization: Optional[str] = None,
        project: Optional[str] = None,
        temperature: Optional[float] = None,
        top_p: Optional[float] = None,
        max_output_tokens: Optional[int] = None,
        extra: Optional[Mapping[str, Any]] = None,
        retry_timeout_secs: float = 5.0,
        retry_on_timeout: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.set_model_name(model)
        self._settings = {
            "temperature": temperature if temperature is not None else NOT_GIVEN,
            "top_p": top_p if top_p is not None else NOT_GIVEN,
            "max_output_tokens": max_output_tokens if max_output_tokens is not None else NOT_GIVEN,
            "extra": dict(extra) if extra else {},
        }
        self._retry_timeout_secs = retry_timeout_secs
        self._retry_on_timeout = retry_on_timeout
        self._client = AsyncOpenAI(
            api_key=api_key,
            base_url=base_url,
            organization=organization,
            project=project,
            http_client=DefaultAsyncHttpxClient(
                limits=httpx.Limits(
                    max_keepalive_connections=100,
                    max_connections=1000,
                    keepalive_expiry=None,
                )
            ),
        )

    def can_generate_metrics(self) -> bool:
        return True

    async def run_inference(
        self, context: LLMContext | OpenAILLMContext, max_tokens: Optional[int] = None
    ) -> Optional[str]:
        params = self._build_request_params(context, stream=False)
        if max_tokens is not None:
            params["max_output_tokens"] = max_tokens
        response = await self._client.responses.create(**params)
        return response.output_text

    async def process_frame(self, frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        context = None
        if isinstance(frame, OpenAILLMContextFrame):
            context = frame.context
        elif isinstance(frame, LLMContextFrame):
            context = frame.context
        elif isinstance(frame, LLMMessagesFrame):
            context = OpenAILLMContext.from_messages(frame.messages)
        elif isinstance(frame, LLMUpdateSettingsFrame):
            await self._update_settings(frame.settings)
        else:
            await self.push_frame(frame, direction)

        if context:
            try:
                await self.push_frame(LLMFullResponseStartFrame())
                await self.start_processing_metrics()
                await self._process_context(context)
            except httpx.TimeoutException as e:
                await self._call_event_handler("on_completion_timeout")
                await self.push_error(error_msg="LLM completion timeout", exception=e)
            except Exception as e:
                await self.push_error(error_msg=f"Error during completion: {e}", exception=e)
            finally:
                await self.stop_processing_metrics()
                await self.push_frame(LLMFullResponseEndFrame())

    def _build_request_params(self, context: LLMContext | OpenAILLMContext, *, stream: bool) -> dict:
        if isinstance(context, OpenAILLMContext):
            context.set_llm_adapter(self.get_llm_adapter())
            messages = context.messages
            tools = context.tools
        else:
            adapter = self.get_llm_adapter()
            params_from_context = adapter.get_llm_invocation_params(context)
            messages = params_from_context["messages"]
            tools = params_from_context["tools"]

        if tools is not NOT_GIVEN and tools:
            logger.warning("Responses API service ignores tools/tool_choice for now")

        params: dict[str, Any] = {
            "model": self.model_name,
            "input": messages,
            "stream": stream,
        }

        if self._settings["temperature"] is not NOT_GIVEN:
            params["temperature"] = self._settings["temperature"]
        if self._settings["top_p"] is not NOT_GIVEN:
            params["top_p"] = self._settings["top_p"]
        if self._settings["max_output_tokens"] is not NOT_GIVEN:
            params["max_output_tokens"] = self._settings["max_output_tokens"]

        params.update(self._settings["extra"])
        return params

    async def _create_response_stream(self, params: dict) -> Any:
        if not self._retry_on_timeout:
            return await self._client.responses.create(**params)

        try:
            return await asyncio.wait_for(
                self._client.responses.create(**params), timeout=self._retry_timeout_secs
            )
        except (APITimeoutError, asyncio.TimeoutError):
            logger.debug(f"{self}: Retrying responses request due to timeout")
            return await self._client.responses.create(**params)

    async def _process_context(self, context: LLMContext | OpenAILLMContext):
        params = self._build_request_params(context, stream=True)
        await self.start_ttfb_metrics()

        stream = await self._create_response_stream(params)
        first_token = True
        try:
            async for event in stream:
                if getattr(event, "type", None) == "response.output_text.delta":
                    if first_token:
                        first_token = False
                        await self.stop_ttfb_metrics()
                    if event.delta:
                        await self._push_llm_text(event.delta)
                elif getattr(event, "type", None) == "response.completed":
                    if first_token:
                        first_token = False
                        await self.stop_ttfb_metrics()
                    usage = getattr(event, "response", None)
                    if usage and usage.usage:
                        usage = usage.usage
                        tokens = LLMTokenUsage(
                            prompt_tokens=usage.input_tokens,
                            completion_tokens=usage.output_tokens,
                            total_tokens=usage.total_tokens,
                            cache_read_input_tokens=getattr(
                                usage.input_tokens_details, "cached_tokens", None
                            ),
                            reasoning_tokens=getattr(
                                usage.output_tokens_details, "reasoning_tokens", None
                            ),
                        )
                        await self.start_llm_usage_metrics(tokens)
        finally:
            if hasattr(stream, "aclose"):
                await stream.aclose()
            elif hasattr(stream, "close"):
                await stream.close()
