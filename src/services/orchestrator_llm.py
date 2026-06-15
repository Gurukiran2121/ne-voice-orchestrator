# services/orchestrator_llm.py

import json
import asyncio
import aiohttp
from loguru import logger

from pipecat.frames.frames import (
    Frame,
    TextFrame,
    LLMFullResponseStartFrame,
    LLMFullResponseEndFrame,
    LLMContextFrame,
    LLMMessagesFrame,
)
from pipecat.processors.frame_processor import FrameProcessor, FrameDirection


class OrchestratorLLMService(FrameProcessor):
    """
    Custom LLM service that integrates with the Orchestrator API
    using SSE streaming via /chat/stream endpoint.
    Conversation history is managed server-side via conversation_id.
    """

    def __init__(
        self,
        *,
        api_base_url: str,
        user_id: str,
        customer_id: str = "default_customer",
        conversation_id: str = None,
        voice_mode: bool = True,
        auth_token: str = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self._url = f"{api_base_url.rstrip('/')}/chat/stream"
        self._user_id = user_id
        self._customer_id = customer_id
        self._conversation_id = conversation_id
        self._voice_mode = voice_mode
        self._auth_token = auth_token
        self._current_task = None
        # Pre-create session with connection pooling for faster requests
        connector = aiohttp.TCPConnector(
            keepalive_timeout=300,
            limit=5,
            enable_cleanup_closed=True,
        )
        self._session = aiohttp.ClientSession(connector=connector)
        self._headers = {"Accept": "text/event-stream"}
        if self._auth_token:
            self._headers["Authorization"] = f"Bearer {self._auth_token}"

    async def _run(self, user_message):
        """
        Connect to Orchestrator API and stream the response.
        Response format: newline-delimited JSON separated by <END_OF_JSON>.
        """
        try:
            logger.info(f"🗣️  [STT → LLM] User said: {user_message}")

            payload = {
                "user_id": self._user_id,
                "customer_id": self._customer_id,
                "conversation_id": self._conversation_id,
                "message": user_message,
                "voice_mode": self._voice_mode,
            }

            async with self._session.post(
                self._url,
                json=payload,
                headers=self._headers,
            ) as response:
                if response.status != 200:
                    error_text = await response.text()
                    logger.error(f"API error {response.status}: {error_text}")
                    await self.push_frame(LLMFullResponseEndFrame())
                    return

                await self.push_frame(LLMFullResponseStartFrame())

                full_response = ""
                token_count = 0
                buffer = ""

                async for raw_chunk in response.content.iter_any():
                    buffer += raw_chunk.decode("utf-8")

                    # Split on <END_OF_JSON> delimiter
                    while "<END_OF_JSON>" in buffer:
                        json_str, buffer = buffer.split("<END_OF_JSON>", 1)
                        json_str = json_str.strip()
                        if not json_str:
                            continue

                        try:
                            event = json.loads(json_str)
                        except json.JSONDecodeError as e:
                            logger.warning(f"Failed to parse chunk: {e}")
                            continue

                        event_type = event.get("event_type")

                        # Capture conversation/thread ID from the first event
                        if not self._conversation_id and event.get("thread_id"):
                            self._conversation_id = event["thread_id"]
                            logger.info(f"💾 [LLM] Conversation ID received: {self._conversation_id}")

                        if event_type == "token":
                            token = event.get("token")
                            if token:
                                token_count += 1
                                full_response += token
                                await self.push_frame(TextFrame(token))

                                if token_count == 1:
                                    logger.debug("🚀 [LLM] First token received (TTFB)")

                        elif event_type == "done":
                            logger.info(f"🤖 [LLM → TTS] Response complete ({token_count} tokens): {full_response}")
                            break

                await self.push_frame(LLMFullResponseEndFrame())

                if full_response:
                    logger.info(f"🔊 [TTS] Synthesizing {len(full_response)} characters")

        except aiohttp.ClientError as e:
            logger.error(f"HTTP error: {e}")
            await self.push_frame(LLMFullResponseEndFrame())
        except Exception as e:
            logger.exception(f"LLM error: {e}")
            await self.push_frame(LLMFullResponseEndFrame())

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        """Process frames — just forward the user's utterance to the orchestrator API."""
        await super().process_frame(frame, direction)

        if isinstance(frame, (LLMContextFrame, LLMMessagesFrame)):
            messages = (
                frame.context.messages
                if isinstance(frame, LLMContextFrame)
                else frame.messages
            )
            # Just grab the latest user utterance; conversation history is managed server-side
            user_msg = next(
                (
                    m["content"] if isinstance(m["content"], str)
                    else " ".join(p.get("text", "") for p in m["content"] if isinstance(p, dict))
                    for m in reversed(messages)
                    if m.get("role") == "user"
                ),
                None,
            )
            if user_msg:
                self._current_task = asyncio.create_task(self._run(user_msg))
            else:
                logger.warning("No user message found in frame")
        else:
            await self.push_frame(frame, direction)

    async def cleanup(self):
        """Cleanup resources."""
        if self._current_task and not self._current_task.done():
            self._current_task.cancel()
        if self._session:
            await self._session.close()
            self._session = None
        await super().cleanup()
