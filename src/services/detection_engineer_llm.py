# services/detection_engineer_llm.py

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


class DetectionEngineerLLMService(FrameProcessor):
    """
    Custom LLM service that integrates with the Detection Engineer API
    using WebSocket connection to the /chat/voice endpoint.
    """

    def __init__(
        self,
        *,
        api_base_url: str,
        user_id: str,
        conversation_id: str = None,
        account_id: str = None,
        account_type: str = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        # Use /chat/completions for SSE streaming
        self._url = f"{api_base_url.rstrip('/')}/chat/completions"
        self._user_id = user_id
        self._conversation_id = conversation_id
        self._account_id = account_id
        self._account_type = account_type
        self._current_task = None
        self._session = None

    def _get_user_message(self, messages):
        """Extract the last user message from the messages list."""
        for m in reversed(messages):
            if m.get("role") == "user":
                content = m["content"]
                if isinstance(content, str):
                    return content
                if isinstance(content, list):
                    return " ".join(
                        p.get("text", "") for p in content if isinstance(p, dict)
                    )
        return None

    async def _run(self, user_message):
        """
        Connect to Detection Engineer API via SSE and stream the response.
        """
        try:
            logger.info(f"🗣️  [STT → LLM] User said: {user_message}")
            
            if not self._session:
                self._session = aiohttp.ClientSession()
            
            logger.debug(f"Connecting to SSE endpoint: {self._url}")
            
            # Prepare the request payload
            payload = {
                "user_id": self._user_id,
                "message": user_message,
                "conversation_id": self._conversation_id,
                "account_id": self._account_id,
                "account_type": self._account_type,
            }
            
            logger.debug(f"Sending payload: {payload}")
            
            async with self._session.post(
                self._url,
                json=payload,
                headers={"Accept": "text/event-stream"},
            ) as response:
                if response.status != 200:
                    error_text = await response.text()
                    logger.error(f"API error {response.status}: {error_text}")
                    await self.push_frame(LLMFullResponseEndFrame())
                    return

                # Signal start of LLM response
                await self.push_frame(LLMFullResponseStartFrame())
                
                full_response = ""
                token_count = 0

                # Parse SSE stream
                async for line in response.content:
                    decoded = line.decode('utf-8').strip()
                    
                    if not decoded:
                        continue
                    
                    # SSE format: "data: {json}"
                    if decoded.startswith("data: "):
                        data_str = decoded[6:]  # Remove "data: " prefix
                        
                        # Check for stream completion
                        if data_str == "[DONE]":
                            logger.info(f"🤖 [LLM → TTS] Response complete ({token_count} tokens): {full_response}")
                            break
                        
                        try:
                            # Parse OpenAI-compatible chunk
                            chunk = json.loads(data_str)
                            
                            # Extract conversation_id if present and not already set
                            if not self._conversation_id and "conversation_id" in chunk:
                                self._conversation_id = chunk["conversation_id"]
                                logger.info(f"💾 [LLM] Conversation ID received: {self._conversation_id}")
                            
                            content = (
                                chunk.get("choices", [{}])[0]
                                .get("delta", {})
                                .get("content")
                            )
                            
                            if content:
                                token_count += 1
                                full_response += content
                                # Push token as TextFrame for TTS
                                await self.push_frame(TextFrame(content))
                                
                                if token_count == 1:
                                    logger.debug("🚀 [LLM] First token received (TTFB)")
                        
                        except json.JSONDecodeError as e:
                            logger.warning(f"Failed to parse chunk: {e}")
                            continue

                # Signal end of LLM response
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
        """Process frames and handle LLM context/messages."""
        await super().process_frame(frame, direction)

        # Check if this is an LLM context or messages frame
        if isinstance(frame, (LLMContextFrame, LLMMessagesFrame)):
            # Extract messages
            messages = (
                frame.context.messages
                if isinstance(frame, LLMContextFrame)
                else frame.messages
            )
            
            # Get the user message
            user_msg = self._get_user_message(messages)
            if user_msg:
                logger.debug(f"Processing LLM frame with user message: {user_msg}")
                # Run the LLM request asynchronously
                self._current_task = asyncio.create_task(self._run(user_msg))
            else:
                logger.warning("No user message found in frame")
        else:
            # Pass through other frames
            await self.push_frame(frame, direction)

    async def cleanup(self):
        """Cleanup resources."""
        if self._current_task and not self._current_task.done():
            self._current_task.cancel()
        if self._session:
            await self._session.close()
            self._session = None
        await super().cleanup()
