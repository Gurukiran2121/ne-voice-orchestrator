# pipeline/builder.py

import os
from loguru import logger
from pipecat.pipeline.pipeline import Pipeline
from pipecat.frames.frames import LLMRunFrame, TextFrame
from pipecat.processors.audio.audio_buffer_processor import AudioBufferProcessor
from pipecat.processors.aggregators.sentence import SentenceAggregator

from pipeline.context import create_llm_context


from services.detection_engineer_llm import DetectionEngineerLLMService
from services.orchestrator_llm import OrchestratorLLMService



def get_stt_service(stt_name: str | None):
    stt_name = (stt_name or "openai").lower()
    
    if stt_name == "openai":
        from pipecat.services.openai.stt import OpenAIRealtimeSTTService
        
        return OpenAIRealtimeSTTService(
            api_key=os.getenv("OPENAI_API_KEY"),
            noise_reduction="near_field",
            model="gpt-4o-transcribe"
        )
        

    if stt_name == "elevenlabs":
        from pipecat.services.elevenlabs.stt import ElevenLabsRealtimeSTTService

        stt_params = ElevenLabsRealtimeSTTService.InputParams(
            language_code="eng",
        )

        return ElevenLabsRealtimeSTTService(
            api_key=os.getenv("ELEVENLABS_API_KEY"),
            model="scribe_v2_realtime",
            params=stt_params,
        )

    raise ValueError(f"Unsupported STT service: {stt_name}")

def get_tts_service(tts_name: str | None):
    tts_name = (tts_name or "openai").lower()
    
    
    if tts_name == "openai":
        from pipecat.services.openai.tts import OpenAITTSService
        
        return OpenAITTSService(
            api_key=os.getenv("OPENAI_API_KEY"),
            voice="coral",
            model="gpt-4o-mini-tts",
            params=OpenAITTSService.InputParams(
                instructions="Speak in a warm, friendly tone with moderate pacing.",
                speed=1.3,
            )
        )


    if tts_name == "elevenlabs":
        from pipecat.services.elevenlabs.tts import ElevenLabsTTSService

        return ElevenLabsTTSService(
            api_key=os.getenv("ELEVENLABS_API_KEY"),
            voice_id="21m00Tcm4TlvDq8ikWAM",
        )

    raise ValueError(f"Unsupported TTS service: {tts_name}")

def create_services(stt_name: str | None = None, tts_name: str | None = None):
    """
    Initialize STT and TTS services once.
    These will be shared across bot instances to speed up connection time.
    LLM service is created per-connection with dynamic user/conversation IDs.
    """

    stt = get_stt_service(stt_name)
    tts = get_tts_service(tts_name)

    return stt, tts

def get_llm_service(llm_name : str | None, user_id: str = None, conversation_id: str = None):
    llm_name = (llm_name or "openai").lower()
    
    if llm_name == "openai":
        from services.openai_responses_llm import OpenAIResponsesLLMService

        key_tail = (os.getenv("OPENAI_API_KEY") or "")[-4:]
        logger.info(
            "OpenAI Responses LLM config: model={} key_tail={} project={} org={} base_url={}",
            "gpt-5.4",
            key_tail or "missing",
            os.getenv("OPENAI_PROJECT") or "unset",
            os.getenv("OPENAI_ORG") or "unset",
            os.getenv("OPENAI_BASE_URL") or "unset",
        )
        return OpenAIResponsesLLMService(
            api_key=os.getenv("OPENAI_API_KEY"),
            base_url=os.getenv("OPENAI_BASE_URL"),
            organization=os.getenv("OPENAI_ORG"),
            project=os.getenv("OPENAI_PROJECT"),
            model="gpt-5.4",
            temperature=0.2,
            max_output_tokens=400,
        )

    if llm_name == "orchestrator":
        return OrchestratorLLMService(
            api_base_url="https://apis-dev.netenrich.com/ric/v1/multi-agent/orchestrator",
            user_id=user_id or "default-user",
            customer_id="default_customer",
            conversation_id=conversation_id,
            voice_mode=True,
            auth_token="eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6IjF2dGlueHd5Sk5QRTZxNnB2Y0VOLSJ9.eyJlLW1haWwiOiJndXJ1a2lyYW4uc25AbmV0ZW5yaWNoLmNvbSIsImFjY291bnRfdHlwZSI6InNlcnZpY2VfcHJvdmlkZXIiLCJhY2NvdW50X2lkIjoiRVBJQ0lELTU3LTMyMDE4ODIxNzMiLCJwcm9maWxlX2lkIjoiZDcxNjdjYmYtNzExMi00MjAxLWI5OTQtOGVmMWU4Y2E1Nzc4Iiwicm9sZSI6Imdsb2JhbF9hZG1pbiIsInVzZXJfbmFtZSI6Ikd1cnVraXJhbiBTTiIsImlzcyI6Imh0dHBzOi8vcmVhbC1kZXYudXMuYXV0aDAuY29tLyIsInN1YiI6ImptZmJ4SGExYUVZeElHRjkwZHBEcEZwYmx0VU1YcXJxQGNsaWVudHMiLCJhdWQiOiJodHRwczovL2FwaXMtZGV2Lm5ldGVucmljaC5jb20iLCJpYXQiOjE3NzUzNzE0MjksImV4cCI6MTc3NTQ1NzgyOSwiZ3R5IjoiY2xpZW50LWNyZWRlbnRpYWxzIiwiYXpwIjoiam1mYnhIYTFhRVl4SUdGOTBkcERwRnBibHRVTVhxcnEiLCJwZXJtaXNzaW9ucyI6W119.GXVckgR8U7GP0L4ZalHx3ZR5_hUy6DpHdyJBqDzRAulhtsH7yPiSFt4OP2I16gaqnVo3Lryosg3Ke4gJxmt6qkpcRTythK640erIyKEcnKr7bF7UJ0l8F_piqHCIvmfjSToVwSNtGGGT67VOpMEZ-8ZEUxR3hx6u2GB3WnBqwbtLcNHghggJyj2nBUBi5W8mhPLwR-01HYqc667xe6tMRKE3qu0sruOvmJFtDd-v59veHDda59BQAGbAPJSvtzf8IVFe36R0R7m2BPHD-ZEwLsZi_tm0HXNY_pNruB-qEcsGbBD6mes6rUckvckwql_wQKrIj_JD487rAibl5AsM7A",
        )

def create_llm_service(user_id: str, conversation_id: str = None):
    """
    Create a Detection Engineer LLM service instance with dynamic user and conversation IDs.
    This is called per-connection with values provided by the client.
    conversation_id is optional on first connection and will be set by backend after first request.
    """
    llm = DetectionEngineerLLMService(
        api_base_url=os.getenv(
            "DETECTION_ENGINEER_API_URL", 
            "http://localhost:8001/api/v1/detection-engineer"
        ),
        user_id=user_id,
        conversation_id=conversation_id,
    )
    return llm


def build_pipeline(
    transport,
    initial_message: str = None,
    services: tuple = None,
    user_id: str = None,
    conversation_id: str = None,
    stt_name: str | None = None,
    tts_name: str | None = None,
):
    """
    Build the complete processing pipeline using provided or newly created services.
    LLM service is created per-connection with dynamic user_id and conversation_id.
    conversation_id is optional on first connection and will be set by backend.
    """

    # Use provided services or create new ones if not available
    if services:
        stt, tts = services
    else:
        stt, tts = create_services(stt_name=stt_name, tts_name=tts_name)
    
    # Create LLM service with client-provided user_id (required) and conversation_id (optional)
    if not user_id:
        raise ValueError("user_id is required and must be provided by the client")
    
    
    # Alternative: Use Detection Engineer LLM (uncomment below and comment above to switch)
    # llm = create_llm_service(user_id=user_id, conversation_id=conversation_id)
    
    llm = get_llm_service(llm_name="orchestrator")

    _, user_agg, assistant_agg = create_llm_context()

    # Logging handlers for easier debugging
    @stt.event_handler("on_transcription")
    async def on_stt(service, transcription):
        if transcription.text.strip():
            logger.info(f"User (STT): {transcription.text}")

    @assistant_agg.event_handler("on_assistant_message")
    async def on_assistant(agg, text):
        logger.info(f"Assistant (LLM): {text}")

    audio_buffer = AudioBufferProcessor()
    
    # Add sentence aggregator for faster TTS response
    # This sends complete sentences to TTS instead of waiting for full response
    # sentence_aggregator = SentenceAggregator()

    pipeline = Pipeline(
        [
            transport.input(),
            stt,
            user_agg,
            llm,
            # sentence_aggregator,  # Aggregate by sentences for faster TTS
            tts,
            transport.output(),
            audio_buffer,
            assistant_agg,
        ]
    )


    return pipeline
