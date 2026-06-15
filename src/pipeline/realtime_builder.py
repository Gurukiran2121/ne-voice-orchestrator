import os
from loguru import logger
from pipecat.pipeline.pipeline import Pipeline
from pipecat.services.openai.realtime.llm import OpenAIRealtimeLLMService
from pipecat.services.openai.realtime import events


def _build_session_properties(system_instructions: str | None) -> events.SessionProperties:
    audio_config = events.AudioConfiguration(
        input=events.AudioInput(
            format=events.PCMAudioFormat(),
            transcription=events.InputAudioTranscription(model="gpt-4o-transcribe"),
            noise_reduction=events.InputAudioNoiseReduction(type="near_field"),
            turn_detection=events.SemanticTurnDetection(
                eagerness="medium",
                create_response=True,
                interrupt_response=True,
            ),
        ),
        output=events.AudioOutput(
            format=events.PCMAudioFormat(),
            voice=os.getenv("OPENAI_REALTIME_VOICE", "coral"),
            speed=float(os.getenv("OPENAI_REALTIME_SPEED", "1.0")),
        ),
    )

    return events.SessionProperties(
        output_modalities=["audio"],
        instructions=system_instructions or os.getenv("OPENAI_REALTIME_INSTRUCTIONS"),
        audio=audio_config,
        max_output_tokens=400,
    )


def build_realtime_pipeline(transport, system_instructions: str | None = None):
    model = os.getenv("OPENAI_REALTIME_MODEL", "gpt-realtime")

    logger.info(
        "OpenAI Realtime pipeline: model={} voice={} speed={}",
        model,
        os.getenv("OPENAI_REALTIME_VOICE", "coral"),
        os.getenv("OPENAI_REALTIME_SPEED", "1.0"),
    )

    llm = OpenAIRealtimeLLMService(
        api_key=os.getenv("OPENAI_API_KEY"),
        model=model,
        session_properties=_build_session_properties(system_instructions),
    )

    pipeline = Pipeline(
        [
            transport.input(),
            llm,
            transport.output(),
        ]
    )

    return pipeline
