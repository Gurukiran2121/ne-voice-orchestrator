# pipeline/context.py

from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams


def create_llm_context():
    """
    Minimal context creation. 
    VAD and Interruption logic are kept here, but messages are left empty
    since the LLM service handles its own state/prompts.
    """

    # We provide an empty context since your service manages its own history
    context = LLMContext([])

    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(
            vad_analyzer=SileroVADAnalyzer(
                # Be less sensitive to background noise and very low-volume speech.
                params=VADParams(
                    # confidence=0.8,
                    # min_volume=0.7,
                    # start_secs=0.3,
                    # stop_secs=0.4,
                )
            ),
        ),
    )

    return context, user_aggregator, assistant_aggregator
