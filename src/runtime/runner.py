# runtime/runner.py

import os
from pipecat.runner.types import RunnerArguments
from pipecat.frames.frames import TTSSpeakFrame
from transport.base import TransportFactory
from pipeline.builder import build_pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineTask, PipelineParams


async def bot(runner_args: RunnerArguments):
    transport = TransportFactory.create(
        transport_type="websocket",
        websocket=runner_args.websocket,
    )

    # Extract initial message, services, and client-provided IDs from the body
    initial_message = runner_args.body.get("initial_message")
    services = runner_args.body.get("services")
    user_id = runner_args.body.get("user_id")
    conversation_id = runner_args.body.get("conversation_id")
    stt_name = runner_args.body.get("stt_name")
    tts_name = runner_args.body.get("tts_name")

    # If a specific STT/TTS is requested, don't reuse app-wide services
    if stt_name or tts_name:
        services = None
    
    pipeline = build_pipeline(
        transport, 
        initial_message=initial_message, 
        services=services,
        user_id=user_id,
        conversation_id=conversation_id,
        stt_name=stt_name,
        tts_name=tts_name,
    )

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            audio_in_sample_rate=16000,
            audio_out_sample_rate=24000,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )
    
    
    @task.rtvi.event_handler("on_client_ready")
    async def on_client_ready(rtvi):
        await rtvi.set_bot_ready()
        
        if initial_message:
            await task.queue_frames([TTSSpeakFrame(initial_message)])

    runner_args.body["task"] = task

    runner = PipelineRunner(
        handle_sigint=runner_args.handle_sigint,
        force_gc=True,
    )

    await runner.run(task)