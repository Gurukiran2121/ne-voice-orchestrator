from pipecat.runner.types import RunnerArguments, WebSocketRunnerArguments
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineTask, PipelineParams

from transport.base import TransportFactory
from pipeline.realtime_builder import build_realtime_pipeline


async def realtime_bot(runner_args: RunnerArguments):
    if not isinstance(runner_args, WebSocketRunnerArguments):
        raise ValueError("Realtime pipeline only supports WebSocket transport")

    # Choose WebRTC mode: "simple" (default) or "daily"
    webrtc_mode = runner_args.body.get("webrtc_mode", "simple")
    
    # For Simple WebRTC, you'll need to pass the webrtc_connection
    # from your signaling setup (typically via runner_args)
    webrtc_connection = runner_args.body.get("webrtc_connection")
    
    transport = TransportFactory.create(
        transport_type="webrtc",
        websocket=runner_args.websocket,
        webrtc_mode=webrtc_mode,
        webrtc_connection=webrtc_connection,
    )

    system_instructions = runner_args.body.get("system_instructions")

    pipeline = build_realtime_pipeline(
        transport,
        system_instructions=system_instructions,
    )

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            audio_in_sample_rate=24000,
            audio_out_sample_rate=24000,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )

    runner_args.body["task"] = task

    runner = PipelineRunner(
        handle_sigint=runner_args.handle_sigint,
        force_gc=True,
    )

    await runner.run(task)
