from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from pipecat.runner.types import WebSocketRunnerArguments
from runtime.runner import bot
from runtime.realtime_runner import realtime_bot
from pipeline.builder import create_services

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Initialize services once at startup
    app.state.services = create_services()
    yield
    # Cleanup if necessary
    app.state.services = None

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.websocket("/ws")
async def websocket_endpoint(
    websocket: WebSocket, 
    user_id: str,
    conversation_id: str = None,
    initial_message: str = "Hello. how can i help you today?",
    stt_name: str = None,
    tts_name: str = None,
):
    await websocket.accept()
    # Create the runner arguments with the websocket and client-provided parameters
    runner_args = WebSocketRunnerArguments(
        websocket=websocket,
        body={
            "initial_message": initial_message,
            "services": websocket.app.state.services,
            "user_id": user_id,
            "conversation_id": conversation_id,
            "stt_name": stt_name,
            "tts_name": tts_name,
        }
    )
    await bot(runner_args)


@app.websocket("/ws/realtime")
async def websocket_realtime_endpoint(
    websocket: WebSocket,
    user_id: str,
):
    await websocket.accept()
    runner_args = WebSocketRunnerArguments(
        websocket=websocket,
        body={
            "user_id": user_id,
        },
    )
    await realtime_bot(runner_args)
