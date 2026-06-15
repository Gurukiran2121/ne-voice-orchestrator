# transport/websocket.py

from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketTransport,
    FastAPIWebsocketParams,
)
from pipecat.transports.base_transport import BaseTransport
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.serializers.base_serializer import FrameSerializer
from pipecat.audio.filters.rnnoise_filter import RNNoiseFilter





def create_websocket_transport(websocket) -> BaseTransport:
    """
    Create a generic WebSocket transport using Pipecat's
    built-in Protobuf Frame Serializer.
    """

    serializer = ProtobufFrameSerializer(
        params=FrameSerializer.InputParams(ignore_rtvi_messages=False)
    )

    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            serializer=serializer,
            audio_in_filter=RNNoiseFilter(),
        ),
    )

    return transport