# transport/webrtc.py

from pipecat.transports.webrtc.daily import (
    DailyTransport,
    DailyParams,
)
from pipecat.transports.smallwebrtc.transport import (
    SmallWebRTCTransport,
    SmallWebRTCConnection,
)
from pipecat.transports.base_transport import BaseTransport, TransportParams
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.serializers.base_serializer import FrameSerializer


def create_webrtc_transport(
    transport_mode: str = "simple", 
    webrtc_connection: SmallWebRTCConnection = None
) -> BaseTransport:
    """
    Create a WebRTC transport using either Daily or Small WebRTC.
    
    Args:
        transport_mode: "daily" or "simple" (default: "simple")
        webrtc_connection: Required for Small WebRTC mode
    """

    serializer = ProtobufFrameSerializer(
        params=FrameSerializer.InputParams(ignore_rtvi_messages=False)
    )

    if os.environ.get("ENV") != "local":
        try:
            from pipecat.audio.filters.krisp_viva_filter import KrispVivaFilter
            krisp_filter = KrispVivaFilter()
        except ImportError:
            krisp_filter = None
    else:
        krisp_filter = None

    if transport_mode == "daily":
        transport = DailyTransport(
            params=DailyParams(
                audio_in_enabled=True,
                audio_out_enabled=True,
                serializer=serializer,
            ),
        )
    elif transport_mode == "simple":
        if webrtc_connection is None:
            raise ValueError("webrtc_connection is required for Small WebRTC mode")
        
        transport = SmallWebRTCTransport(
            webrtc_connection=webrtc_connection,
            params=TransportParams(
                audio_in_enabled=True,
                audio_in_filter=krisp_filter,
                audio_out_enabled=True,
                serializer=serializer,
            ),
        )
    else:
        raise ValueError(f"Invalid transport_mode: {transport_mode}. Must be 'daily' or 'simple'")

    return transport