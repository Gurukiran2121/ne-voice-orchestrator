# transport/base.py

from pipecat.transports.base_transport import BaseTransport


class TransportFactory:
    @staticmethod
    def create(
        transport_type: str, 
        websocket=None, 
        webrtc_mode: str = "simple",
        webrtc_connection=None
    ) -> BaseTransport:
        if transport_type == "websocket":
            from .websocket import create_websocket_transport
            return create_websocket_transport(websocket)
        
        if transport_type == "webrtc":
            from .webrtc import create_webrtc_transport
            return create_webrtc_transport(
                transport_mode=webrtc_mode,
                webrtc_connection=webrtc_connection
            )

        raise ValueError(f"Unsupported transport type: {transport_type}")