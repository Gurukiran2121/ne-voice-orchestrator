import asyncio
import websockets
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.frames.frames import Frame

async def test_connection():
    uri = "ws://localhost:8000/ws"
    serializer = ProtobufFrameSerializer()

    try:
        async with websockets.connect(uri) as websocket:
            print(f"Connected to {uri}")
            
            # Listen for frames from the server
            async for message in websocket:
                frame = serializer.deserialize(message)
                print(f"Received frame: {type(frame).__name__}")
                
                # If we get an AudioRawFrame, it means the bot is talking!
                if hasattr(frame, "audio"):
                    print(f"  -> Received {len(frame.audio)} bytes of audio data")
                
                # You can add logic here to send audio back if you have a mic setup
    except Exception as e:
        print(f"Connection failed: {e}")

if __name__ == "__main__":
    asyncio.run(test_connection())
