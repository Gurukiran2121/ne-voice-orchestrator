# NE Voice Orchestrator

A real-time, low-latency agentic voice assistant framework built on top of Pipecat-AI. It orchestrates Speech-to-Text (STT), Large Language Models (LLM), and Text-to-Speech (TTS) into a seamless voice experience with support for external agentic workflows.

## Architecture

- **STT**: ElevenLabs (Real-time)
- **LLM**: Detection Engineer API (Custom voice-optimized endpoint)
- **TTS**: Piper (Local ONNX) or ElevenLabs
- **VAD**: Silero (Server-side)
- **Transport**: WebSockets (FastAPI)
- **Performance**: Pre-initialized services via FastAPI Lifespan for zero-connect latency.

---

## Client Integration Guide (React / Web)

### 1. Connection & Configuration

Connect to the orchestrator using a standard WebSocket.

- **Endpoint**: `ws://<host>:8000/ws`
- **Query Parameters**:
  - `initial_message` (String, Optional): A custom greeting the bot will speak immediately upon connection. Bypasses LLM for instant response.

### 2. Protocol & Serialization

- **Protocol**: Binary WebSocket
- **Serialization**: Pipecat `ProtobufFrameSerializer`
- **Audio Format**: 16kHz, 16-bit Mono PCM

### 3. Key Events & Frames

The orchestrator emits several frame types that your UI should handle to drive state:

| Frame Type                  | Usage in UI                                                                                              |
| :-------------------------- | :------------------------------------------------------------------------------------------------------- |
| `AudioRawFrame`             | Play this audio data immediately.                                                                        |
| `TranscriptionFrame`        | Display real-time "User is saying..." text.                                                              |
| `LLMFullResponseStartFrame` | Show a "Bot is thinking" indicator.                                                                      |
| `LLMFullResponseEndFrame`   | Hide the bot indicator.                                                                                  |
| `AppMessageFrame`           | **[Coming Soon]** Used for side-channel data (e.g., streaming document generation) without TTS playback. |

### 4. Implementation Example (React Hook)

```javascript
import { ProtobufFrameSerializer } from "pipecat-client";

const connect = (customGreeting) => {
  const url = `ws://localhost:8000/ws?initial_message=${encodeURIComponent(customGreeting)}`;
  const socket = new WebSocket(url);
  socket.binaryType = "arraybuffer";

  socket.onmessage = (event) => {
    const frame = serializer.deserialize(event.data);
    // Handle frames...
  };
};
```

---

## Server Administration

### Prerequisites

- Python 3.10+
- `uv` package manager
- `ffmpeg` installed on the system (`brew install ffmpeg` on macOS)

### Environment Variables

Create a `.env` file in the root directory:

```bash
# Required
ELEVENLABS_API_KEY=your_key

# Detection Engineer API Configuration
DETECTION_ENGINEER_API_URL=http://localhost:8001/api/v1/detection-engineer
DEFAULT_USER_ID=voice-orchestrator-user

# Optional
ELEVENLABS_VOICE_ID=pNInz6ovAn4shN7Gv0mH
```

**Environment Variable Details:**

| Variable                     | Required | Default                                           | Description                             |
| ---------------------------- | -------- | ------------------------------------------------- | --------------------------------------- |
| `ELEVENLABS_API_KEY`         | Yes      | -                                                 | API key for ElevenLabs STT/TTS services |
| `DETECTION_ENGINEER_API_URL` | No       | `http://localhost:8001/api/v1/detection-engineer` | Base URL for Detection Engineer API     |
| `DEFAULT_USER_ID`            | No       | `voice-orchestrator-user`                         | Default user ID for LLM conversations   |
| `ELEVENLABS_VOICE_ID`        | No       | `21m00Tcm4TlvDq8ikWAM`                            | Voice ID for ElevenLabs TTS             |

### Running the Service

The service uses FastAPI with a custom lifespan to pre-load models at startup.

```bash
uv run python src/main.py
```

The server will be available at `http://0.0.0.0:8000`.

### Custom LLM Integration

The orchestrator now uses the **Detection Engineer API** via SSE (Server-Sent Events) connection to the `/chat/completions` endpoint, which provides:

- **Voice-optimized responses**: Markdown-free, concise technical content perfect for TTS
- **Real-time streaming**: HTTP SSE-based streaming for efficient token delivery
- **OpenAI-compatible format**: Standard SSE chunks with `data: {json}` format
- **Conversation continuity**: Maintains context across multiple messages

The custom LLM service (`DetectionEngineerLLMService`) handles:

1. HTTP POST connections to the Detection Engineer API
2. Parsing SSE streaming responses (OpenAI-compatible chunks)
3. Converting API responses to Pipecat frames (TextFrame, LLMFullResponseStartFrame, etc.)
4. Managing conversation state and context
5. Enhanced logging for STT → LLM → TTS flow

**Architecture Flow:**

```
User Speech → STT → LLM Context → Detection Engineer API (SSE) → Streaming Tokens → TTS → User Audio
```
