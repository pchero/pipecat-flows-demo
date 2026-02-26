# Project: Pipecat Flows Demo

Voice AI demo: SIP → Kamailio → Asterisk → Go (ARI + WebSocket bridge) → Python (Pipecat + Flows).

## Architecture

Three services, two in Docker:

- **docker/** — Kamailio (SIP proxy, port 5060) + Asterisk (media server, ARI port 8088)
- **go-service/** — ARI client, session manager, audio bridge (Asterisk ↔ Pipecat WebSocket). Listens on :8080.
- **python-service/** — FastAPI server on :8000. Pipecat pipeline: Google STT → Gemini LLM → Google TTS. Uses pipecat-flows FlowManager for structured conversation.

Call flow: SIP INVITE → Kamailio → Asterisk dialplan (`Stasis(hamsai)`) → Go handles ARI event → creates ExternalMedia + bridge → starts Python pipeline via POST /run → Pipecat connects back via WebSocket.

## Key Patterns

- **Gemini function format**: pipecat-flows uses `GeminiAdapter` for Google LLM. Function definitions MUST use `function_declarations` format, NOT OpenAI format. See `flows/restaurant.py`.
- **Class name override**: `ServiceAccountGoogleLLMService.__name__ = "GoogleLLMService"` — pipecat-flows adapter detection uses exact `type(llm).__name__` match.
- **FlowManager controls context**: Pass empty `[]` messages to `create_llm_service()` when using FlowManager. The flow nodes provide their own role/task messages.
- **Session lifecycle**: Go uses `sync.Once` for cleanup, `sync.WaitGroup` for bridge goroutines, `defer` pattern in `handleStasisStart` to avoid races.
- **Protobuf audio frames**: `proto/frames.proto` defines `Frame` message used between Go and Pipecat for audio serialization.

## Build & Test

```bash
# Build Go
cd go-service && go build ./...

# Run Go tests
cd go-service && go test -v ./...

# Run end-to-end tests (needs Docker services running)
GOOGLE_APPLICATION_CREDENTIALS=/path/to/sa.json bash test/run_test.sh
```

## Credentials

- `GOOGLE_APPLICATION_CREDENTIALS` — required, path to GCP service account JSON
- `ARI_PASSWORD` — defaults to `hamsai123`, matches docker/asterisk/ari.conf
- Never commit credential files. The .gitignore excludes .env files.
