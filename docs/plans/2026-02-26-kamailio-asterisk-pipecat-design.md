# Hamsai Simple — Kamailio-Asterisk-Pipecat Voice AI System

## Overview

Simplified voice AI system for inbound calls. Go+Python hybrid architecture based on `bin-pipecat-manager` patterns, stripped of infrastructure dependencies (no RabbitMQ, MySQL, Redis).

A caller dials in via SIP, Kamailio routes to Asterisk, Asterisk triggers a Stasis application, Go orchestrates the ExternalMedia channel and bridges audio to a Python Pipecat AI pipeline.

## Call Flow

1. SIP call arrives at Kamailio (`:5060`), routed to Asterisk
2. Asterisk dialplan executes `Stasis(hamsai)`
3. Go service receives `StasisStart` event via ARI WebSocket
4. Go creates ExternalMedia channel via ARI REST (`ws://go-host:8080/ws/asterisk/{sessionID}`)
5. Go creates ARI bridge, adds inbound channel + ExternalMedia channel
6. Go sends HTTP `POST localhost:8000/run` to Python with session ID and config
7. Asterisk connects ExternalMedia WebSocket to Go
8. Python connects WebSocket to Go (`ws://go-host:8080/ws/pipecat/{sessionID}`)
9. Go bridges raw PCM audio bidirectionally (two goroutines)
10. Call ends (`StasisEnd`) or Python disconnects → Go cleans up both sides

## Architecture

```
SIP Phone
  │
  ▼
Kamailio (:5060, Docker)
  │ SIP
  ▼
Asterisk (:5060 SIP, :8088 ARI, Docker)
  │
  ├── ARI WebSocket ──────────────► Go Service (:8080, local)
  │   (StasisStart/End events)        │
  │                                   ├── ARI REST (create ExternalMedia, bridge)
  │                                   ├── WS server /ws/asterisk/{id} ◄── Asterisk ExternalMedia
  │                                   ├── WS server /ws/pipecat/{id}  ◄── Python Pipecat
  │                                   └── HTTP POST :8000/run → Python
  │
  └── ExternalMedia (WebSocket) ──► Go WS server
                                        │
                                   Audio bridge
                                        │
                                        ▼
                                   Python Service (:8000, local)
                                   Pipecat pipeline:
                                     Google STT → Gemini → Google TTS
```

## Components

### Kamailio (Docker, `:5060`)
- SIP proxy, routes all inbound SIP to Asterisk
- Minimal config — routing only, no registration

### Asterisk (Docker, SIP `:5060`, ARI `:8088`)
- Dialplan: `exten => _X.,1,Stasis(hamsai)`
- ARI enabled with HTTP server
- pjsip configured for Kamailio trunk

### Go Service (local, `:8080`)
- ARI WebSocket client: `ws://localhost:8088/ari/events?app=hamsai`
- ARI REST client: `http://localhost:8088/ari/`
- WebSocket endpoints:
  - `GET /ws/asterisk/{sessionID}` — Asterisk ExternalMedia connects here
  - `GET /ws/pipecat/{sessionID}` — Python Pipecat connects here
- In-memory session management
- Audio bridge: two goroutines forwarding binary frames between Asterisk and Pipecat

Session struct:
- ID (UUID)
- AstConn (Asterisk WebSocket)
- PipecatConn (Python WebSocket)
- InboundCh (inbound channel ID)
- BridgeID (ARI bridge ID)
- EMChannelID (ExternalMedia channel ID)
- Cancel (context.CancelFunc)

### Python Service (local, `:8000`)
- FastAPI server
- `POST /run` — start pipeline (session_id, go_ws_url)
- `POST /stop/{session_id}` — stop pipeline
- Pipecat pipeline: transport_input → Google STT → Gemini LLM → Google TTS → transport_output

## Protocol

- Asterisk ↔ Go: raw slin16 (16kHz, 16-bit, mono) over binary WebSocket frames
- Go ↔ Python: raw PCM over binary WebSocket frames, JSON over text WebSocket frames
- No Protobuf — WebSocket frame types (binary vs text) distinguish audio from control

## AI Pipeline (Demo)

- STT: Google Cloud Speech-to-Text, `en-US`, streaming
- LLM: Gemini 2.0 Flash, AI receptionist persona
- TTS: Google Cloud Text-to-Speech, `en-US-Neural2-F`
- VAD: Silero, 0.8s silence threshold
- Auto-greets caller on session start (LLM generates first message without waiting for user)

System prompt:
```
You are a friendly AI receptionist for Hamsai.
Keep responses short and conversational — 1-2 sentences max.
Greet the caller and ask how you can help.
```

## Credentials

- GCP service account: `/home/pchero/service_accounts/google_service_account.json`
- Project: `voipbin-production`
- Used for: Google STT, Google TTS, Gemini LLM

## Project Structure

```
hamsai_simple/
├── docker/
│   ├── docker-compose.yml
│   ├── kamailio/
│   │   └── kamailio.cfg
│   └── asterisk/
│       ├── extensions.conf
│       ├── pjsip.conf
│       ├── ari.conf
│       └── http.conf
├── go-service/
│   ├── main.go
│   ├── ari.go
│   ├── session.go
│   ├── bridge.go
│   ├── ws_handler.go
│   ├── go.mod
│   └── go.sum
├── python-service/
│   ├── main.py
│   ├── pipeline.py
│   ├── requirements.txt
│   └── .env
└── docs/
    └── plans/
```

## Deployment

- `docker compose up` — starts Kamailio + Asterisk
- `go run ./go-service` — starts Go bridge service
- `python python-service/main.py` — starts Pipecat pipeline service
