# Pipecat Flows Demo

Voice AI demo using [Pipecat](https://github.com/pipecat-ai/pipecat) and [Pipecat Flows](https://github.com/pipecat-ai/pipecat-flows) with a SIP frontend. A caller dials in via SIP, and an AI-powered restaurant host takes their food order or table reservation through a structured conversation flow.

## Architecture

```
                          Docker Network
               ┌─────────────────────────────────┐
               │                                  │
 ┌──────────┐  │  ┌───────────┐    ┌───────────┐  │  ┌──────────────┐    ┌─────────────────┐
 │          │  │  │           │SIP │           │  │  │              │    │  Python Service  │
 │   SIP    │SIP  │ Kamailio  │───>│ Asterisk  │  │  │  Go Service  │    │  (Pipecat)       │
 │  Client  │──┼─>│           │    │           │  │  │              │    │                  │
 │          │  │  │  :5060    │    │  :5060    │  │  │  :8080       │    │  :8000           │
 └──────────┘  │  └───────────┘    └─────┬─────┘  │  └──┬───┬──────┘    └──┬───┬───────────┘
               │                         │        │     │   │              │   │
               └─────────────────────────┼────────┘     │   │              │   │
                                         │              │   │              │   │
                              ARI Events │  ExternalMedia│   │ Pipecat WS  │   │
                              (WebSocket)│  Audio (WS)  │   │ Audio Frames │   │
                                         │              │   │  (Protobuf)  │   │
                                         └──────────────┘   └──────────────┘   │
                                                                               │
                                         ┌─────────────────────────────────────┘
                                         │
                                         v
                              ┌─────────────────────┐
                              │   Google Cloud       │
                              │   (Vertex AI)        │
                              │                      │
                              │  ┌───────────────┐   │
                              │  │  Google STT   │   │
                              │  │  (Speech-to-  │   │
                              │  │   Text)       │   │
                              │  └───────────────┘   │
                              │  ┌───────────────┐   │
                              │  │  Gemini LLM   │   │
                              │  │  (FlowManager │   │
                              │  │   + Tools)    │   │
                              │  └───────────────┘   │
                              │  ┌───────────────┐   │
                              │  │  Google TTS   │   │
                              │  │  (Text-to-    │   │
                              │  │   Speech)     │   │
                              │  └───────────────┘   │
                              └─────────────────────┘
```

**Call flow:**

1. SIP client sends INVITE to **Kamailio** (:5060)
2. Kamailio routes to **Asterisk** which enters `Stasis(hamsai)` dialplan
3. **Go service** receives ARI event, answers call, creates ExternalMedia channel + bridge
4. Go service calls Python `POST /run`, **Pipecat** connects back via two WebSockets (input/output)
5. Go bridges audio: Asterisk ExternalMedia WS ↔ Pipecat Protobuf WS
6. Pipecat pipeline processes audio: **STT** → **Gemini LLM** (with FlowManager) → **TTS** → back to caller

## The Restaurant Flow

The demo implements a restaurant ordering system using Pipecat Flows:

```
greeting → choose_food_type → order_pizza  → confirm_order → end
                             → order_sushi → confirm_order → end
         → reservation → confirm_reservation → end
```

- **Order food**: pizza (size + type) or sushi (roll type + count) with price calculation
- **Make reservation**: date, time, party size (1-12 guests)
- Each path includes confirmation and revision options

## Prerequisites

- Docker and Docker Compose
- Go 1.22+
- Python 3.12+
- [SIPp](https://sipp.sourceforge.net/) (for testing)
- GCP service account with Vertex AI API enabled (for Google STT, TTS, and Gemini)

## Setup

### 1. Start Docker services

```bash
cd docker
docker compose up --build -d
```

This starts Kamailio (port 5060) and Asterisk (ARI on port 8088).

### 2. Set up the Go service

```bash
cd go-service
go build -o go-service .
```

### 3. Set up the Python service

```bash
cd python-service
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 4. Configure credentials

Set the path to your GCP service account JSON:

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/google_service_account.json
```

Optionally configure Vertex AI project/location (defaults to `voipbin-production` / `us-central1`):

```bash
export VERTEX_PROJECT=your-project-id
export VERTEX_LOCATION=us-central1
```

## Running

Start the Go and Python services (from project root):

```bash
# Terminal 1: Go service
cd go-service && ./go-service

# Terminal 2: Python service (with credentials)
cd python-service && source venv/bin/activate
GOOGLE_APPLICATION_CREDENTIALS=/path/to/service_account.json python main.py
```

Then call `sip:1000@127.0.0.1:5060` from any SIP client (Ooh, Linphone, etc.).

## Testing

Run the end-to-end test suite (requires all Docker services running):

```bash
GOOGLE_APPLICATION_CREDENTIALS=/path/to/service_account.json bash test/run_test.sh
```

This sends a SIPp call through the full stack and verifies all 23 checkpoints: Docker health, ARI connection, call setup, pipeline initialization, LLM/TTS processing, and cleanup.

## Project Structure

```
├── docker/
│   ├── docker-compose.yml
│   ├── asterisk/          # Asterisk config (ARI, PJSIP, dialplan)
│   └── kamailio/          # Kamailio config (SIP routing)
├── go-service/
│   ├── main.go            # Stasis event handler, session orchestration
│   ├── ari.go             # ARI REST/WebSocket client
│   ├── bridge.go          # Audio bridge (Asterisk ↔ Pipecat)
│   ├── session.go         # Session lifecycle management
│   ├── ws_handler.go      # Pipecat WebSocket endpoint
│   └── proto/             # Protobuf for Pipecat audio frames
├── python-service/
│   ├── main.py            # FastAPI server (/run, /stop)
│   ├── pipeline.py        # Pipecat pipeline setup with FlowManager
│   ├── task.py            # Pipeline task manager
│   └── flows/
│       └── restaurant.py  # Restaurant flow config (ordering + reservation)
└── test/
    ├── run_test.sh        # End-to-end test script
    └── sipp_uac.xml       # SIPp UAC scenario
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `GOOGLE_APPLICATION_CREDENTIALS` | (required) | Path to GCP service account JSON |
| `VERTEX_PROJECT` | `voipbin-production` | GCP project for Vertex AI |
| `VERTEX_LOCATION` | `us-central1` | GCP region for Vertex AI |
| `ARI_PASSWORD` | `hamsai123` | Asterisk ARI password |
| `PIPECATCALL_ADDRESS` | `localhost:8080` | Go service WebSocket address |
