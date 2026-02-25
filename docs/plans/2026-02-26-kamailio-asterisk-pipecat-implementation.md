# Hamsai Simple Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Build a simplified kamailio-asterisk-pipecat voice AI system for inbound calls with Google STT/TTS/Gemini.

**Architecture:** Kamailio (SIP proxy) → Asterisk (Stasis/ARI) → Go service (ARI client + WebSocket bridge) → Python Pipecat pipeline (Google STT → Gemini → Google TTS). Go bridges raw PCM audio from Asterisk and Protobuf-serialized frames to/from Python using Pipecat's built-in ProtobufFrameSerializer.

**Tech Stack:** Go 1.22+, Python 3.12, Asterisk (Debian package), Kamailio 5.8, Pipecat AI, gorilla/websocket, protobuf, FastAPI

**Reference project:** `/home/pchero/gitvoipbin/monorepo/bin-pipecat-manager`

---

### Task 1: Project Skeleton + Docker Infrastructure

**Files:**
- Create: `docker/docker-compose.yml`
- Create: `docker/asterisk/Dockerfile`
- Create: `docker/asterisk/extensions.conf`
- Create: `docker/asterisk/pjsip.conf`
- Create: `docker/asterisk/ari.conf`
- Create: `docker/asterisk/http.conf`
- Create: `docker/asterisk/modules.conf`
- Create: `docker/kamailio/Dockerfile`
- Create: `docker/kamailio/kamailio.cfg`

**Step 1: Create docker-compose.yml**

```yaml
# docker/docker-compose.yml
services:
  kamailio:
    build:
      context: ./kamailio
    ports:
      - "5060:5060/udp"
      - "5060:5060/tcp"
    depends_on:
      - asterisk
    networks:
      - hamsai

  asterisk:
    build:
      context: ./asterisk
    ports:
      - "8088:8088"   # ARI HTTP for Go on host
    extra_hosts:
      - "host.docker.internal:host-gateway"
    networks:
      - hamsai

networks:
  hamsai:
    driver: bridge
```

**Step 2: Create Asterisk Dockerfile**

```dockerfile
# docker/asterisk/Dockerfile
FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        asterisk \
        asterisk-modules \
    && rm -rf /var/lib/apt/lists/*

COPY extensions.conf /etc/asterisk/extensions.conf
COPY pjsip.conf /etc/asterisk/pjsip.conf
COPY ari.conf /etc/asterisk/ari.conf
COPY http.conf /etc/asterisk/http.conf
COPY modules.conf /etc/asterisk/modules.conf

CMD ["asterisk", "-fvvv"]
```

**Step 3: Create Asterisk config files**

```ini
; docker/asterisk/extensions.conf
[from-kamailio]
exten => _X.,1,NoOp(Incoming call from Kamailio: ${CALLERID(all)} -> ${EXTEN})
 same => n,Stasis(hamsai)
 same => n,Hangup()
```

```ini
; docker/asterisk/pjsip.conf
[transport-udp]
type=transport
protocol=udp
bind=0.0.0.0:5060

[kamailio-endpoint]
type=endpoint
context=from-kamailio
disallow=all
allow=ulaw
allow=alaw
transport=transport-udp

[kamailio-identify]
type=identify
endpoint=kamailio-endpoint
match=kamailio
```

```ini
; docker/asterisk/ari.conf
[general]
enabled=yes

[hamsai]
type=user
read_only=no
password=hamsai123
```

```ini
; docker/asterisk/http.conf
[general]
enabled=yes
bindaddr=0.0.0.0
bindport=8088
```

```ini
; docker/asterisk/modules.conf
[modules]
autoload=yes
noload=chan_alsa.so
noload=chan_console.so
```

**Step 4: Create Kamailio Dockerfile and config**

```dockerfile
# docker/kamailio/Dockerfile
FROM kamailio/kamailio-ci:5.8.4-bookworm

COPY kamailio.cfg /etc/kamailio/kamailio.cfg
```

```cfg
# docker/kamailio/kamailio.cfg
#!KAMAILIO

debug=2
log_stderror=yes
fork=yes
children=2

listen=udp:0.0.0.0:5060
listen=tcp:0.0.0.0:5060

loadmodule "sl.so"
loadmodule "tm.so"
loadmodule "rr.so"
loadmodule "maxfwd.so"
loadmodule "textops.so"
loadmodule "siputils.so"
loadmodule "xlog.so"
loadmodule "pv.so"

modparam("tm", "fr_timer", 5000)
modparam("tm", "fr_inv_timer", 30000)

request_route {
    xlog("L_INFO", "Received $rm from $si:$sp - From: $fu To: $tu\n");

    if (!mf_process_maxfwd_header("10")) {
        sl_send_reply("483", "Too Many Hops");
        exit;
    }

    if (is_method("OPTIONS")) {
        sl_send_reply("200", "OK");
        exit;
    }

    if (is_method("INVITE")) {
        record_route();
        $du = "sip:asterisk:5060";
        if (!t_relay()) {
            sl_reply_error();
        }
        exit;
    }

    if (is_method("ACK")) {
        if (t_check_trans()) {
            t_relay();
        }
        exit;
    }

    if (is_method("BYE|CANCEL")) {
        if (t_check_trans()) {
            t_relay();
            exit;
        }
        # Not in transaction, forward statelessly
        $du = "sip:asterisk:5060";
        if (!t_relay()) {
            sl_reply_error();
        }
        exit;
    }

    # Default: relay everything else
    if (t_check_trans()) {
        t_relay();
        exit;
    }
    $du = "sip:asterisk:5060";
    if (!t_relay()) {
        sl_reply_error();
    }
}

reply_route {
    xlog("L_INFO", "Reply: $rs $rr\n");
}
```

**Step 5: Verify Docker infrastructure**

Run: `cd /home/pchero/tmp/hamsai_simple && docker compose -f docker/docker-compose.yml up --build -d`
Expected: Both containers start. Check with `docker compose -f docker/docker-compose.yml ps` — both `running`.

Verify ARI: `curl -s -u hamsai:hamsai123 http://localhost:8088/ari/asterisk/info | head -20`
Expected: JSON response with Asterisk system info.

**Step 6: Commit**

```bash
git add docker/
git commit -m "Add Docker infrastructure for Kamailio and Asterisk"
```

---

### Task 2: Go Service - Project Setup + Protobuf

**Files:**
- Create: `go-service/go.mod`
- Create: `go-service/proto/frames.proto`
- Create: `go-service/proto/frames.pb.go` (generated)

**Step 1: Initialize Go module**

```bash
cd /home/pchero/tmp/hamsai_simple/go-service
go mod init hamsai_simple/go-service
go get github.com/gorilla/websocket@v1.5.3
go get github.com/google/uuid@v1.6.0
go get google.golang.org/protobuf@v1.34.2
```

**Step 2: Create frames.proto**

Copy from reference project (`/home/pchero/gitvoipbin/monorepo/bin-pipecat-manager/proto/frames.proto`) and adjust go_package:

```protobuf
// go-service/proto/frames.proto
syntax = "proto3";

package pipecat;

option go_package = "hamsai_simple/go-service/proto/pipecat";

message TextFrame {
  uint64 id = 1;
  string name = 2;
  string text = 3;
}

message AudioRawFrame {
  uint64 id = 1;
  string name = 2;
  bytes audio = 3;
  uint32 sample_rate = 4;
  uint32 num_channels = 5;
  optional uint64 pts = 6;
}

message TranscriptionFrame {
  uint64 id = 1;
  string name = 2;
  string text = 3;
  string user_id = 4;
  string timestamp = 5;
}

message MessageFrame {
  string data = 1;
}

message Frame {
  oneof frame {
    TextFrame text = 1;
    AudioRawFrame audio = 2;
    TranscriptionFrame transcription = 3;
    MessageFrame message = 4;
  }
}
```

**Step 3: Generate Go protobuf code**

Run: `cd /home/pchero/tmp/hamsai_simple/go-service && protoc --go_out=. --go_opt=paths=source_relative proto/frames.proto`

If `protoc` not installed: `sudo apt install -y protobuf-compiler && go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`

Expected: `go-service/proto/pipecat/frames.pb.go` generated.

Note: Adjust output path structure if needed. The `go_package` option controls the import path. The generated file should be at `proto/pipecat/frames.pb.go` relative to the go-service directory.

**Step 4: Verify protobuf compiles**

Run: `cd /home/pchero/tmp/hamsai_simple/go-service && go build ./...`
Expected: No errors.

**Step 5: Commit**

```bash
git add go-service/go.mod go-service/go.sum go-service/proto/
git commit -m "Add Go project setup and protobuf frame definitions"
```

---

### Task 3: Go Service - Session Manager

**Files:**
- Create: `go-service/session.go`
- Create: `go-service/session_test.go`

**Step 1: Write the tests**

```go
// go-service/session_test.go
package main

import (
	"context"
	"testing"

	"github.com/google/uuid"
)

func TestSessionManager_CreateAndGet(t *testing.T) {
	sm := NewSessionManager()
	id := uuid.New().String()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	session := sm.Create(id, "channel-123", ctx, cancel)
	if session == nil {
		t.Fatal("expected session, got nil")
	}
	if session.ID != id {
		t.Fatalf("expected ID %s, got %s", id, session.ID)
	}

	got := sm.Get(id)
	if got == nil {
		t.Fatal("expected to find session, got nil")
	}
	if got.InboundChannelID != "channel-123" {
		t.Fatalf("expected channel-123, got %s", got.InboundChannelID)
	}
}

func TestSessionManager_Delete(t *testing.T) {
	sm := NewSessionManager()
	id := uuid.New().String()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sm.Create(id, "channel-123", ctx, cancel)
	sm.Delete(id)

	if sm.Get(id) != nil {
		t.Fatal("expected nil after delete")
	}
}

func TestSessionManager_GetNonExistent(t *testing.T) {
	sm := NewSessionManager()
	if sm.Get("nonexistent") != nil {
		t.Fatal("expected nil for nonexistent session")
	}
}
```

**Step 2: Run tests to verify they fail**

Run: `cd /home/pchero/tmp/hamsai_simple/go-service && go test -run TestSession -v`
Expected: FAIL — `NewSessionManager` not defined.

**Step 3: Implement session manager**

```go
// go-service/session.go
package main

import (
	"context"
	"sync"

	"github.com/gorilla/websocket"
)

type Session struct {
	ID                string
	InboundChannelID  string
	BridgeID          string
	EMChannelID       string
	Ctx               context.Context
	Cancel            context.CancelFunc
	AstConn           *websocket.Conn
	PipecatInputConn  *websocket.Conn  // Python → Go direction=input (Go sends audio to Python)
	PipecatOutputConn *websocket.Conn  // Python → Go direction=output (Python sends audio to Go)
	AstConnCh         chan *websocket.Conn
	PipecatInputCh    chan *websocket.Conn
	PipecatOutputCh   chan *websocket.Conn
}

type SessionManager struct {
	mu       sync.RWMutex
	sessions map[string]*Session
}

func NewSessionManager() *SessionManager {
	return &SessionManager{
		sessions: make(map[string]*Session),
	}
}

func (sm *SessionManager) Create(id, inboundChannelID string, ctx context.Context, cancel context.CancelFunc) *Session {
	s := &Session{
		ID:               id,
		InboundChannelID: inboundChannelID,
		Ctx:              ctx,
		Cancel:           cancel,
		AstConnCh:        make(chan *websocket.Conn, 1),
		PipecatInputCh:   make(chan *websocket.Conn, 1),
		PipecatOutputCh:  make(chan *websocket.Conn, 1),
	}
	sm.mu.Lock()
	sm.sessions[id] = s
	sm.mu.Unlock()
	return s
}

func (sm *SessionManager) Get(id string) *Session {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.sessions[id]
}

func (sm *SessionManager) Delete(id string) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	delete(sm.sessions, id)
}
```

**Step 4: Run tests to verify they pass**

Run: `cd /home/pchero/tmp/hamsai_simple/go-service && go test -run TestSession -v`
Expected: PASS (3 tests).

**Step 5: Commit**

```bash
git add go-service/session.go go-service/session_test.go
git commit -m "Add Go session manager with tests"
```

---

### Task 4: Go Service - ARI Client

**Files:**
- Create: `go-service/ari.go`

**Step 1: Implement ARI client**

The ARI client connects to Asterisk via WebSocket for events and makes REST calls for channel/bridge operations.

```go
// go-service/ari.go
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"

	"github.com/gorilla/websocket"
)

const (
	ariBaseURL  = "http://localhost:8088/ari"
	ariWSURL    = "ws://localhost:8088/ari/events"
	ariUser     = "hamsai"
	ariPassword = "hamsai123"
	ariApp      = "hamsai"
)

// ARI event types
type ARIEvent struct {
	Type    string     `json:"type"`
	Channel ARIChannel `json:"channel,omitempty"`
}

type ARIChannel struct {
	ID    string    `json:"id"`
	Name  string    `json:"name"`
	State string    `json:"state"`
	Caller ARICaller `json:"caller,omitempty"`
}

type ARICaller struct {
	Name   string `json:"name"`
	Number string `json:"number"`
}

type ARIExternalMediaResponse struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	State    string `json:"state"`
	Protocol string `json:"protocol"`
}

type ARIBridgeResponse struct {
	ID string `json:"id"`
}

type ARIClient struct {
	baseURL  string
	user     string
	password string
}

func NewARIClient() *ARIClient {
	return &ARIClient{
		baseURL:  ariBaseURL,
		user:     ariUser,
		password: ariPassword,
	}
}

// ConnectEvents connects to ARI WebSocket and returns the connection.
func (c *ARIClient) ConnectEvents(ctx context.Context) (*websocket.Conn, error) {
	u, _ := url.Parse(ariWSURL)
	q := u.Query()
	q.Set("app", ariApp)
	q.Set("api_key", fmt.Sprintf("%s:%s", c.user, c.password))
	u.RawQuery = q.Encode()

	dialer := websocket.Dialer{}
	conn, _, err := dialer.DialContext(ctx, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("ari websocket dial: %w", err)
	}
	return conn, nil
}

// CreateExternalMedia creates an ExternalMedia channel.
// Asterisk acts as WebSocket client and connects to wsURL.
func (c *ARIClient) CreateExternalMedia(ctx context.Context, externalHost string) (*ARIExternalMediaResponse, error) {
	params := url.Values{}
	params.Set("app", ariApp)
	params.Set("external_host", externalHost)
	params.Set("encapsulation", "none")
	params.Set("transport", "websocket")
	params.Set("connection_type", "client")
	params.Set("format", "slin16")
	params.Set("direction", "both")

	reqURL := fmt.Sprintf("%s/channels/externalMedia?%s", c.baseURL, params.Encode())
	return doARIPost[ARIExternalMediaResponse](ctx, c, reqURL, nil)
}

// CreateBridge creates a mixing bridge.
func (c *ARIClient) CreateBridge(ctx context.Context) (*ARIBridgeResponse, error) {
	params := url.Values{}
	params.Set("type", "mixing")
	reqURL := fmt.Sprintf("%s/bridges?%s", c.baseURL, params.Encode())
	return doARIPost[ARIBridgeResponse](ctx, c, reqURL, nil)
}

// AddChannelToBridge adds a channel to a bridge.
func (c *ARIClient) AddChannelToBridge(ctx context.Context, bridgeID, channelID string) error {
	params := url.Values{}
	params.Set("channel", channelID)
	reqURL := fmt.Sprintf("%s/bridges/%s/addChannel?%s", c.baseURL, bridgeID, params.Encode())
	_, err := doARIPost[json.RawMessage](ctx, c, reqURL, nil)
	return err
}

// AnswerChannel answers a channel.
func (c *ARIClient) AnswerChannel(ctx context.Context, channelID string) error {
	reqURL := fmt.Sprintf("%s/channels/%s/answer", c.baseURL, channelID)
	_, err := doARIPost[json.RawMessage](ctx, c, reqURL, nil)
	return err
}

// HangupChannel hangs up a channel.
func (c *ARIClient) HangupChannel(ctx context.Context, channelID string) error {
	reqURL := fmt.Sprintf("%s/channels/%s", c.baseURL, channelID)
	req, err := http.NewRequestWithContext(ctx, "DELETE", reqURL, nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(c.user, c.password)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("ari DELETE %s: %s %s", reqURL, resp.Status, string(body))
	}
	return nil
}

// DeleteBridge deletes a bridge.
func (c *ARIClient) DeleteBridge(ctx context.Context, bridgeID string) error {
	reqURL := fmt.Sprintf("%s/bridges/%s", c.baseURL, bridgeID)
	req, err := http.NewRequestWithContext(ctx, "DELETE", reqURL, nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(c.user, c.password)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("ari DELETE bridge %s: %s %s", bridgeID, resp.Status, string(body))
	}
	return nil
}

func doARIPost[T any](ctx context.Context, c *ARIClient, reqURL string, body any) (*T, error) {
	var reqBody io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reqBody = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", reqURL, reqBody)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(c.user, c.password)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ari POST %s: %w", reqURL, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("ari POST %s: %s %s", reqURL, resp.Status, string(respBody))
	}

	// Some ARI endpoints return 204 No Content
	if len(respBody) == 0 {
		var zero T
		return &zero, nil
	}

	var result T
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("ari unmarshal: %w (body: %s)", err, string(respBody))
	}
	return &result, nil
}

// ReadEvents reads ARI events from a WebSocket connection and calls the handler.
func ReadARIEvents(ctx context.Context, conn *websocket.Conn, handler func(ARIEvent)) {
	for {
		if ctx.Err() != nil {
			return
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				log.Println("ARI WebSocket closed normally")
			} else {
				log.Printf("ARI WebSocket read error: %v", err)
			}
			return
		}

		var event ARIEvent
		if err := json.Unmarshal(data, &event); err != nil {
			log.Printf("ARI event unmarshal error: %v", err)
			continue
		}
		handler(event)
	}
}
```

**Step 2: Verify it compiles**

Run: `cd /home/pchero/tmp/hamsai_simple/go-service && go build ./...`
Expected: No errors. (Note: `main` package needs a `main.go` — will be added in Task 6.)

**Step 3: Commit**

```bash
git add go-service/ari.go
git commit -m "Add Go ARI client for Asterisk events and REST operations"
```

---

### Task 5: Go Service - WebSocket Handlers + Audio Bridge

**Files:**
- Create: `go-service/ws_handler.go`
- Create: `go-service/bridge.go`

**Step 1: Implement WebSocket handlers**

```go
// go-service/ws_handler.go
package main

import (
	"log"
	"net/http"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  65536,
	WriteBufferSize: 65536,
	Subprotocols:    []string{"media"},
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// HandleAsteriskWS handles WebSocket connections from Asterisk ExternalMedia.
// Asterisk connects as client with subprotocol "media".
func HandleAsteriskWS(sm *SessionManager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sessionID := r.PathValue("id")
		if sessionID == "" {
			http.Error(w, "missing session ID", http.StatusBadRequest)
			return
		}

		session := sm.Get(sessionID)
		if session == nil {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("Asterisk WS upgrade error for session %s: %v", sessionID, err)
			return
		}
		log.Printf("Asterisk WebSocket connected for session %s", sessionID)

		// Signal that Asterisk connection is ready
		select {
		case session.AstConnCh <- conn:
		default:
			log.Printf("Asterisk connection channel full for session %s, closing", sessionID)
			conn.Close()
		}
	}
}

// HandlePipecatWS handles WebSocket connections from Python Pipecat runner.
// direction=input: Go sends audio TO Python (Asterisk → Python)
// direction=output: Python sends audio TO Go (Python → Asterisk)
func HandlePipecatWS(sm *SessionManager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sessionID := r.PathValue("id")
		direction := r.URL.Query().Get("direction")

		if sessionID == "" {
			http.Error(w, "missing session ID", http.StatusBadRequest)
			return
		}

		session := sm.Get(sessionID)
		if session == nil {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("Pipecat WS upgrade error for session %s direction=%s: %v", sessionID, direction, err)
			return
		}
		log.Printf("Pipecat WebSocket connected for session %s direction=%s", sessionID, direction)

		switch direction {
		case "input":
			select {
			case session.PipecatInputCh <- conn:
			default:
				conn.Close()
			}
		case "output":
			select {
			case session.PipecatOutputCh <- conn:
			default:
				conn.Close()
			}
		default:
			log.Printf("Unknown direction %s for session %s", direction, sessionID)
			conn.Close()
		}
	}
}
```

**Step 2: Implement audio bridge**

```go
// go-service/bridge.go
package main

import (
	"log"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	pb "hamsai_simple/go-service/proto/pipecat"
)

const (
	sampleRate  uint32 = 16000
	numChannels uint32 = 1
)

// BridgeAudio bridges audio between Asterisk and Pipecat.
// - Reads raw PCM from Asterisk, wraps in Protobuf AudioRawFrame, sends to Pipecat input WS
// - Reads Protobuf Frame from Pipecat output WS, extracts audio, sends raw PCM to Asterisk
func BridgeAudio(session *Session) {
	log.Printf("Starting audio bridge for session %s", session.ID)

	// Asterisk → Pipecat (raw PCM → protobuf)
	go func() {
		defer log.Printf("Asterisk→Pipecat bridge goroutine exiting for session %s", session.ID)
		var packetID uint64
		for {
			if session.Ctx.Err() != nil {
				return
			}

			msgType, data, err := session.AstConn.ReadMessage()
			if err != nil {
				if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					log.Printf("Asterisk WS read error session %s: %v", session.ID, err)
				}
				session.Cancel()
				return
			}

			// Skip non-binary messages (e.g., MEDIA_START text message)
			if msgType != websocket.BinaryMessage {
				log.Printf("Asterisk sent text message session %s: skipping", session.ID)
				continue
			}

			if len(data) == 0 {
				continue
			}

			// Wrap raw PCM in protobuf AudioRawFrame
			frame := &pb.Frame{
				Frame: &pb.Frame_Audio{
					Audio: &pb.AudioRawFrame{
						Id:          packetID,
						Audio:       data,
						SampleRate:  sampleRate,
						NumChannels: numChannels,
					},
				},
			}

			pbData, err := proto.Marshal(frame)
			if err != nil {
				log.Printf("Protobuf marshal error session %s: %v", session.ID, err)
				continue
			}

			if err := session.PipecatInputConn.WriteMessage(websocket.BinaryMessage, pbData); err != nil {
				log.Printf("Pipecat input WS write error session %s: %v", session.ID, err)
				session.Cancel()
				return
			}
			packetID++
		}
	}()

	// Pipecat → Asterisk (protobuf → raw PCM)
	go func() {
		defer log.Printf("Pipecat→Asterisk bridge goroutine exiting for session %s", session.ID)
		for {
			if session.Ctx.Err() != nil {
				return
			}

			msgType, data, err := session.PipecatOutputConn.ReadMessage()
			if err != nil {
				if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					log.Printf("Pipecat output WS read error session %s: %v", session.ID, err)
				}
				session.Cancel()
				return
			}

			if msgType != websocket.BinaryMessage {
				continue
			}

			// Deserialize protobuf frame
			var frame pb.Frame
			if err := proto.Unmarshal(data, &frame); err != nil {
				log.Printf("Protobuf unmarshal error session %s: %v", session.ID, err)
				continue
			}

			// Extract audio bytes
			audioFrame := frame.GetAudio()
			if audioFrame == nil {
				continue
			}

			if len(audioFrame.Audio) == 0 {
				continue
			}

			// Send raw PCM to Asterisk
			if err := session.AstConn.WriteMessage(websocket.BinaryMessage, audioFrame.Audio); err != nil {
				log.Printf("Asterisk WS write error session %s: %v", session.ID, err)
				session.Cancel()
				return
			}
		}
	}()
}
```

**Step 3: Verify it compiles**

Run: `cd /home/pchero/tmp/hamsai_simple/go-service && go build ./...`
Expected: Compilation might fail because proto import path needs to match generated code. Adjust the import path `pb "hamsai_simple/go-service/proto/pipecat"` to match the actual generated package location.

**Step 4: Commit**

```bash
git add go-service/ws_handler.go go-service/bridge.go
git commit -m "Add WebSocket handlers and audio bridge with protobuf framing"
```

---

### Task 6: Go Service - Main (Stasis Handler + Orchestration)

**Files:**
- Create: `go-service/main.go`

**Step 1: Implement main.go**

This ties together ARI events, session management, WebSocket server, ExternalMedia creation, bridge creation, and Python runner startup.

```go
// go-service/main.go
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
)

const (
	goWSListenAddr = ":8080"
	// Asterisk ExternalMedia connects to this host (from Docker container)
	goWSExternalHost = "host.docker.internal:8080"
	// Python runner
	pythonRunnerURL = "http://localhost:8000"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sm := NewSessionManager()
	ari := NewARIClient()

	// HTTP/WebSocket server
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws/asterisk/{id}", HandleAsteriskWS(sm))
	mux.HandleFunc("GET /ws/pipecat/{id}", HandlePipecatWS(sm))
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})

	server := &http.Server{Addr: goWSListenAddr, Handler: mux}
	go func() {
		log.Printf("WebSocket server listening on %s", goWSListenAddr)
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	// Connect to ARI
	ariConn, err := ari.ConnectEvents(ctx)
	if err != nil {
		log.Fatalf("Failed to connect to ARI: %v", err)
	}
	defer ariConn.Close()
	log.Println("Connected to ARI WebSocket")

	// Handle ARI events
	go ReadARIEvents(ctx, ariConn, func(event ARIEvent) {
		switch event.Type {
		case "StasisStart":
			go handleStasisStart(ctx, sm, ari, event)
		case "StasisEnd":
			go handleStasisEnd(sm, event)
		default:
			log.Printf("ARI event: %s", event.Type)
		}
	})

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("Shutting down...")
	cancel()
	server.Shutdown(context.Background())
}

func handleStasisStart(ctx context.Context, sm *SessionManager, ari *ARIClient, event ARIEvent) {
	channelID := event.Channel.ID
	sessionID := uuid.New().String()
	log.Printf("StasisStart: channel=%s caller=%s session=%s", channelID, event.Channel.Caller.Number, sessionID)

	sessionCtx, sessionCancel := context.WithCancel(ctx)
	session := sm.Create(sessionID, channelID, sessionCtx, sessionCancel)

	// Cleanup on any failure or session end
	go func() {
		<-sessionCtx.Done()
		cleanupSession(sm, ari, session)
	}()

	// Step 1: Answer the channel
	if err := ari.AnswerChannel(sessionCtx, channelID); err != nil {
		log.Printf("Failed to answer channel %s: %v", channelID, err)
		sessionCancel()
		return
	}
	log.Printf("Answered channel %s for session %s", channelID, sessionID)

	// Step 2: Create ExternalMedia channel
	// Asterisk connects as WebSocket client to our server
	externalHost := fmt.Sprintf("%s/ws/asterisk/%s", goWSExternalHost, sessionID)
	em, err := ari.CreateExternalMedia(sessionCtx, externalHost)
	if err != nil {
		log.Printf("Failed to create ExternalMedia for session %s: %v", sessionID, err)
		sessionCancel()
		return
	}
	session.EMChannelID = em.ID
	log.Printf("Created ExternalMedia channel %s for session %s", em.ID, sessionID)

	// Step 3: Create bridge and add both channels
	bridge, err := ari.CreateBridge(sessionCtx)
	if err != nil {
		log.Printf("Failed to create bridge for session %s: %v", sessionID, err)
		sessionCancel()
		return
	}
	session.BridgeID = bridge.ID

	if err := ari.AddChannelToBridge(sessionCtx, bridge.ID, channelID); err != nil {
		log.Printf("Failed to add inbound channel to bridge for session %s: %v", sessionID, err)
		sessionCancel()
		return
	}
	if err := ari.AddChannelToBridge(sessionCtx, bridge.ID, em.ID); err != nil {
		log.Printf("Failed to add EM channel to bridge for session %s: %v", sessionID, err)
		sessionCancel()
		return
	}
	log.Printf("Bridge %s created with channels [%s, %s] for session %s", bridge.ID, channelID, em.ID, sessionID)

	// Step 4: Start Python Pipecat pipeline
	if err := startPythonRunner(sessionCtx, sessionID); err != nil {
		log.Printf("Failed to start Python runner for session %s: %v", sessionID, err)
		sessionCancel()
		return
	}
	log.Printf("Python pipeline started for session %s", sessionID)

	// Step 5: Wait for all WebSocket connections (Asterisk + Pipecat input + Pipecat output)
	log.Printf("Waiting for WebSocket connections for session %s...", sessionID)

	select {
	case conn := <-session.AstConnCh:
		session.AstConn = conn
		log.Printf("Asterisk WebSocket connected for session %s", sessionID)
	case <-time.After(15 * time.Second):
		log.Printf("Timeout waiting for Asterisk WS for session %s", sessionID)
		sessionCancel()
		return
	case <-sessionCtx.Done():
		return
	}

	select {
	case conn := <-session.PipecatInputCh:
		session.PipecatInputConn = conn
		log.Printf("Pipecat input WS connected for session %s", sessionID)
	case <-time.After(30 * time.Second):
		log.Printf("Timeout waiting for Pipecat input WS for session %s", sessionID)
		sessionCancel()
		return
	case <-sessionCtx.Done():
		return
	}

	select {
	case conn := <-session.PipecatOutputCh:
		session.PipecatOutputConn = conn
		log.Printf("Pipecat output WS connected for session %s", sessionID)
	case <-time.After(30 * time.Second):
		log.Printf("Timeout waiting for Pipecat output WS for session %s", sessionID)
		sessionCancel()
		return
	case <-sessionCtx.Done():
		return
	}

	// Step 6: Start audio bridge
	BridgeAudio(session)
	log.Printf("Audio bridge started for session %s", sessionID)
}

func handleStasisEnd(sm *SessionManager, event ARIEvent) {
	channelID := event.Channel.ID
	log.Printf("StasisEnd: channel=%s", channelID)

	// Find session by inbound channel ID and cancel it
	// Linear scan is fine for simple demo
	sm.mu.RLock()
	for _, s := range sm.sessions {
		if s.InboundChannelID == channelID {
			sm.mu.RUnlock()
			log.Printf("Cancelling session %s due to StasisEnd for channel %s", s.ID, channelID)
			s.Cancel()
			return
		}
	}
	sm.mu.RUnlock()
}

func cleanupSession(sm *SessionManager, ari *ARIClient, session *Session) {
	log.Printf("Cleaning up session %s", session.ID)

	// Stop Python runner
	stopPythonRunner(session.ID)

	// Close WebSocket connections
	if session.AstConn != nil {
		session.AstConn.Close()
	}
	if session.PipecatInputConn != nil {
		session.PipecatInputConn.Close()
	}
	if session.PipecatOutputConn != nil {
		session.PipecatOutputConn.Close()
	}

	// Cleanup ARI resources (best-effort, ignore errors)
	cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cleanCancel()

	if session.EMChannelID != "" {
		ari.HangupChannel(cleanCtx, session.EMChannelID)
	}
	if session.BridgeID != "" {
		ari.DeleteBridge(cleanCtx, session.BridgeID)
	}

	sm.Delete(session.ID)
	log.Printf("Session %s cleaned up", session.ID)
}

func startPythonRunner(ctx context.Context, sessionID string) error {
	reqBody := map[string]any{
		"id":           sessionID,
		"llm_type":     "google.gemini-2.0-flash",
		"stt_type":     "google",
		"stt_language":  "en-US",
		"tts_type":     "google",
		"tts_voice_id": "en-US-Chirp3-HD-Charon",
		"llm_messages": []map[string]string{
			{
				"role":    "system",
				"content": "You are a friendly AI receptionist for Hamsai. Keep responses short and conversational — 1-2 sentences max. Greet the caller and ask how you can help.",
			},
		},
	}

	data, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", pythonRunnerURL+"/run", bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("python runner POST /run: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("python runner returned %s: %s", resp.Status, string(body))
	}
	return nil
}

func stopPythonRunner(sessionID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "POST", fmt.Sprintf("%s/stop?id=%s", pythonRunnerURL, sessionID), nil)
	if err != nil {
		log.Printf("Failed to create stop request for session %s: %v", sessionID, err)
		return
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("Failed to stop Python runner for session %s: %v", sessionID, err)
		return
	}
	resp.Body.Close()
}
```

**Step 2: Verify it compiles**

Run: `cd /home/pchero/tmp/hamsai_simple/go-service && go build -o hamsai-go .`
Expected: Binary `hamsai-go` built successfully.

**Step 3: Commit**

```bash
git add go-service/main.go
git commit -m "Add Go main with Stasis handler, ARI orchestration, and Python runner integration"
```

---

### Task 7: Python Service - FastAPI + Pipecat Pipeline

**Files:**
- Create: `python-service/requirements.txt`
- Create: `python-service/.env`
- Create: `python-service/main.py`
- Create: `python-service/pipeline.py`
- Create: `python-service/task.py`

**Step 1: Create requirements.txt**

```
# python-service/requirements.txt
fastapi
uvicorn
python-dotenv
loguru
pipecat-ai[silero,google,websocket]>=0.0.103
onnxruntime>=1.20.1
protobuf>=5.29.0
```

**Step 2: Create .env**

```bash
# python-service/.env
GOOGLE_APPLICATION_CREDENTIALS=/home/pchero/service_accounts/google_service_account.json

# Go service address for Pipecat WebSocket transport
PIPECATCALL_ADDRESS=localhost:8080
```

**Step 3: Create task.py (task manager)**

```python
# python-service/task.py
import asyncio
from typing import Dict
from loguru import logger


class TaskManager:
    def __init__(self):
        self._tasks: Dict[str, object] = {}
        self._lock = asyncio.Lock()

    async def add(self, id: str, task):
        async with self._lock:
            self._tasks[id] = task

    async def remove(self, id: str):
        async with self._lock:
            return self._tasks.pop(id, None)

    async def stop(self, id: str):
        async with self._lock:
            task = self._tasks.get(id)
            if not task:
                return False
            logger.info(f"Stopping pipeline task id='{id}'")
            try:
                await task.cancel()
                self._tasks.pop(id, None)
                return True
            except Exception as e:
                logger.error(f"Error stopping pipeline task id='{id}': {e}")
                return False


task_manager = TaskManager()
```

**Step 4: Create pipeline.py**

```python
# python-service/pipeline.py
import asyncio
import os
import time
from loguru import logger

# TTS
from pipecat.services.google.tts import GoogleTTSService

# STT
from pipecat.services.google.stt import GoogleSTTService
from pipecat.transcriptions.language import Language

# LLM - Use Google Gemini via OpenAI-compatible interface or native Google LLM
# Try Google native first, fall back to OpenAI-compatible
try:
    from pipecat.services.google.llm import GoogleLLMService
    HAS_GOOGLE_LLM = True
except ImportError:
    HAS_GOOGLE_LLM = False
    from pipecat.services.openai.llm import OpenAILLMService

from pipecat.processors.aggregators.openai_llm_context import OpenAILLMContext

# Pipeline
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.transports.websocket.client import (
    WebsocketClientParams,
    WebsocketClientTransport,
)

from task import task_manager

PIPECATCALL_ADDRESS = os.environ.get("PIPECATCALL_ADDRESS", "localhost:8080")
PIPECATCALL_WS_URL = "ws://" + PIPECATCALL_ADDRESS
PIPELINE_SESSION_TIMEOUT = 180  # seconds


def _parse_language(language_str: str) -> Language:
    try:
        return Language[language_str.replace("-", "_").upper()]
    except (KeyError, AttributeError):
        return Language.EN_US


def create_stt_service(language: str = None):
    lang = _parse_language(language) if language else Language.EN_US
    return GoogleSTTService(
        params=GoogleSTTService.InputParams(
            languages=[lang],
            model="latest_long",
            enable_automatic_punctuation=True,
            enable_interim_results=True,
        ),
    )


def create_tts_service(voice_id: str = None):
    return GoogleTTSService(
        voice_id=voice_id or "en-US-Chirp3-HD-Charon",
    )


def create_llm_service(llm_type: str, messages: list[dict]):
    valid_messages = [m for m in messages if m.get("role") and m.get("content")]

    if "." in llm_type:
        service_name, model_name = llm_type.split(".", 1)
    else:
        raise ValueError(f"Wrong LLM format: {llm_type}. Expected: 'service.model'")

    if service_name.lower() == "google":
        if HAS_GOOGLE_LLM:
            llm = GoogleLLMService(model=model_name)
        else:
            # Fallback: use OpenAI-compatible Gemini endpoint
            llm = OpenAILLMService(
                model=model_name,
                base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
            )
        ctx = OpenAILLMContext(messages=valid_messages)
        aggregator = llm.create_context_aggregator(ctx)
        return llm, aggregator
    else:
        raise ValueError(f"Unsupported LLM service: {service_name}")


def create_websocket_transport(direction: str, id: str, vad_analyzer=None):
    uri = f"{PIPECATCALL_WS_URL}/ws/pipecat/{id}?direction={direction}"
    logger.info(f"WebSocket transport URI: {uri}")

    return WebsocketClientTransport(
        uri=uri,
        params=WebsocketClientParams(
            serializer=ProtobufFrameSerializer(),
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            vad_analyzer=vad_analyzer,
            session_timeout=PIPELINE_SESSION_TIMEOUT,
        ),
    )


async def run_pipeline(
    id: str,
    llm_type: str,
    stt_language: str = None,
    tts_voice_id: str = None,
    llm_messages: list = None,
):
    total_start = time.monotonic()
    logger.info(f"Starting pipeline id={id}")

    if llm_messages is None:
        llm_messages = []

    transport_input = None
    transport_output = None
    task = None

    # Concurrent initialization
    init_tasks = {}

    async def init_stt_and_input_ws():
        stt_service = create_stt_service(language=stt_language)
        vad_analyzer = SileroVADAnalyzer(params=VADParams(stop_secs=0.8))
        transport = create_websocket_transport("input", id, vad_analyzer=vad_analyzer)
        return {"stt_service": stt_service, "transport_input": transport}

    async def init_tts():
        tts_service = create_tts_service(voice_id=tts_voice_id)
        return {"tts_service": tts_service}

    async def init_llm():
        llm_service, aggregator = create_llm_service(llm_type, llm_messages)
        return {"llm_service": llm_service, "llm_context_aggregator": aggregator}

    async def init_output_ws():
        transport = create_websocket_transport("output", id, vad_analyzer=None)
        return {"transport_output": transport}

    init_tasks["stt_input"] = asyncio.create_task(init_stt_and_input_ws())
    init_tasks["tts"] = asyncio.create_task(init_tts())
    init_tasks["llm"] = asyncio.create_task(init_llm())
    init_tasks["ws_output"] = asyncio.create_task(init_output_ws())

    try:
        results_list = await asyncio.gather(*init_tasks.values())
    except Exception as e:
        logger.error(f"Pipeline init failed: {e}")
        for t in init_tasks.values():
            if not t.done():
                t.cancel()
        raise

    results = {}
    for part in results_list:
        results.update(part)

    logger.info(f"All components initialized in {time.monotonic() - total_start:.3f}s")

    stt_service = results["stt_service"]
    tts_service = results["tts_service"]
    llm_service = results["llm_service"]
    llm_context_aggregator = results["llm_context_aggregator"]
    transport_input = results["transport_input"]
    transport_output = results["transport_output"]

    # Build pipeline
    pipeline = Pipeline([
        transport_input.input(),
        stt_service,
        llm_context_aggregator.user(),
        llm_service,
        tts_service,
        llm_context_aggregator.assistant(),
        transport_output.output(),
    ])

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            audio_out_sample_rate=16000,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )

    await task_manager.add(id, task)

    # Warmup: trigger initial LLM greeting
    await task.queue_frames([LLMRunFrame()])

    runner = PipelineRunner()
    logger.info(f"Total init: {time.monotonic() - total_start:.3f}s. Running pipeline id={id}")

    try:
        await runner.run(task)
    except asyncio.CancelledError:
        logger.info(f"Pipeline cancelled id={id}")
    except Exception as e:
        logger.error(f"Pipeline error id={id}: {e}")
    finally:
        logger.info(f"Cleaning up pipeline id={id}")
        if task:
            await task.cancel()
        if transport_input:
            await transport_input.cleanup()
        if transport_output:
            await transport_output.cleanup()
        await task_manager.remove(id)
        logger.info(f"Pipeline cleaned id={id}")
```

**Step 5: Create main.py**

```python
# python-service/main.py
import asyncio
import json
import sys
from typing import Optional, List
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from loguru import logger
from dotenv import load_dotenv

from pipeline import run_pipeline
from task import task_manager

load_dotenv(override=True)

app = FastAPI(title="Hamsai Pipecat Service")


class Message(BaseModel):
    role: Optional[str] = None
    content: Optional[str] = None

    class Config:
        extra = "ignore"


class PipelineRequest(BaseModel):
    id: Optional[str] = None
    llm_type: Optional[str] = None
    stt_type: Optional[str] = None
    stt_language: Optional[str] = None
    tts_type: Optional[str] = None
    tts_voice_id: Optional[str] = None
    llm_messages: Optional[List[Message]] = Field(default_factory=list)


@app.post("/run")
async def run_pipeline_endpoint(req: PipelineRequest):
    try:
        logger.info(json.dumps({
            "event": "run_request",
            "id": req.id,
            "llm_type": req.llm_type,
            "stt_type": req.stt_type,
            "tts_type": req.tts_type,
        }))

        async def wrapper():
            try:
                await run_pipeline(
                    req.id,
                    req.llm_type,
                    stt_language=req.stt_language,
                    tts_voice_id=req.tts_voice_id,
                    llm_messages=[m.model_dump() for m in req.llm_messages],
                )
            except Exception as e:
                logger.exception(f"Pipeline failed id={req.id}: {e}")

        asyncio.create_task(wrapper())
        return {"status": "ok"}

    except Exception as e:
        logger.exception(f"Run endpoint failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/stop")
async def stop_pipeline(id: str):
    logger.info(f"Stop request for id={id}")
    cancelled = await task_manager.stop(id)
    if not cancelled:
        raise HTTPException(404, f"No pipeline with id '{id}'")
    return {"status": "stopped", "id": id}


# Logger setup
logger.remove()
logger.add(sys.stdout, serialize=True)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
```

**Step 6: Install Python dependencies and verify**

Run: `cd /home/pchero/tmp/hamsai_simple/python-service && pip install -r requirements.txt`
Expected: All packages install successfully.

Run: `cd /home/pchero/tmp/hamsai_simple/python-service && python -c "from pipeline import create_stt_service, create_tts_service; print('imports ok')"`
Expected: `imports ok`

**Step 7: Commit**

```bash
git add python-service/
git commit -m "Add Python Pipecat service with Google STT/TTS/Gemini pipeline"
```

---

### Task 8: End-to-End Integration Verification

**Step 1: Start Docker infrastructure**

```bash
cd /home/pchero/tmp/hamsai_simple
docker compose -f docker/docker-compose.yml up --build -d
```

Verify: `docker compose -f docker/docker-compose.yml ps` — both containers running.
Verify ARI: `curl -s -u hamsai:hamsai123 http://localhost:8088/ari/asterisk/info | python3 -m json.tool | head -5`

**Step 2: Start Python service**

```bash
cd /home/pchero/tmp/hamsai_simple/python-service
GOOGLE_APPLICATION_CREDENTIALS=/home/pchero/service_accounts/google_service_account.json python main.py
```

Verify: `curl -s http://localhost:8000/docs` — FastAPI docs page loads.

**Step 3: Start Go service**

```bash
cd /home/pchero/tmp/hamsai_simple/go-service
go run .
```

Expected log: `Connected to ARI WebSocket` and `WebSocket server listening on :8080`.

**Step 4: Test with SIP client**

Use a SIP softphone (e.g., Opal, Linphone, or `pjsua`):
- SIP server: `localhost:5060` (Kamailio)
- Call any number (e.g., `1234`)

Expected flow in logs:
1. Go: `StasisStart: channel=... session=...`
2. Go: `Answered channel...`
3. Go: `Created ExternalMedia channel...`
4. Go: `Bridge created...`
5. Go: `Python pipeline started...`
6. Go: `Asterisk WebSocket connected...`
7. Go: `Pipecat input WS connected...`
8. Go: `Pipecat output WS connected...`
9. Go: `Audio bridge started...`
10. Python: Pipeline initialization logs
11. Caller hears AI greeting

**Step 5: Troubleshooting notes**

If Asterisk ExternalMedia WebSocket doesn't connect to Go:
- Verify `host.docker.internal` resolves from Asterisk container: `docker exec <container> ping -c1 host.docker.internal`
- Check Asterisk CLI logs: `docker exec -it <container> asterisk -rx "core show channels"`
- The `external_host` format may need adjustment. Try:
  - `host.docker.internal:8080/ws/asterisk/{id}` (full path)
  - Or just `host.docker.internal:8080` with session ID in `data` parameter

If Google services fail:
- Verify: `GOOGLE_APPLICATION_CREDENTIALS` is set and file exists
- Verify: GCP project has Speech-to-Text, Text-to-Speech, and Generative AI APIs enabled

If Pipecat GoogleLLMService doesn't exist:
- Check available: `python -c "from pipecat.services.google import llm; print(dir(llm))"`
- Fallback: modify `pipeline.py` to use `OpenAILLMService` with Gemini API key

**Step 6: Commit final state**

```bash
git add -A
git commit -m "Complete hamsai_simple voice AI system"
```
