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
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
)

const (
	goWSListenAddr  = ":8080"
	pythonRunnerURL = "http://localhost:8000"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sm := NewSessionManager()
	ari := NewARIClient()

	mux := http.NewServeMux()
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

	ariConn, err := ari.ConnectEvents(ctx)
	if err != nil {
		log.Fatalf("Failed to connect to ARI: %v", err)
	}
	defer ariConn.Close()
	log.Println("Connected to ARI WebSocket")

	go ReadARIEvents(ctx, ariConn, func(event ARIEvent) {
		switch event.Type {
		case "StasisStart":
			// Skip ExternalMedia channels to avoid infinite loop
			if strings.HasPrefix(event.Channel.Name, "WebSocket/") {
				log.Printf("Skipping StasisStart for ExternalMedia channel %s", event.Channel.ID)
				return
			}
			go handleStasisStart(ctx, sm, ari, event)
		case "StasisEnd":
			go handleStasisEnd(sm, event)
		default:
			log.Printf("ARI event: %s", event.Type)
		}
	})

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

	// Cleanup runs exactly once via sync.Once when this function returns.
	// All session field writes happen before <-sessionCtx.Done(), so cleanup
	// never races with initialization.
	defer func() {
		sessionCancel()
		cleanupSession(sm, ari, session)
	}()

	// Answer the inbound channel
	if err := ari.AnswerChannel(sessionCtx, channelID); err != nil {
		log.Printf("Failed to answer channel %s: %v", channelID, err)
		return
	}
	log.Printf("Answered channel %s for session %s", channelID, sessionID)

	// Create ExternalMedia (Asterisk acts as WS server)
	em, err := ari.CreateExternalMedia(sessionCtx)
	if err != nil {
		log.Printf("Failed to create ExternalMedia session %s: %v", sessionID, err)
		return
	}
	session.EMChannelID = em.ID
	connectionID := em.ChannelVars["MEDIA_WEBSOCKET_CONNECTION_ID"]
	log.Printf("Created ExternalMedia %s connID=%s session %s", em.ID, connectionID, sessionID)

	// Connect to Asterisk's media WebSocket
	astConn, err := ari.ConnectAsteriskWS(sessionCtx, connectionID)
	if err != nil {
		log.Printf("Failed to connect Asterisk WS session %s: %v", sessionID, err)
		return
	}
	session.AstConn = astConn
	log.Printf("Connected to Asterisk media WS session %s", sessionID)

	// Create bridge and add both channels
	bridge, err := ari.CreateBridge(sessionCtx)
	if err != nil {
		log.Printf("Failed to create bridge session %s: %v", sessionID, err)
		return
	}
	session.BridgeID = bridge.ID

	if err := ari.AddChannelToBridge(sessionCtx, bridge.ID, channelID); err != nil {
		log.Printf("Failed to add inbound channel to bridge session %s: %v", sessionID, err)
		return
	}
	if err := ari.AddChannelToBridge(sessionCtx, bridge.ID, em.ID); err != nil {
		log.Printf("Failed to add EM channel to bridge session %s: %v", sessionID, err)
		return
	}
	log.Printf("Bridge %s ready [%s, %s] session %s", bridge.ID, channelID, em.ID, sessionID)

	// Start Python Pipecat pipeline
	if err := startPythonRunner(sessionCtx, sessionID); err != nil {
		log.Printf("Failed to start Python runner session %s: %v", sessionID, err)
		return
	}
	log.Printf("Python pipeline started session %s", sessionID)

	// Wait for Pipecat WebSocket connections
	select {
	case conn := <-session.PipecatInputCh:
		session.PipecatInputConn = conn
		log.Printf("Pipecat input WS connected session %s", sessionID)
	case <-time.After(30 * time.Second):
		log.Printf("Timeout waiting for Pipecat input WS session %s", sessionID)
		return
	case <-sessionCtx.Done():
		return
	}

	select {
	case conn := <-session.PipecatOutputCh:
		session.PipecatOutputConn = conn
		log.Printf("Pipecat output WS connected session %s", sessionID)
	case <-time.After(30 * time.Second):
		log.Printf("Timeout waiting for Pipecat output WS session %s", sessionID)
		return
	case <-sessionCtx.Done():
		return
	}

	BridgeAudio(session)
	log.Printf("Audio bridge started session %s", sessionID)

	// Block until session is cancelled (by StasisEnd or parent context).
	// All field writes are done above, so cleanup in defer cannot race.
	<-sessionCtx.Done()
}

func handleStasisEnd(sm *SessionManager, event ARIEvent) {
	channelID := event.Channel.ID
	log.Printf("StasisEnd: channel=%s", channelID)

	sm.mu.RLock()
	for _, s := range sm.sessions {
		if s.InboundChannelID == channelID {
			sm.mu.RUnlock()
			log.Printf("Cancelling session %s (StasisEnd channel %s)", s.ID, channelID)
			s.Cancel()
			return
		}
	}
	sm.mu.RUnlock()
}

func cleanupSession(sm *SessionManager, ari *ARIClient, session *Session) {
	session.cleanupOnce.Do(func() {
		log.Printf("Cleaning up session %s", session.ID)

		stopPythonRunner(session.ID)

		// Close WebSocket connections first to unblock bridge goroutines
		if session.AstConn != nil {
			session.AstConn.Close()
		}
		if session.PipecatInputConn != nil {
			session.PipecatInputConn.Close()
		}
		if session.PipecatOutputConn != nil {
			session.PipecatOutputConn.Close()
		}

		// Wait for bridge goroutines to exit before ARI cleanup
		session.BridgeWg.Wait()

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
	})
}

func startPythonRunner(ctx context.Context, sessionID string) error {
	reqBody := map[string]any{
		"id":       sessionID,
		"llm_type": "google.gemini-2.5-flash",
		"stt_type": "google",
		"stt_language": "en-US",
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
		log.Printf("Failed to create stop request session %s: %v", sessionID, err)
		return
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("Failed to stop Python runner session %s: %v", sessionID, err)
		return
	}
	resp.Body.Close()
}
