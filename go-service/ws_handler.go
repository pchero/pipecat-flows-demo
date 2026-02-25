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
			log.Printf("Asterisk WS upgrade error session %s: %v", sessionID, err)
			return
		}
		log.Printf("Asterisk WebSocket connected for session %s", sessionID)

		select {
		case session.AstConnCh <- conn:
		default:
			log.Printf("Asterisk conn channel full for session %s", sessionID)
			conn.Close()
		}
	}
}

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
			log.Printf("Pipecat WS upgrade error session %s dir=%s: %v", sessionID, direction, err)
			return
		}
		log.Printf("Pipecat WebSocket connected session %s direction=%s", sessionID, direction)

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
