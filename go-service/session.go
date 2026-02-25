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
	PipecatInputConn  *websocket.Conn
	PipecatOutputConn *websocket.Conn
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
