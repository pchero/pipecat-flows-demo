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
