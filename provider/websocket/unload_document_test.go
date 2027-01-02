package websocket

import (
	"context"
	"testing"
	"time"

	"github.com/reearth/ygo/crdt"
)

func TestUnit_OnUnloadDocument_ReportsTheDetachedInstance(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	server := NewServer()
	old, _, err := server.getOrCreateRoom(ctx, "room")
	if err != nil {
		t.Fatal(err)
	}
	unloaded := make(chan *crdt.Doc, 2)
	server.releaseInflight(old)
	resume := make(chan struct{})
	defer close(resume)
	server.OnUnloadDocument = func(ctx context.Context, _ string) {
		unloaded <- UnloadedDocument(ctx)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}
	closed := make(chan error, 2)
	go func() { closed <- server.CloseRoom("room", true) }()
	next := func() *crdt.Doc {
		t.Helper()
		select {
		case doc := <-unloaded:
			return doc
		case err := <-closed:
			t.Fatalf("close returned before its unload hook: %v", err)
		case <-ctx.Done():
			t.Fatal("close did not reach its unload hook")
		}
		return nil
	}
	first := next()
	replacement, _, err := server.getOrCreateRoom(ctx, "room")
	if err != nil {
		t.Fatal(err)
	}
	if replacement == old {
		t.Fatal("the original room still occupies the slot during unload")
	}
	server.releaseInflight(replacement)
	go func() { closed <- server.CloseRoom("room", true) }()
	second := next()
	if first != old.doc || second != replacement.doc {
		t.Fatalf("unload documents = %p and %p, want %p and %p", first, second, old.doc, replacement.doc)
	}
}
