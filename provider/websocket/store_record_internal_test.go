package websocket

import (
	"reflect"
	"sync"
	"testing"
	"time"
)

// Tests for the order in which a room's record of its stores (roomStores)
// runs what a store releases: the relay of a rewritten commit that waited
// for the store (Server.RelayRewrittenOnceStored), then the answers.

type storeRecordAdapter struct{}

func (storeRecordAdapter) LoadDoc(string) ([]byte, error)   { return nil, nil }
func (storeRecordAdapter) StoreUpdate(string, []byte) error { return nil }

func storeRecordServer() *Server {
	s := NewServerWithPersistence(storeRecordAdapter{})
	s.AnswerOnceStored = true
	return s
}

// A relay a store releases has run before an answer that waits for the same
// store goes out, also an answer registered while the relay still runs, which
// is then ready at once: so neither a sender's status nor a close queued
// behind it overtakes the relay of its own commit.
func TestUnit_RoomStores_ARelayRunsBeforeAnAnswerItsStoreReleases(t *testing.T) {
	s, r := storeRecordServer(), &room{}
	update := []byte{1}
	r.stores.arm(update, nil)
	o := r.stores.open[updateKey(update)]
	started, unblock := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var order []string
	note := func(what string) {
		mu.Lock()
		order = append(order, what)
		mu.Unlock()
	}
	r.stores.relayOnceStored(o, func() {
		close(started)
		<-unblock
		note("relay")
	})
	stored := make(chan struct{})
	go func() {
		s.noteStored(r, update, true)
		close(stored)
	}()
	<-started
	answered := make(chan struct{})
	go func() {
		r.stores.after(func() { note("answer") })
		close(answered)
	}()
	select {
	case <-answered:
	case <-time.After(100 * time.Millisecond):
	}
	close(unblock)
	<-stored
	<-answered
	if want := []string{"relay", "answer"}; !reflect.DeepEqual(order, want) {
		t.Fatalf("ran %v, want %v", order, want)
	}
}

// A relay registered for a commit whose store is already reported runs at
// once when the commit was stored, and never when it was not.
func TestUnit_RoomStores_ARelayForASettledStoreRunsOnlyIfItStored(t *testing.T) {
	for _, stored := range []bool{true, false} {
		s, r := storeRecordServer(), &room{}
		update := []byte{1}
		r.stores.arm(update, nil)
		o := r.stores.open[updateKey(update)]
		s.noteStored(r, update, stored)
		ran := false
		r.stores.relayOnceStored(o, func() { ran = true })
		if ran != stored {
			t.Fatalf("stored=%t: the relay ran: %t", stored, ran)
		}
	}
}
