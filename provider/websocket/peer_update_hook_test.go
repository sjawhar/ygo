package websocket_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
	ygws "github.com/reearth/ygo/provider/websocket"
	ygsync "github.com/reearth/ygo/sync"
)

// Tests for Server.OnPeerUpdate, which runs in place of the room's own apply
// of a read-write peer's SyncStep2 or Update.

// tagsUntilPong sends a Ping and returns the outer tag of every frame read
// before its Pong.
func tagsUntilPong(t *testing.T, conn *gws.Conn, room string) []uint64 {
	t.Helper()
	hpSend(t, conn, room, tagPing, nil)
	var tags []uint64
	for {
		tag, _, err := hpRead(conn, room, 2*time.Second)
		require.NoError(t, err)
		if tag == tagPong {
			return tags
		}
		tags = append(tags, tag)
	}
}

// closeAfterStatuses reads frames until the connection closes, or until a
// Pong when it stays open, and returns the flag of every SyncStatus on the way
// and the close error (nil when a Pong came instead). Other frames are
// skipped.
func closeAfterStatuses(t *testing.T, conn *gws.Conn, room string) ([]uint64, *gws.CloseError) {
	t.Helper()
	var flags []uint64
	for {
		tag, body, err := hpRead(conn, room, 2*time.Second)
		if err != nil {
			var closed *gws.CloseError
			require.ErrorAs(t, err, &closed, "the connection must end with a close frame")
			return flags, closed
		}
		switch tag {
		case tagPong:
			return flags, nil
		case tagSyncStatus:
			flag, err := encoding.NewDecoder(body).ReadVarUint()
			require.NoError(t, err)
			flags = append(flags, flag)
		}
	}
}

// An update the hook refuses with a plain error is not in the room, reaches
// no other peer, and is answered SyncStatus(0); the peer is then closed with
// 4205 (Reset Connection), as @hocuspocus/server closes on any
// beforeHandleMessage rejection. The same client's next edit, which builds on
// the refused one, never reaches the room: without the close it would park
// there and be answered SyncStatus(1).
func TestInteg_OnPeerUpdate_RefusalClosesWithResetConnection(t *testing.T) {
	var calls atomic.Int32
	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(_ ygws.PeerUpdateInfo, apply func() error) error {
			if calls.Add(1) == 1 {
				return errors.New("refused")
			}
			return apply()
		}
	})
	editorDoc := crdt.New(crdt.WithClientID(7))
	editor := hpDial(t, ts, "room", false, editorDoc)
	watcher := hpDial(t, ts, "room", false, crdt.New(crdt.WithClientID(8)))
	// The editor's close leaves the watcher in the room, so it stays loaded.
	room := srv.GetDoc("room")

	hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "refused")))
	tag, body, err := hpRead(editor, "room", 2*time.Second)
	require.NoError(t, err)
	require.Equal(t, tagSyncStatus, tag)
	require.Equal(t, []byte{0}, body)
	// The same client's next edit. A write can fail once the close is under
	// way; the close below is what matters.
	_ = editor.WriteMessage(gws.BinaryMessage, hpFrame("room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "next"))))
	_ = editor.WriteMessage(gws.BinaryMessage, hpFrame("room", tagPing, nil))
	statuses, closed := closeAfterStatuses(t, editor, "room")
	assert.Empty(t, statuses, "the next edit must not be answered")
	require.NotNil(t, closed, "the refusal must close the connection")
	assert.Equal(t, 4205, closed.Code)
	assert.Equal(t, "Reset Connection", closed.Text)
	assert.Equal(t, int32(1), calls.Load(), "the next edit must not reach the hook")

	assert.Empty(t, room.GetText("t").ToString(), "a refused update must not reach the room")
	assert.Zero(t, room.PendingStats().Items, "the client's next edit must not park in the room")
	assert.NotContains(t, tagsUntilPong(t, watcher, "room"), tagSync, "a refused update must reach no other peer")
}

// A plain y-websocket connection, which has no SyncStatus, is closed the same
// way on a refusal.
func TestInteg_OnPeerUpdate_RefusalClosesAYWebsocketPeer(t *testing.T) {
	srv := ygws.NewServer()
	srv.OnPeerUpdate = func(ygws.PeerUpdateInfo, func() error) error { return errors.New("refused") }
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	doc := crdt.New(crdt.WithClientID(7))
	conn := dial(t, ts, "room")
	drainHandshake(t, conn, doc)

	require.NoError(t, conn.WriteMessage(gws.BinaryMessage, encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(tagSync)
		enc.WriteRaw(ygsync.EncodeUpdate(textUpdate(doc, "x")))
	})))
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := conn.ReadMessage()
	var closed *gws.CloseError
	require.ErrorAs(t, err, &closed)
	assert.Equal(t, 4205, closed.Code)
}

// The hook is handed the room, its document and the update's V1 bytes; apply
// applies the update exactly once, however often the hook calls it, and an
// applied update is broadcast and answered SyncStatus(1).
func TestInteg_OnPeerUpdate_ApplyRunsOnce(t *testing.T) {
	var (
		seen   ygws.PeerUpdateInfo
		second error
	)
	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(info ygws.PeerUpdateInfo, apply func() error) error {
			seen = info
			if err := apply(); err != nil {
				return err
			}
			second = apply()
			return nil
		}
	})
	editorDoc := crdt.New(crdt.WithClientID(7))
	editor := hpDial(t, ts, "room", false, editorDoc)
	watcher := hpDial(t, ts, "room", false, crdt.New(crdt.WithClientID(8)))
	var applied atomic.Int32
	unsubscribe := srv.GetDoc("room").OnUpdate(func([]byte, any) { applied.Add(1) })
	defer unsubscribe()

	update := textUpdate(editorDoc, "hello")
	hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(update))
	assert.Equal(t, []uint64{1}, syncStatuses(t, editor, "room"))
	assert.Equal(t, "hello", srv.GetDoc("room").GetText("t").ToString())
	assert.Equal(t, int32(1), applied.Load(), "the room applies the update once")
	require.ErrorIs(t, second, ygws.ErrPeerUpdateApplied)
	assert.Equal(t, "room", seen.Room)
	assert.Same(t, srv.GetDoc("room"), seen.Doc)
	assert.Equal(t, update, seen.Update)
	assert.Contains(t, tagsUntilPong(t, watcher, "room"), tagSync)
}

// A hook that refuses with a *PeerClose closes the peer with its code and
// reason after the SyncStatus(0).
func TestInteg_OnPeerUpdate_PeerCloseClosesWithItsCode(t *testing.T) {
	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(ygws.PeerUpdateInfo, func() error) error {
			return &ygws.PeerClose{Code: 4413, Reason: "document too large"}
		}
	})
	doc := crdt.New(crdt.WithClientID(7))
	conn := hpDial(t, ts, "room", false, doc)
	// The close leaves the room with no peer, which evicts it, so its document
	// is taken first.
	room := srv.GetDoc("room")

	hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(doc, "big")))
	tag, body, err := hpRead(conn, "room", 2*time.Second)
	require.NoError(t, err)
	require.Equal(t, tagSyncStatus, tag, "the SyncStatus comes before the close")
	assert.Equal(t, []byte{0}, body)
	_, _, err = hpRead(conn, "room", 2*time.Second)
	var closed *gws.CloseError
	require.ErrorAs(t, err, &closed)
	assert.Equal(t, 4413, closed.Code)
	assert.Equal(t, "document too large", closed.Text)
	assert.Empty(t, room.GetText("t").ToString(), "a refused update must not reach the room")
}

// Frames that arrived behind a refused update are not handled once the close
// is queued: they reach neither the hook nor the room, however long the hook
// took to refuse.
func TestInteg_OnPeerUpdate_FramesBehindARefusalAreDropped(t *testing.T) {
	tests := []struct {
		name     string
		refusal  error
		wantCode int
	}{
		{name: "PeerClose", refusal: &ygws.PeerClose{Code: 4413, Reason: "too large"}, wantCode: 4413},
		{name: "plain error", refusal: errors.New("refused"), wantCode: 4205},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
				srv.OnPeerUpdate = func(_ ygws.PeerUpdateInfo, apply func() error) error {
					if calls.Add(1) == 1 {
						time.Sleep(50 * time.Millisecond)
						return tt.refusal
					}
					return apply()
				}
			})
			doc := crdt.New(crdt.WithClientID(7))
			conn := hpDial(t, ts, "room", false, doc)
			// The close leaves the room with no peer, which evicts it, so its
			// document is taken first.
			room := srv.GetDoc("room")

			hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(doc, "refused")))
			// Five updates the room could take on their own, each from a
			// client of its own, sent while the hook is still deciding.
			for i := range 5 {
				other := crdt.New(crdt.WithClientID(crdt.ClientID(100 + i)))
				hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(other, "z")))
			}
			statuses, closed := closeAfterStatuses(t, conn, "room")
			assert.Equal(t, []uint64{0}, statuses, "only the refused update is answered")
			require.NotNil(t, closed, "the refusal must close the connection")
			assert.Equal(t, tt.wantCode, closed.Code)
			assert.Equal(t, int32(1), calls.Load(), "the hook runs once")
			assert.Empty(t, room.GetText("t").ToString(), "nothing behind the refusal lands")
		})
	}
}

// A close reason longer than a close frame carries is cut at a rune boundary,
// so the close still reaches the peer.
func TestInteg_OnPeerUpdate_LongCloseReasonIsCut(t *testing.T) {
	long := ""
	for range 200 {
		long += "é"
	}
	_, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(ygws.PeerUpdateInfo, func() error) error {
			return &ygws.PeerClose{Code: 4413, Reason: long}
		}
	})
	doc := crdt.New(crdt.WithClientID(7))
	conn := hpDial(t, ts, "room", false, doc)

	hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(doc, "big")))
	var closed *gws.CloseError
	for {
		_, _, err := hpRead(conn, "room", 2*time.Second)
		if err != nil {
			require.ErrorAs(t, err, &closed)
			break
		}
	}
	assert.Equal(t, 4413, closed.Code)
	assert.LessOrEqual(t, len(closed.Text), 123)
	assert.Equal(t, long[:122], closed.Text, "cut on the last whole rune within the frame")
}

// A *PeerClose code outside 1000 and 3000-4999 closes with 4205 instead; those
// are sent as given, the rule ServeHTTP applies to a context cause's code.
func TestInteg_OnPeerUpdate_PeerCloseCodeOutsideTheSendableRangeIsReset(t *testing.T) {
	tests := []struct {
		code     int
		wantCode int
		wantText string
	}{
		{code: 4413, wantCode: 4413, wantText: "custom"},
		{code: 3000, wantCode: 3000, wantText: "custom"},
		{code: 1000, wantCode: 1000, wantText: "custom"},
		{code: 1001, wantCode: 4205, wantText: "Reset Connection"},
		{code: 2999, wantCode: 4205, wantText: "Reset Connection"},
		{code: 5000, wantCode: 4205, wantText: "Reset Connection"},
		{code: 0, wantCode: 4205, wantText: "Reset Connection"},
	}
	for _, tt := range tests {
		t.Run(strconv.Itoa(tt.code), func(t *testing.T) {
			_, ts := hocuspocusServer(t, func(srv *ygws.Server) {
				srv.OnPeerUpdate = func(ygws.PeerUpdateInfo, func() error) error {
					return &ygws.PeerClose{Code: tt.code, Reason: "custom"}
				}
			})
			doc := crdt.New(crdt.WithClientID(7))
			conn := hpDial(t, ts, "room", false, doc)

			hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(doc, "x")))
			_ = conn.WriteMessage(gws.BinaryMessage, hpFrame("room", tagPing, nil))
			statuses, closed := closeAfterStatuses(t, conn, "room")
			assert.Equal(t, []uint64{0}, statuses)
			require.NotNil(t, closed, "the refusal must close the connection")
			assert.Equal(t, tt.wantCode, closed.Code)
			assert.Equal(t, tt.wantText, closed.Text)
		})
	}
}

// When the hook calls apply and the room itself does not take the update (it
// overflows MaxPendingItems), the peer is answered as without a hook:
// SyncStatus(0), and the connection stays, whether the hook returns apply's
// error or not.
func TestInteg_OnPeerUpdate_RoomRefusalThroughApplyKeepsTheConnection(t *testing.T) {
	var applyErr error
	_, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.MaxPendingItems = 2
		srv.OnPeerUpdate = func(_ ygws.PeerUpdateInfo, apply func() error) error {
			applyErr = apply()
			return applyErr
		}
	})
	doc := crdt.New(crdt.WithClientID(7))
	conn := hpDial(t, ts, "room", false, doc)

	hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(parkingUpdate(t, 5)))
	assert.Equal(t, []uint64{0}, syncStatuses(t, conn, "room"), "the connection stays")
	require.Error(t, applyErr)
}

// Once apply has succeeded the update is in the room, so it is broadcast and
// answered SyncStatus(1) whatever the hook returns after it.
func TestInteg_OnPeerUpdate_AnAppliedUpdateIsBroadcastWhateverTheHookReturns(t *testing.T) {
	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(_ ygws.PeerUpdateInfo, apply func() error) error {
			require.NoError(t, apply())
			return &ygws.PeerClose{Code: 4413, Reason: "late"}
		}
	})
	editorDoc := crdt.New(crdt.WithClientID(7))
	editor := hpDial(t, ts, "room", false, editorDoc)
	watcher := hpDial(t, ts, "room", false, crdt.New(crdt.WithClientID(8)))

	hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "kept")))
	assert.Equal(t, []uint64{1}, syncStatuses(t, editor, "room"), "the socket stays open")
	assert.Equal(t, "kept", srv.GetDoc("room").GetText("t").ToString())
	assert.Contains(t, tagsUntilPong(t, watcher, "room"), tagSync)
}

// A hook that panics before applying refuses the update and, like a plain
// error, closes the peer with 4205.
func TestInteg_OnPeerUpdate_PanicBeforeApplyRefusesAndCloses(t *testing.T) {
	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(ygws.PeerUpdateInfo, func() error) error { panic("boom") }
	})
	doc := crdt.New(crdt.WithClientID(7))
	conn := hpDial(t, ts, "room", false, doc)
	room := srv.GetDoc("room")

	hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(doc, "x")))
	_ = conn.WriteMessage(gws.BinaryMessage, hpFrame("room", tagPing, nil))
	statuses, closed := closeAfterStatuses(t, conn, "room")
	assert.Equal(t, []uint64{0}, statuses)
	require.NotNil(t, closed, "the refusal must close the connection")
	assert.Equal(t, 4205, closed.Code)
	assert.Empty(t, room.GetText("t").ToString())
}

// An apply called after the hook returned applies nothing and returns
// ErrPeerUpdateHookReturned: by then the peer has been answered and the update
// was not broadcast, so applying it would leave the room holding an edit no
// other peer has.
func TestInteg_OnPeerUpdate_ApplyAfterReturnAppliesNothing(t *testing.T) {
	late := make(chan error, 1)
	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(_ ygws.PeerUpdateInfo, apply func() error) error {
			go func() {
				time.Sleep(20 * time.Millisecond)
				late <- apply()
			}()
			return nil
		}
	})
	editorDoc := crdt.New(crdt.WithClientID(7))
	editor := hpDial(t, ts, "room", false, editorDoc)
	watcher := hpDial(t, ts, "room", false, crdt.New(crdt.WithClientID(8)))
	room := srv.GetDoc("room")

	hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "late")))
	_ = editor.WriteMessage(gws.BinaryMessage, hpFrame("room", tagPing, nil))
	statuses, _ := closeAfterStatuses(t, editor, "room")
	assert.Equal(t, []uint64{0}, statuses)
	select {
	case err := <-late:
		require.ErrorIs(t, err, ygws.ErrPeerUpdateHookReturned)
	case <-time.After(2 * time.Second):
		t.Fatal("the late apply never returned")
	}
	assert.Empty(t, room.GetText("t").ToString(), "a late apply must not reach the room")
	assert.NotContains(t, tagsUntilPong(t, watcher, "room"), tagSync)
}

// A read-only peer's update never reaches the hook: it is dropped as before.
func TestInteg_OnPeerUpdate_NotCalledForReadOnlyPeers(t *testing.T) {
	var calls atomic.Int32
	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.Authorize = readOnlyByHeader
		srv.OnPeerUpdate = func(_ ygws.PeerUpdateInfo, apply func() error) error {
			calls.Add(1)
			return apply()
		}
	})
	doc := crdt.New(crdt.WithClientID(7))
	conn := hpDial(t, ts, "room", true, doc)

	hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(doc, "x")))
	assert.Equal(t, []uint64{0}, syncStatuses(t, conn, "room"))
	assert.Zero(t, calls.Load())
	assert.Empty(t, srv.GetDoc("room").GetText("t").ToString())
}

// With no hook a peer's update is applied, broadcast and answered as before.
func TestInteg_OnPeerUpdate_NilHookAppliesAsBefore(t *testing.T) {
	srv, ts := hocuspocusServer(t, nil)
	editorDoc := crdt.New(crdt.WithClientID(7))
	editor := hpDial(t, ts, "room", false, editorDoc)
	watcher := hpDial(t, ts, "room", false, crdt.New(crdt.WithClientID(8)))

	hpSend(t, editor, "room", tagSyncReply, ygsync.EncodeUpdate(textUpdate(editorDoc, "plain")))
	assert.Equal(t, []uint64{1}, syncStatuses(t, editor, "room"))
	assert.Equal(t, "plain", srv.GetDoc("room").GetText("t").ToString())
	assert.Contains(t, tagsUntilPong(t, watcher, "room"), tagSync)
}

// An apply called while the first one is still running, from a document
// observer that apply fires, returns ErrPeerUpdateApplied instead of waiting
// on the first: the update is applied once and the room's later writes go
// through.
func TestInteg_OnPeerUpdate_ApplyFromAnObserverOfTheApplyReturnsApplied(t *testing.T) {
	nested := make(chan error, 1)
	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(info ygws.PeerUpdateInfo, apply func() error) error {
			unsubscribe := info.Doc.OnUpdate(func([]byte, any) {
				select {
				case nested <- apply():
				default:
				}
			})
			defer unsubscribe()
			return apply()
		}
	})
	editorDoc := crdt.New(crdt.WithClientID(7))
	editor := hpDial(t, ts, "room", false, editorDoc)

	hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "once")))
	select {
	case err := <-nested:
		require.ErrorIs(t, err, ygws.ErrPeerUpdateApplied)
	case <-time.After(2 * time.Second):
		t.Fatal("the nested apply never returned")
	}
	assert.Equal(t, []uint64{1}, syncStatuses(t, editor, "room"))
	assert.Equal(t, "once", srv.GetDoc("room").GetText("t").ToString())
}

// A nil *PeerClose the hook returns as its error refuses like a plain error:
// the peer is closed with 4205.
func TestInteg_OnPeerUpdate_NilPeerCloseClosesWithResetConnection(t *testing.T) {
	_, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(ygws.PeerUpdateInfo, func() error) error {
			var refusal *ygws.PeerClose
			return refusal
		}
	})
	doc := crdt.New(crdt.WithClientID(7))
	conn := hpDial(t, ts, "room", false, doc)

	hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(doc, "x")))
	_ = conn.WriteMessage(gws.BinaryMessage, hpFrame("room", tagPing, nil))
	statuses, closed := closeAfterStatuses(t, conn, "room")
	assert.Equal(t, []uint64{0}, statuses)
	require.NotNil(t, closed, "the refusal must close the connection")
	assert.Equal(t, 4205, closed.Code)
	assert.NotPanics(t, func() { _ = (*ygws.PeerClose)(nil).Error() })
}

// An apply the hook started but that is still running when the hook returns
// finishes before the peer is answered. The observer holds the apply open until
// the test has seen no answer arrive, so without the wait the test fails.
func TestInteg_OnPeerUpdate_AnswerWaitsForAnApplyStillRunning(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseApply := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseApply)
	hookReturned := make(chan struct{})
	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnPeerUpdate = func(info ygws.PeerUpdateInfo, apply func() error) error {
			started := make(chan struct{})
			var once sync.Once
			info.Doc.OnUpdate(func([]byte, any) {
				once.Do(func() {
					close(started)
					<-release
				})
			})
			go func() { _ = apply() }()
			<-started
			close(hookReturned)
			return nil
		}
	})
	editorDoc := crdt.New(crdt.WithClientID(7))
	editor := hpDial(t, ts, "room", false, editorDoc)

	hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "slow")))
	select {
	case <-hookReturned:
	case <-time.After(2 * time.Second):
		t.Fatal("the hook never returned")
	}
	answered := make(chan uint64, 1)
	go func() {
		defer close(answered)
		for {
			tag, body, err := hpRead(editor, "room", 5*time.Second)
			if err != nil {
				return
			}
			if tag == tagSyncStatus {
				if flag, err := encoding.NewDecoder(body).ReadVarUint(); err == nil {
					answered <- flag
				}
				return
			}
		}
	}()
	// The window only bounds the search for an early answer: with the wait, no
	// answer can arrive before the release, so a slow machine cannot fail it.
	select {
	case flag := <-answered:
		t.Fatalf("the peer was answered %d before its apply finished", flag)
	case <-time.After(100 * time.Millisecond):
	}
	releaseApply()
	flag, ok := <-answered
	require.True(t, ok, "no SyncStatus after the apply finished")
	assert.Equal(t, uint64(1), flag)
	assert.Equal(t, "slow", srv.GetDoc("room").GetText("t").ToString())
}

// landingFault is a room with space for one waiting struct, which client 8's "m"
// takes until the page's "n" arrives. The page, client 7, typed "n" before the
// "m" and "xy" after it. Its copy of the "m" reads "M", so a text that shows "M"
// has lost the bytes that arrived first.
type landingFault struct {
	ts *httptest.Server
	// room is the server's document, and seen has what other was sent.
	room, seen *crdt.Doc
	// editor is the page's connection and other client 8's.
	editor, other *gws.Conn
	// page is what client 7 has and author what client 8 has.
	page, author *crdt.Doc
	// n is the page's first update and everything all that it has.
	n, everything []byte
	// landing holds the func() error that checks a waiting message as it lands.
	landing atomic.Value
	// retries answers the room's Doc.SetGuardedRetry.
	retries retryLimit
}

func newLandingFault(t *testing.T, hook ygws.PeerUpdateHook) *landingFault {
	t.Helper()
	f := &landingFault{seen: crdt.New(), page: crdt.New(crdt.WithClientID(7)), author: crdt.New(crdt.WithClientID(8))}
	f.n = typed(f.page, "n")
	m := f.typedAfterN(t, f.author, "m")
	require.NoError(t, crdt.ApplyUpdateV1(f.page, f.typedAfterN(t, crdt.New(crdt.WithClientID(8)), "M"), nil))
	typed(f.page, "xy")
	f.everything = crdt.EncodeStateAsUpdateV1(f.page, nil)
	f.landing.Store(func() error { return errCheckRefused })

	srv, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.MaxPendingItems = 1
		srv.OnPeerUpdate = hook
		srv.OnLoadDocument = func(_ context.Context, _ string, doc *crdt.Doc) error {
			doc.SetApplyCheck(func(origin any, _ *crdt.ApplyView) error {
				if _, landing := origin.(*crdt.GuardedLanding); landing {
					return f.landing.Load().(func() error)()
				}
				return nil
			})
			doc.SetJudgedOrigins(func(any) bool { return true })
			doc.SetGuardedParking(true)
			doc.SetStagedReplay(func(any) []crdt.OwedPart { return nil })
			doc.SetGuardedRetry(f.retries.retry)
			return nil
		}
	})
	f.ts = ts
	f.other = hpDial(t, ts, "room", false, crdt.New())
	f.editor = hpDial(t, ts, "room", false, crdt.New())
	f.room = srv.GetDoc("room")
	hpSend(t, f.other, "room", tagSync, ygsync.EncodeUpdate(m))
	require.Equal(t, []uint64{1}, syncStatuses(t, f.other, "room"))
	require.Equal(t, 1, f.room.PendingStats().Guarded)
	return f
}

// typed adds s at the end of doc's text and returns the update of it.
func typed(doc *crdt.Doc, s string) []byte {
	text, before := doc.GetText("t"), doc.StateVector()
	end := text.Len()
	doc.Transact(func(txn *crdt.Transaction) { text.Insert(txn, end, s, nil) })
	return crdt.EncodeStateAsUpdateV1(doc, before)
}

// typedAfterN gives doc the page's "n" and returns the update of s typed after it.
func (f *landingFault) typedAfterN(t *testing.T, doc *crdt.Doc, s string) []byte {
	t.Helper()
	require.NoError(t, crdt.ApplyUpdateV1(doc, f.n, nil))
	return typed(doc, s)
}

// retryLimit allows a retry once for each connection and progress, and keeps each
// question that it was asked.
type retryLimit struct {
	mu    sync.Mutex
	tried map[any]retryAsked
	asked []retryAsked
}

// retryAsked is one question. Connection counts from 1 in the order in which the
// connections first asked.
type retryAsked struct {
	Connection int
	Progress   uint64
	Allowed    bool
}

func (l *retryLimit) retry(origin any, progress uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.tried == nil {
		l.tried = make(map[any]retryAsked)
	}
	last, again := l.tried[origin]
	if !again {
		last.Connection = len(l.tried) + 1
	}
	now := retryAsked{last.Connection, progress, !again || last.Progress != progress}
	l.tried[origin] = now
	l.asked = append(l.asked, now)
	return now.Allowed
}

// take returns the questions since it was last called.
func (l *retryLimit) take() []retryAsked {
	l.mu.Lock()
	defer l.mu.Unlock()
	asked := l.asked
	l.asked = nil
	return asked
}

// reconnect ends the client's connection old and connects doc again as
// @hocuspocus/provider does: it sends the state vector of doc, and answers the
// room's with a SyncStep2 of all that the room does not have.
func (f *landingFault) reconnect(t *testing.T, old *gws.Conn, doc *crdt.Doc) *gws.Conn {
	t.Helper()
	_ = old.Close()
	conn := dialReadOnly(t, f.ts, "room", false)
	hpSend(t, conn, "room", tagSync, ygsync.EncodeSyncStep1(doc))
	for {
		tag, body, err := hpRead(conn, "room", 2*time.Second)
		require.NoError(t, err)
		if tag != tagSync {
			continue
		}
		answer, err := ygsync.ApplySyncMessage(doc, body, nil)
		require.NoError(t, err)
		if answer != nil {
			hpSend(t, conn, "room", tagSync, answer)
		}
		kind, _, err := ygsync.ReadSyncMessage(body)
		require.NoError(t, err)
		if kind == ygsync.MsgSyncStep2 {
			return conn
		}
	}
}

// catchUp applies to doc every sync message that conn was sent, and returns how
// many there were.
func catchUp(t *testing.T, conn *gws.Conn, doc *crdt.Doc) int {
	t.Helper()
	hpSend(t, conn, "room", tagPing, nil)
	for n := 0; ; {
		tag, body, err := hpRead(conn, "room", 2*time.Second)
		require.NoError(t, err)
		switch tag {
		case tagPong:
			return n
		case tagSync:
			_, err := ygsync.ApplySyncMessage(doc, body, nil)
			require.NoError(t, err)
			n++
		}
	}
}

// relayed is the text of what other was sent since it was last read, which it
// also applies to seen.
func (f *landingFault) relayed(t *testing.T) string {
	t.Helper()
	updates, _ := updatesUntilPong(t, f.other, "room")
	replica := crdt.New()
	for _, update := range updates {
		require.NoError(t, crdt.ApplyUpdateV1(replica, update, nil))
		require.NoError(t, crdt.ApplyUpdateV1(f.seen, update, nil))
	}
	return replica.GetText("t").ToString()
}

// A check that panics while the page's frame is applied leaves the page with text
// that the room does not have, so the frame is not answered as saved. Where
// nothing of it went in, the hook has not applied it, and the peer is closed as
// after any refusal, whether the hook lets the panic through or not. Where a part
// went in, the document returns an error, and the peer is answered as without a
// hook. The page's next connection saves it all once the check passes.
func TestInteg_OnPeerUpdate_AnApplyThatPanicsIsNotAnsweredAsSaved(t *testing.T) {
	for _, tt := range []struct {
		name string
		// nFirst sends the "n" before the frame, so that nothing of the frame can
		// go in ahead of the "m".
		nFirst, recovers bool
		// wantCode is the close's, or 0 where the connection stays.
		wantCode    int
		wantRelayed string
	}{
		{name: "nothing of the frame is in", nFirst: true, wantCode: 4205},
		{name: "nothing of the frame is in and the hook recovers", nFirst: true, recovers: true, wantCode: 4205},
		{name: "the first part of the frame is in", wantRelayed: "n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newLandingFault(t, func(_ ygws.PeerUpdateInfo, apply func() error) error {
				if tt.recovers {
					defer func() { _ = recover() }()
				}
				return apply()
			})
			if tt.nFirst {
				hpSend(t, f.editor, "room", tagSync, ygsync.EncodeUpdate(f.n))
				require.Equal(t, []uint64{1}, syncStatuses(t, f.editor, "room"))
				require.Equal(t, "n", f.room.GetText("t").ToString())
				require.Equal(t, 1, f.room.PendingStats().Guarded, "the refused landing leaves the message waiting")
			}
			f.relayed(t)
			f.landing.Store(func() error { panic("the landing's check panics") })

			hpSend(t, f.editor, "room", tagSync, ygsync.EncodeUpdate(f.everything))
			_ = f.editor.WriteMessage(gws.BinaryMessage, hpFrame("room", tagPing, nil))
			statuses, closed := closeAfterStatuses(t, f.editor, "room")

			require.Equal(t, []uint64{0}, statuses, "the room lacks what the page typed after the message")
			if tt.wantCode == 0 {
				assert.Nil(t, closed)
			} else {
				require.NotNil(t, closed, "the page sends the frame again only once it reconnects")
				assert.Equal(t, tt.wantCode, closed.Code)
			}
			assert.Equal(t, "n", f.room.GetText("t").ToString())
			assert.Equal(t, crdt.StateVector{7: 1}, f.room.StateVector())
			assert.Equal(t, 1, f.room.PendingStats().Guarded, "the message still waits")
			held, err := crdt.DocContainsUpdateV1(f.room, f.everything)
			require.NoError(t, err)
			assert.False(t, held, "the page has text to send again")
			assert.Equal(t, tt.wantRelayed, f.relayed(t), "other peers are sent only what the room saved")

			f.landing.Store(func() error { return nil })
			again := hpDial(t, f.ts, "room", false, crdt.New())
			hpSend(t, again, "room", tagSync, ygsync.EncodeUpdate(f.everything))
			assert.Equal(t, []uint64{1}, syncStatuses(t, again, "room"))
			assert.Equal(t, "nmxy", f.room.GetText("t").ToString())
			assert.Zero(t, f.room.PendingStats().Guarded)
			f.relayed(t)
			assert.Equal(t, "nmxy", f.seen.GetText("t").ToString())
		})
	}
}

// The document also raises the panic of a check that runs once the update has
// committed. The room has the update then, so it is answered and relayed as saved.
func TestInteg_OnPeerUpdate_AnApplyThatPanicsAfterItsCommitIsAnsweredAsSaved(t *testing.T) {
	f := newLandingFault(t, func(_ ygws.PeerUpdateInfo, apply func() error) error { return apply() })
	f.landing.Store(func() error { panic("the landing's check panics") })

	hpSend(t, f.editor, "room", tagSync, ygsync.EncodeUpdate(f.n))

	assert.Equal(t, []uint64{1}, syncStatuses(t, f.editor, "room"), "the connection stays")
	assert.Equal(t, "n", f.room.GetText("t").ToString())
	assert.Equal(t, 1, f.room.PendingStats().Guarded)
	assert.Equal(t, "n", f.relayed(t))
}

// A message whose landing failed waits although the room has all that it needs. The
// client reconnect repeats it, which has it tried again, whether or not the queue
// has space for what the client typed since. The bytes that arrived first land, and
// the page that stayed connected is sent all of it.
func TestInteg_OnPeerUpdate_AClientReconnectLandsAMessageWhoseCheckFailed(t *testing.T) {
	for _, tt := range []struct {
		name  string
		limit int
		// alone has client 8 reconnect, which has nothing but the message.
		alone bool
		text  string
	}{
		{"the message alone, a full queue", 1, true, "nm"},
		{"the message alone, spare space", 8, true, "nm"},
		{"new text after it, a full queue", 1, false, "nmxy"},
		{"new text after it, spare space", 8, false, "nmxy"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newLandingFault(t, func(_ ygws.PeerUpdateInfo, apply func() error) error { return apply() })
			f.room.SetMaxPendingItems(tt.limit)
			hpSend(t, f.editor, "room", tagSync, ygsync.EncodeUpdate(f.n))
			require.Equal(t, []uint64{1}, syncStatuses(t, f.editor, "room"))
			require.Equal(t, "n", f.room.GetText("t").ToString())
			require.Equal(t, 1, f.room.PendingStats().Guarded)
			require.Empty(t, f.retries.take())
			f.landing.Store(func() error { return nil })
			old, doc, stays := f.editor, f.page, f.other
			if tt.alone {
				old, doc, stays = f.other, f.author, f.editor
			}

			again := f.reconnect(t, old, doc)

			assert.Equal(t, []uint64{1}, syncStatuses(t, again, "room"))
			assert.Equal(t, []retryAsked{{1, 0, true}}, f.retries.take())
			assert.Equal(t, tt.text, f.room.GetText("t").ToString())
			assert.Zero(t, f.room.PendingStats().Guarded)
			seen := crdt.New()
			require.NoError(t, crdt.ApplyUpdateV1(seen, f.n, nil))
			catchUp(t, stays, seen)
			assert.Equal(t, tt.text, seen.GetText("t").ToString())
		})
	}
}

// After the close with 4205, all of the frame is in the room or waits there. The
// client reconnect sends again what waits, which lands it all.
func TestInteg_OnPeerUpdate_AClientReconnectAfterAPanicSavesTheWholeFrame(t *testing.T) {
	for _, limit := range []int{2, 8} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			f := newLandingFault(t, func(_ ygws.PeerUpdateInfo, apply func() error) error { return apply() })
			f.room.SetMaxPendingItems(limit)
			f.landing.Store(func() error { panic("the landing's check panics") })
			hpSend(t, f.editor, "room", tagSync, ygsync.EncodeUpdate(f.everything))
			_ = f.editor.WriteMessage(gws.BinaryMessage, hpFrame("room", tagPing, nil))
			statuses, closed := closeAfterStatuses(t, f.editor, "room")
			require.Equal(t, []uint64{0}, statuses)
			require.NotNil(t, closed)
			require.Equal(t, 4205, closed.Code)
			require.Equal(t, 2, f.room.PendingStats().Guarded)
			require.Empty(t, f.retries.take())
			f.landing.Store(func() error { return nil })

			again := f.reconnect(t, f.editor, f.page)

			assert.Equal(t, []uint64{1}, syncStatuses(t, again, "room"))
			assert.Equal(t, []retryAsked{{1, 0, true}}, f.retries.take())
			assert.Equal(t, "nmxy", f.room.GetText("t").ToString())
			assert.Zero(t, f.room.PendingStats().Guarded)
		})
	}
}

// A retry offers each waiting message that is ready. One that lands before the
// landing of another panics stays in the room, and the other page is sent it and
// nothing of the refused frame.
func TestInteg_OnPeerUpdate_AMessageThatLandsBeforeAPanicIsRelayed(t *testing.T) {
	f := newLandingFault(t, func(_ ygws.PeerUpdateInfo, apply func() error) error { return apply() })
	f.room.SetMaxPendingItems(8)
	k := f.typedAfterN(t, crdt.New(crdt.WithClientID(9)), "k")
	hpSend(t, f.other, "room", tagSync, ygsync.EncodeUpdate(k))
	require.Len(t, syncStatuses(t, f.other, "room"), 1)
	hpSend(t, f.editor, "room", tagSync, ygsync.EncodeUpdate(f.n))
	require.Equal(t, []uint64{1}, syncStatuses(t, f.editor, "room"))
	require.Equal(t, 2, f.room.PendingStats().Guarded)
	require.Equal(t, 1, catchUp(t, f.other, f.seen))
	message := func(client crdt.ClientID) crdt.GuardedMessage {
		return crdt.GuardedMessage{ID: client, Ranges: map[crdt.ClientID][]crdt.ClockRange{client: {{Clock: 0, Len: 1}}}}
	}
	var checks atomic.Int32
	f.landing.Store(func() error {
		switch checks.Add(1) {
		case 1:
			return &crdt.HeldMessagesError{Messages: []crdt.GuardedMessage{message(8), message(9)}}
		case 2:
			return nil
		}
		panic("the landing's check panics")
	})

	again := f.reconnect(t, f.editor, f.page)
	_ = again.WriteMessage(gws.BinaryMessage, hpFrame("room", tagPing, nil))
	statuses, closed := closeAfterStatuses(t, again, "room")

	require.Equal(t, []uint64{0}, statuses)
	require.NotNil(t, closed)
	assert.Equal(t, 4205, closed.Code)
	assert.Equal(t, int32(3), checks.Load())
	assert.Equal(t, []retryAsked{{1, 0, true}}, f.retries.take())
	assert.Equal(t, "nm", f.room.GetText("t").ToString())
	assert.Equal(t, 1, f.room.PendingStats().Guarded)
	assert.Equal(t, 1, catchUp(t, f.other, f.seen))
	assert.Equal(t, "nm", f.seen.GetText("t").ToString())
	assert.Equal(t, f.room.StateVector(), f.seen.StateVector())
	assert.Zero(t, f.seen.PendingStats().Items)

	last := f.reconnect(t, again, f.page)
	assert.Equal(t, []uint64{1}, syncStatuses(t, last, "room"))
	assert.Empty(t, f.retries.take(), "the page does not repeat the message that still waits")
	assert.Equal(t, "nmxy", f.room.GetText("t").ToString())
	catchUp(t, f.other, f.seen)
	assert.Equal(t, "nmxy", f.seen.GetText("t").ToString())
}
