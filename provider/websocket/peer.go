package websocket

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gws "github.com/gorilla/websocket"
	"golang.org/x/time/rate"

	"github.com/reearth/ygo/awareness"
	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
	ygsync "github.com/reearth/ygo/sync"
)

// peer is one connected WebSocket client.
type peer struct {
	conn       *gws.Conn
	wmu        sync.Mutex // serialises concurrent writes
	closed     bool       // H2: true after handleDisconnect; guarded by wmu
	room       *room
	roomName   string              // C1: name used to delete room when empty
	server     *Server             // C1: back-reference for room map cleanup
	done       chan struct{}       // H1: closed when the read loop exits
	clientIDs  map[uint64]struct{} // awareness clientIDs controlled by this peer
	cidMu      sync.Mutex
	writeCh    chan []byte   // buffered queue drained by runWriter goroutine
	writerDone chan struct{} // closed when runWriter exits
	// Byte-budget accounting under wmu, kept only when writeBudget > 0, with
	// the handshake numbered handshakeFrom to handshakeTo so it stays uncharged.
	queuedBytes   int64
	enqueued      uint64
	dequeued      uint64
	handshakeFrom uint64
	handshakeTo   uint64
	writeBudget   int64 // Server.PeerWriteQueueBytes when the peer connected
	// awarenessWhileRO is ConnectionConfig.AwarenessWhileReadOnly. While
	// readOnly is set, the peer's awareness is applied and relayed as a
	// read-write peer's, instead of answered with the empty response. It is
	// set with readOnly, and only the read loop reads it.
	awarenessWhileRO bool
	// needsResync is set (under wmu) when a broadcast is dropped because writeCh
	// was full under SlowPeerResync. runWriter clears it and sends a full-state
	// resync once the queue drains, so the peer converges without a reconnect.
	needsResync         bool
	queueClosed         bool          // set under wmu when the frame cap or byte budget closes the peer, or a write to it fails while the read loop takes its input (stopWriting); later frames are dropped unlogged
	closeCode           int           // #104: WS close code queued via enqueueClose or sent for a cancel cause (0 = none); see closingLocked
	closeReason         string        // #104: WS close reason accompanying closeCode
	limiter             *rate.Limiter // per-peer inbound-message rate limiter; nil = unlimited (#51)
	readOnly            bool          // sync updates do not change the room; nor does awareness, which gets an empty response, unless awarenessWhileRO
	hocuspocusFraming   bool          // #104: docName-prefixed framing for this connection
	inputClosed         atomic.Bool   // set before the server closes, or starts to close, the connection while the read loop runs; the read loop drops input from then on. A failed write does not set it (see writeToConn)
	closeSent           atomic.Bool   // a close frame was written to the peer; see lingerClose
	failedWriteDeadline atomic.Int64  // the read deadline a failed write set, in Unix nanoseconds (0 = none); the read loop keeps it (see setReadLoopDeadline)
	// ctx is the request context ServeHTTP served this connection on, which
	// Server.OnTokenAuthContext receives.
	ctx context.Context
	// joinDone is closed when the Server.OnPeerJoin call for this peer
	// returns; nil when no join hook runs.
	joinDone chan struct{}
	// answers is what the peer is owed under Server.AnswerOnceStored, in the
	// order its frames arrived.
	answers peerAnswers
	// cancelJoin cancels the context the Server.OnPeerJoin call for this peer
	// receives; nil when no join hook runs.
	cancelJoin context.CancelFunc

	// disconnectOnce runs handleDisconnect's teardown once when callers race,
	// such as closeConn() waking the read loop during a ctx-cancel teardown.
	disconnectOnce sync.Once

	// held is the messages Server.OnPeerSend held, in the order it held them,
	// and heldClosed is set once the peer is closing, after which it holds
	// none; both under wmu. heldKick wakes runWriter when held gains a first
	// message. All three are used only when the server sets OnPeerSend
	// (send_hook.go), whose panic also sets queueClosed.
	held       []heldMessage
	heldClosed bool
	heldKick   chan struct{}
}

// readOnlyAwarenessResponse is an awareness frame with no client states that
// keeps a read-only Hocuspocus provider connected without queuing its payload.
var readOnlyAwarenessResponse = [...]byte{byte(msgAwareness), 1, 0}

// handleMessage decodes the outer message type and dispatches accordingly.
func (p *peer) handleMessage(data []byte) {
	dec := encoding.NewDecoder(data)
	if p.hocuspocusFraming {
		docName, err := dec.ReadVarString()
		if err != nil {
			p.server.log().Debug("discarded malformed hocuspocus frame: unreadable docName",
				"room", p.roomName, "err", err)
			return
		}
		if docName != p.roomName {
			p.server.log().Debug("hocuspocus frame docName mismatch (processing anyway)",
				"room", p.roomName, "docName", docName)
		}
	}
	outerType, err := dec.ReadVarUint()
	if err != nil {
		// Debug, not Warn: the rate is attacker-controlled, so a noisier level
		// would be a log-flood vector. Still logged so an operator can see that
		// frames are being discarded (N-12).
		p.server.log().Debug("discarded malformed message: unreadable outer type",
			"room", p.roomName, "err", err)
		return
	}

	switch outerType {
	case msgSync:
		// Sync payload follows directly (no VarBytes wrapper).
		payload := dec.RemainingBytes()
		subType, update, err := ygsync.ReadSyncMessage(payload)
		if err != nil {
			p.discardMalformedSync(err)
			return
		}
		if subType != ygsync.MsgSyncStep1 {
			p.applySyncUpdate(subType, update, payload)
			return
		}
		// Peer sent step-1 — answer with the room's state, through
		// Server.OnStateAnswer when one is set (answerSyncStep1).
		p.answerSyncStep1(payload)

	case msgAwareness:
		// Awareness payload is VarBytes-wrapped (y-websocket protocol).
		awBytes, err := dec.ReadVarBytes()
		if err != nil {
			p.server.log().Debug("discarded malformed awareness frame",
				"room", p.roomName, "err", err)
			return
		}
		if p.readOnly && !p.awarenessWhileRO {
			// A viewer cannot change shared awareness unless its connection keeps
			// it (ConnectionConfig.AwarenessWhileReadOnly), but its provider needs
			// a reply to stay connected.
			p.write(readOnlyAwarenessResponse[:])
			return
		}
		res, err := p.applyAwareness(awBytes)
		if err != nil {
			// Drop invalid awareness updates; do not broadcast.
			p.server.log().Debug("discarded unappliable awareness update",
				"room", p.roomName, "err", err)
			return
		}
		if res.Refused {
			p.server.log().Debug("refused awareness entries past a cap",
				"room", p.roomName)
		}
		if out := awarenessFanout(p.room.awareness, awBytes, res); out != nil {
			p.broadcastAwareness(out)
		}

	case msgAuth:
		p.handleAuth(dec)

	case msgQueryAwareness:
		p.sendAwareness(p.room.awareness.EncodeUpdate(nil))

	case msgSyncReply:
		// Hocuspocus tag 4 (#55). The same payload shapes as msgSync, but a
		// frame that triggers no step-1 back ("same as Sync, but won't
		// trigger another SyncStep1", Hocuspocus's types.ts), so a link
		// cannot ping-pong step-1s. A SyncStep2 or update is applied and
		// broadcast, and we never reply with our own step-1.
		payload := dec.RemainingBytes()
		subType, update, err := ygsync.ReadSyncMessage(payload)
		if err != nil {
			p.discardMalformedSync(err)
			return
		}
		if subType == ygsync.MsgSyncStep1 {
			// Hocuspocus's own server sends its step-1 this way, and answers
			// one it receives with a step-2 to the sender alone, relaying
			// nothing. This server built that step-2 outside
			// Server.OnStateAnswer's bound and threw it away, and relayed the
			// step-1 to every other peer, each of which answered with a step-2
			// against the state vector it carried; the sender got nothing. It
			// is dropped, which keeps the bound, a read-only peer's as before
			// (#59).
			p.server.log().Debug("discarded sync(reply) message: a SyncStep1",
				"room", p.roomName)
			return
		}
		p.applySyncUpdate(subType, update, payload)

	case msgStateless:
		// Hocuspocus tag 5 (#55). Arbitrary out-of-band signal addressed
		// to the server only (no broadcast). Surface to the embedding
		// application via Server.OnStateless if configured.
		payload, err := dec.ReadVarString()
		if err != nil {
			p.server.log().Debug("discarded malformed stateless frame",
				"room", p.roomName, "err", err)
			return
		}
		if hook := p.server.OnStateless; hook != nil {
			p.server.safeHook("OnStateless", func() {
				hook(StatelessInfo{Room: p.roomName, Payload: payload, IsBroadcast: false})
			})
		}

	case msgBroadcastStateless:
		// Hocuspocus tag 6 (#55). Arbitrary out-of-band signal that the
		// sender wants delivered to all other peers in the room. Re-emit
		// as a plain Stateless (tag 5) frame so the receiving clients
		// can dispatch it through the same handler they already use for
		// server-originated stateless messages — matches Hocuspocus's
		// behaviour where BroadcastStateless from one connection arrives
		// at others as Stateless.
		payload, err := dec.ReadVarString()
		if err != nil {
			p.server.log().Debug("discarded malformed broadcast-stateless frame",
				"room", p.roomName, "err", err)
			return
		}
		if marker := p.server.StateAnswerStateless; marker != "" && payload == marker {
			// Relayed, it would tell the other peers that an answer to a
			// SyncStep1 starts with their next frame.
			p.server.log().Debug("did not relay a broadcast-stateless frame that carries StateAnswerStateless",
				"room", p.roomName)
		} else {
			p.broadcast(statelessFrame(payload), true)
		}
		if hook := p.server.OnStateless; hook != nil {
			p.server.safeHook("OnStateless", func() {
				hook(StatelessInfo{Room: p.roomName, Payload: payload, IsBroadcast: true})
			})
		}

	case msgClose:
		// Hocuspocus tag 7 (#55). Graceful close with an optional VarString
		// reason. The reason is informational; the canonical Hocuspocus
		// server discards it. We read it for the log line (best effort)
		// and close the underlying connection. handleDisconnect will run
		// when the read loop notices EOF.
		reason, _ := dec.ReadVarString() // optional; silent on parse error
		p.server.log().Info("peer requested close",
			"room", p.roomName, "reason", reason)
		p.closeConn()

	case msgSyncStatus:
		// Hocuspocus tag 8 (#55). Server→client ack carrying a single
		// VarUint flag (1 = applied, 0 = not applied), which applySyncUpdate
		// sends for every SyncStep2 or Update. If a client sends one to us,
		// consume the payload silently.
		_, _ = dec.ReadVarUint()

	case msgPing:
		// Hocuspocus tag 9 (#55). Liveness check — reply with a single-byte
		// Pong frame. (gorilla/websocket's protocol-level ping/pong is
		// separate; Hocuspocus uses an application-level ping because some
		// load balancers eat the protocol frames.)
		p.write(encoding.EncodeBytes(func(enc *encoding.Encoder) {
			enc.WriteVarUint(msgPong)
		}))

	case msgPong:
		// Hocuspocus tag 10 (#55). Reply to a server-sent Ping. ygo does
		// not currently send Pings, so this is a no-op pass-through that
		// just keeps the dispatcher from dropping the frame.
	}
}

// applySyncUpdate handles a SyncStep2 or Update (update, the sync payload's
// content) that a peer sent under Sync (tag 0) or SyncReply (tag 4): it applies
// the update to the room, through Server.OnPeerUpdate when one is set, and
// broadcasts payload to the room's other peers once the room has applied it,
// unless the room already held all of it. With Server.RelayIntegratedOnly it
// broadcasts what the apply integrated instead (crdt.ApplyOutcome.Integrated),
// when it integrated anything, and to the sender as well when the drain of
// the room's pending queue landed something (crdt.ApplyOutcome.Drained): the
// sender lacks what waited in the queue, which was relayed to nobody. A
// read-only peer's update is neither applied nor broadcast (#59). An update
// the hook refused is not broadcast, and the peer is then closed (see
// PeerUpdateHook).
//
// On a connection using Hocuspocus framing it answers every such frame with
// exactly one SyncStatus (tag 8), in the order the frames arrived, so a client
// can pair each answer with the frame it sent: 1 once the room applied the
// update; for a read-only peer, 0 for an Update, and for a SyncStep2 1 when the
// room already holds everything in it and 0 otherwise, which is how
// @hocuspocus/server answers when the update decodes. Two differences: (1) an
// update the room does not fully apply (ApplyUpdateV1 fails: its V1 bytes do
// not decode, or it overflows MaxPendingItems) is answered 0, where
// @hocuspocus/server answers 1, since Yjs has no pending cap and y-protocols
// swallows the decode error; 1 would tell the client the room holds an edit it
// does not. Whatever part of such an update did integrate is still broadcast,
// on either framing. (2) A read-only peer's SyncStep2 whose update does not
// decode is answered 0, where @hocuspocus/server closes with 4403, which would
// stop @hocuspocus/provider from reconnecting; so is one whose update is
// longer than Server.ReadOnlySyncStep2MaxBytes, which is not decoded. With
// Server.AnswerParkedNotApplied, an applied update the room left part of
// parked is answered 0 too (crdt.ApplyOutcome.Parked). A sync message whose
// own framing does not decode never reaches here: see discardMalformedSync.
//
// Under Server.AnswerOnceStored an answer of 1 waits until the room's
// persistence has reported the store of every commit the room had made by
// then - the frame's own when its apply made one, and the newest store still
// running when it made none - and goes out as 0 once a commit of the room
// instance was not stored (roomStores); the relay does not wait. The answers
// still go out in the order the frames arrived, a read-only peer's included
// (a peer an in-band Auth made read-only can still be owed answers), and the
// close of a peer whose update the hook refused goes out after them
// (resolveAnswer).
func (p *peer) applySyncUpdate(subType int, update, payload []byte) {
	if p.readOnly {
		if p.hocuspocusFraming {
			held := subType == ygsync.MsgSyncStep2 && !p.server.readOnlyStep2TooLong(update) && p.roomHolds(update)
			if p.server.answersOnceStored() {
				p.answerOnceStored(p.reserveAnswer(), held, nil)
			} else {
				p.sendSyncStatus(held)
			}
		}
		return
	}
	var answer *peerAnswer
	if p.server.answersOnceStored() {
		answer = p.reserveAnswer()
	}
	// Storage lag slows a fast peer here, before the apply and not inside its
	// commit, where the committer may hold what the worker waits on.
	p.room.awaitPersistence()
	applied, out, closeWith := p.applyPeerUpdate(update)
	if applied {
		switch {
		case p.server.RelayIntegratedOnly:
			if out.Integrated != nil {
				p.broadcastUpdate(out.Integrated, !out.Drained)
			}
		case !out.Held:
			p.broadcastSync(payload)
		}
	}
	ok := applied && (!p.server.AnswerParkedNotApplied || !out.Parked)
	if answer == nil {
		// An immediate answer has no earlier answer to wait for.
		if closeWith != nil && p.server.OnPeerSend != nil {
			p.sendRefusalAndClose(closeWith, true, ok, nil)
		} else {
			if closeWith != nil {
				p.sendRefusalStateless(closeWith)
			}
			p.sendSyncStatus(ok)
			if closeWith != nil {
				p.enqueueClose(closeWith.Code, closeWith.Reason)
			}
		}
		return
	}
	if closeWith != nil {
		// Nothing more from the connection lands, though the close itself
		// waits for the answers before it.
		p.inputClosed.Store(true)
	}
	p.answerOnceStored(answer, ok, closeWith)
}

// readOnlyStep2TooLong is whether a read-only peer's SyncStep2 update is
// longer than ReadOnlySyncStep2MaxBytes, and so answered 0 without a decode.
func (s *Server) readOnlyStep2TooLong(update []byte) bool {
	return s.ReadOnlySyncStep2MaxBytes > 0 && len(update) > s.ReadOnlySyncStep2MaxBytes
}

// applyToRoom applies update to the room's document and reports in out what
// the apply did with it: whether the room already held all of it, and, under
// Server.RelayIntegratedOnly, Server.AnswerParkedNotApplied or a
// Server.OnPeerUpdate hook, what its commits integrated and whether part of
// the update parked (crdt.ApplyUpdateV1OutcomeInto). A hook's caller recovers
// a panic of the apply, and reads there what had committed. When the apply
// fails after part of the update integrated or parked, it broadcasts that
// part, and only that part, to the room's other peers, so they hold what the
// room holds; under RelayIntegratedOnly only what integrated, as the room's
// other peers are sent nothing that parked, and to the sender as well when a
// drain of the apply landed something, as for an apply that stood. A guarded
// landing that came between two commits is relayed by observeGuardedLandings,
// ahead of them. An update whose drain alone was refused stood whole
// (updateStood), and its caller relays it as an applied one.
func (p *peer) applyToRoom(update []byte, out *crdt.ApplyOutcome) (err error) {
	if p.server.RelayIntegratedOnly || p.server.AnswerParkedNotApplied || p.server.OnPeerUpdate != nil {
		err = crdt.ApplyUpdateV1OutcomeInto(p.room.doc, update, p, out)
	} else {
		out.Landed, out.Held, err = crdt.ApplyUpdateV1Held(p.room.doc, update, p)
	}
	if !updateStood(err) {
		relay, excludeSelf := out.Landed, true
		if p.server.RelayIntegratedOnly {
			relay, excludeSelf = out.Integrated, !out.Drained
		}
		if relay != nil {
			p.broadcastUpdate(relay, excludeSelf)
		}
	}
	return err
}

// roomHolds reports whether the room's document already holds everything the
// V1 update carries. An update that does not decode is not held, nor one that
// carries more values than Server.ReadOnlySyncStep2MaxValues, whose decode
// stops there.
func (p *peer) roomHolds(update []byte) bool {
	values := -1
	if p.server.ReadOnlySyncStep2MaxValues > 0 {
		values = p.server.ReadOnlySyncStep2MaxValues
	}
	held, err := crdt.DocContainsUpdateV1Limit(p.room.doc, update, values)
	if err != nil {
		// One past the limit fails with crdt.ErrValueLimit.
		p.server.log().Debug("read-only sync message not decoded",
			"room", p.roomName, "err", err)
		return false
	}
	return held
}

// sendSyncStatus writes a SyncStatus (tag 8) frame carrying 1 when applied is
// true and 0 otherwise, on a connection using Hocuspocus framing only:
// y-websocket clients do not know tag 8.
func (p *peer) sendSyncStatus(applied bool) {
	if !p.hocuspocusFraming {
		return
	}
	p.write(syncStatusFrame(applied))
}

// syncStatusFrame encodes the status without a connection's framing.
func syncStatusFrame(applied bool) []byte {
	var flag uint64
	if applied {
		flag = 1
	}
	return encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgSyncStatus)
		enc.WriteVarUint(flag)
	})
}

// discardMalformedSync drops a Sync or SyncReply frame whose sync message
// does not decode. On a connection using Hocuspocus framing it also closes
// the connection with 1002 (protocol error) and sends no SyncStatus: the frame
// can be paired with no answer, so the client's pairing ends with the
// connection. @hocuspocus/server 2.15.3 differs: on a read-write connection it
// answers a truncated SyncStep2 or Update with SyncStatus(1), because
// y-protocols catches the read error along with the apply error, and it
// answers 0 or closes with 4403 for the other frames it cannot read. An answer
// of 1 would acknowledge an edit the room never saw, and 4403 would stop
// @hocuspocus/provider from reconnecting.
func (p *peer) discardMalformedSync(err error) {
	p.server.log().Debug("discarded malformed sync message",
		"room", p.roomName, "err", err)
	if p.hocuspocusFraming {
		p.enqueueClose(gws.CloseProtocolError, "malformed sync message")
	}
}

// handleAuth processes a Hocuspocus in-band Auth (tag 2) sub-message. No-op
// when Server.OnTokenAuth and Server.OnTokenAuthContext are both nil
// (backward compatible with the legacy silent-ignore behavior).
func (p *peer) handleAuth(dec *encoding.Decoder) {
	hookName, hook := "OnTokenAuthContext", p.server.OnTokenAuthContext
	if hook == nil {
		legacy := p.server.OnTokenAuth
		if legacy == nil {
			return
		}
		hookName = "OnTokenAuth"
		hook = func(_ context.Context, room, token string) (ConnectionConfig, error) { return legacy(room, token) }
	}
	subType, err := dec.ReadVarUint()
	if err != nil || subType != authTypeToken {
		return // only client Token(0) sub-messages are actionable
	}
	token, err := dec.ReadVarString()
	if err != nil {
		p.server.log().Debug("discarded malformed auth token frame", "room", p.roomName, "err", err)
		return
	}

	cfg, authErr := p.safeTokenAuth(hookName, hook, token)
	if authErr != nil {
		p.write(encodeAuthMessage(authTypePermissionDenied, authErr.Error()))
		// Full error text goes in the PermissionDenied data frame above; the
		// WS close frame uses a short constant reason because control frames
		// cap the payload at 125 bytes (a long reason would drop the close).
		p.enqueueClose(wsCodeUnauthorized, wsReasonUnauthorized)
		return
	}

	p.readOnly, p.awarenessWhileRO = cfg.ReadOnly, cfg.AwarenessWhileReadOnly // safe: only read on this read-loop goroutine
	scope := "read-write"
	if cfg.ReadOnly {
		scope = "readonly"
	}
	authenticated := encodeAuthMessage(authTypeAuthenticated, scope)
	if cfg.AuthenticatedStateless == "" {
		p.write(authenticated)
		return
	}
	// The payload is the token hook's string, coerced as encodeAuthMessage
	// coerces the hook's other strings.
	p.writeSeries(PeerSendAuth, authenticated, statelessFrame(strings.ToValidUTF8(cfg.AuthenticatedStateless, "\uFFFD")))
}

// safeTokenAuth calls hook, converting a panic into a denial.
func (p *peer) safeTokenAuth(hookName string, hook func(context.Context, string, string) (ConnectionConfig, error), token string) (cfg ConnectionConfig, err error) {
	defer func() {
		if r := recover(); r != nil {
			p.server.log().Warn(hookName+" panicked; denying", "room", p.roomName, "panic", r)
			cfg = ConnectionConfig{}
			err = fmt.Errorf("authentication error")
		}
	}()
	return hook(p.ctx, p.roomName, token)
}

// encodeAuthMessage builds a tag-2 auth reply: VarUint(msgAuth) VarUint(sub)
// VarString(s). docName framing (if enabled) is applied later in writeToConn.
//
// s is app-supplied (an OnTokenAuth hook's error text via authErr.Error(), or
// the "read-write"/"readonly" scope label) and this runs on a live connection
// goroutine. WriteVarString now panics on invalid UTF-8 (#209/Task 1), but an
// application returning a malformed error string is not this library's fault
// to crash a goroutine over, nor severe enough to warrant dropping the peer's
// connection the way a genuine protocol violation would. So this is the one
// place in the UTF-8 validation work that COERCES instead of rejecting:
// strings.ToValidUTF8 repairs the string in place (U+FFFD for bad runs),
// keeping the diagnostic readable and the connection alive. Do not "fix" this
// inconsistency with roomname.Valid's reject-outright rule — that guards a
// wire/relay identifier, this guards a live goroutine against an
// application's own string.
func encodeAuthMessage(subType uint64, s string) []byte {
	s = strings.ToValidUTF8(s, "�")
	return encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgAuth)
		enc.WriteVarUint(subType)
		enc.WriteVarString(s)
	})
}

// enqueueClose queues a WS close (with an application close code) AFTER any
// frames already in writeCh. The close control frame is emitted by runWriter
// on the writer goroutine, preserving ordering (a preceding PermissionDenied
// data frame is flushed first) and the single-writer invariant. A nil sentinel
// on writeCh signals runWriter to close. From the call on, the read loop
// handles no further frame from this peer, including ones it has already
// received: the close means nothing more from the connection lands.
//
// Callers MUST invoke enqueueClose only from the peer's own read-loop
// goroutine (the same goroutine that runs the deferred handleDisconnect).
// Unlike write()/broadcast(), which hold wmu across both the closed-check and
// the writeCh send, enqueueClose releases wmu before the send below: its
// full-queue fallback calls sendCloseFrame(), which re-locks wmu, and
// sync.Mutex is not reentrant, so holding wmu across the send would deadlock
// on that path. Because handleDisconnect (the sole close(p.writeCh) site)
// runs sequentially after enqueueClose's caller on the same goroutine, this
// send can never race the channel close today.
func (p *peer) enqueueClose(code int, reason string) {
	p.inputClosed.Store(true)
	p.wmu.Lock()
	if p.closed {
		p.wmu.Unlock()
		return
	}
	p.closeCode = code
	p.closeReason = reason
	p.closeHeldLocked()
	p.wmu.Unlock()

	func() {
		defer func() {
			if recover() != nil {
				// writeCh already closed by handleDisconnect (a future
				// cross-goroutine misuse) — close directly instead of
				// panicking.
				p.sendCloseFrame()
			}
		}()
		select {
		case p.writeCh <- nil:
		default:
			// Queue full: the close frame goes out now, ahead of the queued
			// frames, which are never written after it (see writeToConn),
			// and the closing handshake still runs.
			p.sendCloseFrame()
		}
	}()
}

// closeHandshakeTimeout is how long a peer that has been sent a close frame
// has to answer with its own before the server ends the connection anyway.
// Writing the close frame returns once it is in the socket's send buffer, so a
// peer that is slow to read, such as a browser applying a large state, first
// reads everything queued ahead of it in the buffers at both ends. Until the
// read loop ends, the peer keeps its place in its room, so one that never
// answers must not keep it long: five seconds holds such a peer for half of
// what one write may take by default (defaultPeerWriteTimeout). A peer still
// reading what came before the frame when they pass still receives it, since
// the connection then ends without a reset (lingerClose). A peer whose write
// failed is read for as long (failedWriteReadWait).
const closeHandshakeTimeout = 5 * time.Second

// sendCloseFrame writes the queued WS close control frame and leaves the
// connection to the closing handshake (RFC 6455, section 1.4): the read loop,
// which drops input from enqueueClose on, reads until the peer's close frame
// arrives or closeHandshakeTimeout passes, and its teardown then ends the
// connection (lingerClose). Closing right after the frame lost it whenever the
// peer had sent frames the server had not read: a socket closed with input
// unread, or that input reaches after the close, is reset, and the reset
// discards what the peer had not yet received, the close frame among it. A
// close frame already sent for a cancel cause (closeForCause) begins the same
// handshake. With no close frame to send, or one that cannot be written, the
// connection is closed at once. Called only from the writer goroutine (via
// runWriter) or the enqueueClose full-queue fallback.
func (p *peer) sendCloseFrame() {
	p.wmu.Lock()
	code, reason := p.closeCode, p.closeReason
	p.wmu.Unlock()
	if code == 0 {
		_ = p.conn.Close()
		return
	}
	err := p.conn.WriteControl(gws.CloseMessage,
		gws.FormatCloseMessage(code, reason),
		time.Now().Add(p.server.peerWriteTimeout()))
	if err == nil || errors.Is(err, gws.ErrCloseSent) {
		p.closeSent.Store(true)
		err = p.conn.SetReadDeadline(time.Now().Add(closeHandshakeTimeout))
	}
	if err != nil {
		_ = p.conn.Close()
	}
}

// closeForCause sends the peer the close frame for a cancel cause (see
// Server.ServeHTTP) and waits out the closing handshake, as sendCloseFrame
// leaves its close to it: until the read loop ends on the peer's close frame,
// closeHandshakeTimeout passes, or the server shuts down. It reports whether
// the read loop's teardown ends the connection, as it does once the frame is
// written and the wait ends on the read loop or on the timer, which ends the
// read loop; the caller closes the connection otherwise. It runs on the
// connection's own context-watcher goroutine, so the wait holds up no caller.
// The frame goes out at once, ahead of the queued frames, which are never
// written after it (see writeToConn), and nothing is queued for the peer from
// here on (see closingLocked). The read loop drops the peer's input from here
// on too, since WriteControl can wait on a writer stuck on a peer that has
// stopped reading. A frame that cannot be written within the server's
// close-frame deadline (Server.CloseFrameTimeout) ends the wait at once. The
// wait is a timer, not sendCloseFrame's read deadline, because this runs
// beside the read loop, which clears its read deadline on a peer's first
// frame.
func (p *peer) closeForCause(code int, reason string) bool {
	p.inputClosed.Store(true)
	p.wmu.Lock()
	if p.closeCode == 0 {
		p.closeCode, p.closeReason = code, reason
	}
	// What the peer holds is not sent once its close is decided.
	p.closeHeldLocked()
	p.wmu.Unlock()
	err := p.conn.WriteControl(gws.CloseMessage,
		gws.FormatCloseMessage(code, reason),
		time.Now().Add(p.server.closeFrameTimeout()))
	if err != nil && !errors.Is(err, gws.ErrCloseSent) {
		return false
	}
	p.closeSent.Store(true)
	timer := time.NewTimer(closeHandshakeTimeout)
	defer timer.Stop()
	select {
	case <-p.done:
		return true
	case <-p.server.shutdownCh:
		return false
	case <-timer.C:
		return p.conn.SetReadDeadline(time.Now()) == nil
	}
}

// lingerClose ends the connection of a peer that was sent a close frame and
// did not answer it within the closing handshake, without resetting it. The
// frame can still wait in the socket's buffers behind what was written before
// it, and a socket closed while the peer still sends is reset, which discards
// all of that, the frame among it: the peer, still reading, then reads a reset
// and no close code. So the write side is shut first, which sends what the
// buffers hold and then the end of the stream, and what the peer still sends
// is read and dropped until it closes its side, the write timeout
// (PeerWriteTimeout) passes or the server shuts down. The peer has left its
// room by then (handleDisconnect), so it holds only its socket meanwhile. A
// connection that cannot be half-closed is closed at once.
func (p *peer) lingerClose() {
	nc := p.conn.NetConn()
	half, ok := nc.(interface{ CloseWrite() error })
	if !ok || half.CloseWrite() != nil {
		_ = nc.Close()
		return
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-p.server.shutdownCh:
			_ = nc.Close()
		case <-done:
		}
	}()
	if nc.SetReadDeadline(time.Now().Add(p.server.peerWriteTimeout())) == nil {
		_, _ = io.Copy(io.Discard, nc)
	}
	close(done)
	_ = nc.Close()
}

// closingLocked reports, with wmu held, whether a close frame is queued for the
// peer or has been sent to it. No data frame is queued for a closing peer: each
// enqueue site asks this first, so nothing is queued to be dropped later. RFC
// 6455 (section 5.5.1) lets an endpoint send no data frame after its Close
// frame, and frames queued during the closing handshake would fill the queue
// and close the connection as a slow peer's before the peer had answered.
func (p *peer) closingLocked() bool {
	return p.closeCode != 0
}

// applyAwareness applies an awareness frame from this peer, recording which
// client IDs it owns so they can be removed when it disconnects. Each entry is
// judged against Server.MaxAwarenessClientsPerConn as the room applies it,
// under the awareness lock, so the verdict uses the outcome the entry really
// has. An entry asserting state for a client that is not live, on behalf of a
// connection that does not already own it, is an introduction: it takes a
// slot, and is refused when none is free. A client that stops being live
// releases its slot.
func (p *peer) applyAwareness(payload []byte) (awareness.ApplyResult, error) {
	limit := p.server.maxAwarenessClientsPerConn()
	localID := p.room.awareness.ClientID()
	pruned := false
	admit := func(e awareness.AdmitEntry, isLive func(uint64) bool) bool {
		p.cidMu.Lock()
		defer p.cidMu.Unlock()
		_, owned := p.clientIDs[e.ClientID]
		if limit < 0 {
			// Gate disabled: track every ID applied, up to the ceiling that
			// bounds the removal slice handleDisconnect builds.
			if !owned && len(p.clientIDs) < maxAwarenessClientsPerPeer {
				p.clientIDs[e.ClientID] = struct{}{}
			}
			return true
		}
		switch {
		case !e.Live:
			delete(p.clientIDs, e.ClientID)
		case e.ClientID == localID:
			// The room's own client cannot be removed from the wire, so a
			// peer claiming it would leave presence nobody can retire.
			return false
		case e.WasLive || owned:
			// Updating a live client, or re-asserting one this connection
			// already answers for, introduces nothing.
		default:
			if len(p.clientIDs) >= limit && !pruned {
				// Owned clients can stop being live without this connection's
				// say (expiry, another peer's null); drop those before refusing.
				// Within one frame only its own entries change liveness, and
				// they release their slots above, so once per frame suffices.
				pruned = true
				for id := range p.clientIDs {
					if !isLive(id) {
						delete(p.clientIDs, id)
					}
				}
			}
			if len(p.clientIDs) >= limit {
				return false
			}
			p.clientIDs[e.ClientID] = struct{}{}
		}
		return true
	}
	return p.room.awareness.ApplyUpdateWith(payload, p, awareness.ApplyOptions{Admit: admit})
}

// awarenessFanout returns what to forward of an applied awareness frame: the
// frame itself when the room applied it exactly as sent, otherwise the room's
// state for only the clients it applied, so nothing the room refused or
// dropped reaches anyone. Nil means there is nothing to forward.
func awarenessFanout(aw *awareness.Awareness, frame []byte, res awareness.ApplyResult) []byte {
	if !res.Refused && !res.Altered {
		return frame
	}
	if len(res.Applied) == 0 {
		return nil
	}
	seen := make(map[uint64]struct{}, len(res.Applied))
	ids := make([]uint64, 0, len(res.Applied))
	for _, id := range res.Applied {
		if _, dup := seen[id]; !dup {
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
	}
	return aw.EncodeUpdate(ids)
}

// handleDisconnect removes the peer from the room and broadcasts awareness
// removal for all clientIDs the peer owned.
//
// disconnectOnce ensures the full teardown body runs at most once even when
// multiple callers race — e.g. broadcast()'s closeConn() waking the read loop
// while the ctx-cancel goroutine concurrently reaches this point.
func (p *peer) handleDisconnect() {
	p.disconnectOnce.Do(func() {
		// H2: mark closed so concurrent broadcast writes skip this peer.
		// Close writeCh after marking closed so runWriter can drain and exit.
		// Both operations are done under wmu so broadcast() sees a consistent
		// state (closed=true is visible before writeCh is closed).
		p.wmu.Lock()
		p.closed = true
		p.closeHeldLocked()
		close(p.writeCh)
		p.wmu.Unlock()

		// Wait for the per-peer writer goroutine to fully exit before we touch
		// the connection in the teardown path. The writer will see the closed
		// channel and exit cleanly.
		<-p.writerDone

		// The join hook runs on its own goroutine and may still be running,
		// for instance inside a CloseRoom that waits for this read loop. The
		// peer stays in the room until the hook returns, so OnPeerLeave below
		// never precedes it. The connection has ended, so cancel the hook's
		// context first: a hook that waits on it returns now.
		if p.joinDone != nil {
			p.cancelJoin()
			<-p.joinDone
		}

		rm := p.room

		// Acquire both locks (server map first, then room) to atomically remove
		// the peer and, if the room is now empty, delete the room from the server
		// map and stop the persistence goroutine. This prevents a TOCTOU race
		// where a new peer joins between the emptiness check and room deletion,
		// which would fork the logical document into two rooms.
		p.server.rmu.Lock()
		rm.mu.Lock()
		delete(rm.peers, p)
		empty := len(rm.peers) == 0
		departure := rm.peerArrival
		if empty {
			rm.departure = roomDeparture{name: p.roomName, held: rm.holds != 0}
		}
		rm.mu.Unlock()
		p.server.rmu.Unlock()

		if hook := p.server.OnPeerLeave; hook != nil {
			p.server.safeHook("OnPeerLeave", func() { hook(p.ctx, p.roomName) })
		}

		// The peer is the origin of every apply it made, which a document that
		// discards refused drains records beside what each apply parked; the
		// peer applies nothing more, so the record lets it go
		// (crdt.Doc.ForgetParkedOrigin), and with it its connection and
		// buffers, rather than keeping it for as long as what it parked stays.
		rm.doc.ForgetParkedOrigin(p)

		// Release semaphore slots now that the peer has left. These run
		// regardless of the eviction decision below.
		if rm.peerSem != nil {
			rm.peerSem.Release(1)
		}
		if sem := p.server.connSemaphore(); sem != nil {
			sem.Release(1)
		}

		// roomEvicted distinguishes "we were the path that removed rm from
		// s.rooms" from "rm was already gone (CloseRoom won the race)".
		// Only the evicting path fires OnUnloadDocument — without this
		// guard a concurrent CloseRoom + last-peer-disconnect double-fires
		// the hook on the same room name. (#93 self-review B1.)
		roomEvicted := false

		// FLUSH-BEFORE-EVICT (#175 follow-up). When the room is now empty, ask
		// the worker to flush the pending batch BEFORE this path removes the
		// room from s.rooms, so a reconnect that loads the store after that
		// removal finds what the flush stored. Another teardown may already
		// have removed the room, and the worker can still take this request
		// after that. See room.flushReq and awaitOverflow for what a flush
		// covers; updates the room's feeder still holds can land later. We
		// must NOT close persistStop for this flush: closing it triggers the
		// worker's own exit-flush, but a reconnect can beat that. Guard against
		// a worker that already exited via the persistDone branch.
		//
		// flushOK starts true and an ack sets it: true only if the flush's own
		// stores succeeded, or it had nothing to write. With no ack it stays
		// true. On a false ack we ABORT eviction below: this path neither
		// removes the room nor stops the worker, so a batch the coalescing
		// path retained is attempted again later, and a reconnect meanwhile,
		// while the room stays in s.rooms, finds the warm in-memory doc rather
		// than reloading a stale store (which would silently lose the edit).
		// CRITICAL: no lock (rmu / rm.mu) may be held across the send/ack; the ack
		// is buffered (cap 1) so the worker never blocks reporting the result.
		flushOK := true
		if empty && rm.flushReq != nil {
			ack := make(chan bool, 1)
			rm.awaitOverflow()
			select {
			case rm.flushReq <- ack:
				flushOK = <-ack
			case <-rm.persistDone:
				// Worker already gone; its exit-flush handled durability
				// best-effort. Leave flushOK true so this path goes on as after
				// a true ack, to the checks below.
			}
		}

		// Re-check emptiness under the locks and evict only if still empty AND
		// flushOK is true (a true ack, or no flush at all): a peer may have
		// reconnected during the (possibly slow) flush above, or the flush may
		// have failed. evict gates both the persistStop close and the
		// persistDone wait so they stay consistent — when we abort (flush
		// failed) this path does not stop the worker, so a wait on persistDone
		// could block forever.
		//
		// IDLE RESIDENCY (#183). When Server.RoomIdleTimeout > 0, a still-empty
		// room with flushOK true is NOT evicted: instead we stamp
		// rm.idleSince and do not remove it or close persistStop, so a rejoin
		// reuses the warm in-memory doc with no reload.
		// This only changes what happens on the flushOK path; a flush failure
		// still leaves the room resident exactly as before (evict stays false),
		// matching pre-#183 behaviour, and does NOT stamp idleSince — an
		// unflushed room isn't safely idle. RoomIdleTimeout==0 evicts when
		// stillEmpty && flushOK and no caller is inside the room.
		evict := false
		if empty {
			idleTimeout := p.server.RoomIdleTimeout
			p.server.rmu.Lock()
			rm.mu.Lock()
			if len(rm.peers) == 0 && rm.peerArrival == departure && p.server.rooms[p.roomName] == rm {
				rm.departure.flushed = flushOK
				if flushOK {
					if idleTimeout > 0 {
						rm.idleSince = time.Now()
					} else {
						evict = rm.inflight == 0 && !rm.departure.held
					}
				}
			}
			if evict {
				if current, stillIn := p.server.rooms[p.roomName]; stillIn && current == rm {
					delete(p.server.rooms, p.roomName)
					roomEvicted = true
				}
				if rm.persistStop != nil {
					select {
					case <-rm.persistStop:
						// already closed by another teardown
					default:
						close(rm.persistStop)
					}
				}
			}
			rm.mu.Unlock()
			p.server.rmu.Unlock()

			// Wait for the persistence goroutine to drain and exit before the
			// room reference becomes garbage. Only wait when we actually evicted
			// (closed persistStop, or found it already closed): otherwise this
			// path has not stopped the worker and the wait could block forever.
			if evict && rm.persistDone != nil {
				<-rm.persistDone
			}
		}

		// #60 — Fire lifecycle hooks AFTER locks released and, when this path
		// evicted, the persistence drain finished. OnLastPeer signals the 1→0
		// transition; the room may or may not also be evicted (eviction is
		// currently eager but could become lazy in a future release).
		// OnUnloadDocument fires only when we were the path that actually
		// removed the room from the server map (roomEvicted); a room this path
		// does not remove gets it from the teardown that does. Both hooks are
		// panic-safe.
		if empty {
			if hook := p.server.OnLastPeer; hook != nil {
				p.server.safeHook("OnLastPeer", func() {
					hook(context.Background(), p.roomName)
				})
			}
			p.server.finishPeerDeparture(rm, departure)
		}
		if roomEvicted {
			// Stop the awareness auto-expiry goroutine (if any) so it doesn't
			// outlive the room. Idempotent; no-op when expiry was never started.
			rm.awareness.Destroy()
			p.server.teardownRelayRoom(rm, p.roomName)
			p.server.notifyDocumentUnload(p.roomName, rm.doc)
		}

		p.cidMu.Lock()
		clientIDs := make([]uint64, 0, len(p.clientIDs))
		for id := range p.clientIDs {
			clientIDs = append(clientIDs, id)
		}
		p.cidMu.Unlock()

		if len(clientIDs) == 0 {
			return
		}

		removalBytes := encodeAwarenessRemoval(p.room.awareness, clientIDs)
		if removalBytes == nil {
			return
		}
		if err := p.room.awareness.ApplyUpdate(removalBytes, nil); err != nil {
			p.server.log().Warn("apply removal awareness failed", "room", p.roomName, "err", err)
		}
		p.broadcastAwareness(removalBytes)
	})
}

// encodeAwarenessRemoval builds a raw awareness update that marks the given
// client IDs as removed (null state), at each client's CURRENT clock as the
// room's shared Awareness sees it — deliberately NOT incremented (#226).
//
// An earlier version bumped by one, on the (wrong) assumption that a
// removal needs a fresh clock to be admitted. It does not: Awareness.
// ApplyUpdate's equal-clock rule already accepts a null entry at the SAME
// clock as an existing active one ("equal clock + null + currently-active
// -> accept" — see that method's doc and its #73 vector C2 comment) — every
// id reaching this function came from aw.GetStates(), which only returns
// active entries, so that gate is satisfied as-is. Bumping past it instead
// created a real bug: a disconnecting client's rejoin heartbeat (Awareness.
// Heartbeat) ALSO bumps by exactly one, from that client's own last-known
// clock — which, absent any intervening update, is the identical base this
// function reads from aw.GetStates(). The removal and the rejoin then
// landed on the SAME clock, and at an equal clock ApplyUpdate always favors
// the null side over an active one no matter which arrives first at a
// given peer — so a client that disconnected and immediately rejoined had
// its genuine reappearance silently suppressed everywhere else in the room.
// Leaving the clock unbumped removes the tie entirely: the rejoin's own
// bump is now strictly newer than the removal in every case, and
// ApplyUpdate's ordinary newer-clock path (not the equal-clock one) admits
// it unconditionally, regardless of arrival order. See
// TestUnit_EncodeAwarenessRemoval_UnbumpedSurvivesRejoinTie.
//
// This also matches y-protocols' removeAwarenessStates: it bumps the clock
// only when the removed client IS the awareness instance's own local
// client (a self-transition, mirrored here by Awareness.ApplyUpdate's
// separate self-state-protection path); for every other client — exactly
// this function's case, synthesising a removal on ANOTHER client's behalf —
// it just deletes the entry and leaves the clock alone.
func encodeAwarenessRemoval(aw *awareness.Awareness, clientIDs []uint64) []byte {
	states := aw.GetStates()
	var toRemove []struct {
		id    uint64
		clock uint64
	}
	for _, id := range clientIDs {
		if cs, ok := states[id]; ok {
			toRemove = append(toRemove, struct {
				id    uint64
				clock uint64
			}{id, cs.Clock})
		}
	}
	if len(toRemove) == 0 {
		return nil
	}
	return encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(uint64(len(toRemove)))
		for _, item := range toRemove {
			enc.WriteVarUint(item.id)
			enc.WriteVarUint(item.clock)
			enc.WriteVarString("null")
		}
	})
}

// syncFrame wraps a sync message as a frame (outer type 0, raw payload).
func syncFrame(syncMsg []byte) []byte {
	return encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgSync)
		enc.WriteRaw(syncMsg) // sync payload is NOT VarBytes-wrapped
	})
}

// awarenessFrame wraps an awareness message as a frame (outer type 1,
// VarBytes payload).
func awarenessFrame(awMsg []byte) []byte {
	return encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgAwareness)
		enc.WriteVarBytes(awMsg) // awareness payload IS VarBytes-wrapped
	})
}

// statelessFrame wraps a payload as a Hocuspocus Stateless frame (outer type
// 5, VarString payload).
func statelessFrame(payload string) []byte {
	return encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgStateless)
		enc.WriteVarString(payload)
	})
}

// stateFrameBytes caps each frame the room's state is sent in to a peer that
// holds none of it (encodeStateAnswer), so that the receiver applies one frame
// in one task. A browser applies one Yjs update in
// one main-thread task, and one SyncStep2 of a megabyte is one task of
// seconds; 64 KiB keeps the task short enough for a frame budget.
const stateFrameBytes = 64 << 10

// stateMessageBytes is how long a sync message may be for its frame to stay
// within stateFrameBytes: the frame adds the outer message type, and the
// document name on a connection using Hocuspocus framing (see writeToConn).
func (p *peer) stateMessageBytes() int {
	frame := syncFrame(nil)
	if p.hocuspocusFraming {
		frame = encoding.EncodeBytes(func(enc *encoding.Encoder) {
			enc.WriteVarString(p.roomName)
			enc.WriteRaw(frame)
		})
	}
	return stateFrameBytes - len(frame)
}

// sendStateAnswer writes msgs, the sync messages that answer the peer's
// SyncStep1, as one run of frames, queued in the order given and with
// nothing between them, so a client that reads the run's last message as
// the end of its sync has received every message before it, and no answer to
// a frame it sends next arrives first. Server.StateAnswerStateless, when
// set, heads the run.
func (p *peer) sendStateAnswer(msgs [][]byte) {
	frames := make([][]byte, 0, len(msgs)+1)
	if marker := p.server.StateAnswerStateless; marker != "" {
		frames = append(frames, statelessFrame(marker))
	}
	for _, msg := range msgs {
		frames = append(frames, syncFrame(msg))
	}
	p.writeSeries(peerSendKindOfFrame, frames...)
}

// sendAwareness writes an awareness message (outer type 1, VarBytes payload)
// to this peer.
func (p *peer) sendAwareness(awMsg []byte) {
	p.write(awarenessFrame(awMsg))
}

// broadcastSync sends a sync message to all OTHER peers in the room.
func (p *peer) broadcastSync(syncMsg []byte) {
	p.broadcast(encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgSync)
		enc.WriteRaw(syncMsg)
	}), true)
}

// broadcastUpdate sends update, a V1 update, as a sync Update message to the
// room's peers, the sender too unless excludeSelf (syncUpdateFrame).
func (p *peer) broadcastUpdate(update []byte, excludeSelf bool) {
	p.broadcast(syncUpdateFrame(update), excludeSelf)
}

// syncUpdateFrame is the Sync frame (outer type 0) of an Update message
// carrying update, built in one buffer of its exact length. A relayed update
// can be as long as the frame its sender sent, and building it through
// ygsync.EncodeUpdate and an encoder would copy it twice more, the pooled
// encoder keeping a buffer of that length after.
func syncUpdateFrame(update []byte) []byte {
	n := uint64(len(update))
	frame := make([]byte, 0, 2+uvarintLen(n)+len(update))
	frame = append(frame, byte(msgSync), byte(ygsync.MsgUpdate))
	frame = binary.AppendUvarint(frame, n) // lib0's var uint is LEB128
	return append(frame, update...)
}

// uvarintLen is the bytes binary.AppendUvarint writes n in.
func uvarintLen(n uint64) int {
	l := 1
	for ; n >= 0x80; n >>= 7 {
		l++
	}
	return l
}

// broadcastAwareness sends an awareness update to every current room peer, including its sender.
func (p *peer) broadcastAwareness(awMsg []byte) {
	p.broadcast(encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgAwareness)
		enc.WriteVarBytes(awMsg)
	}), false)
}

// broadcast enqueues data for delivery to peers in the room. If excludeSelf
// is true, the calling peer is excluded.
//
// When a target peer's writeCh is full (slow peer, dead connection, or
// receiver lagging), the peer is disconnected rather than dropping the
// message. This matches Rust yrs-warp's bounded-broadcast pattern: a
// dropped message would leave the peer with a silent gap in their sync
// stream that only resolves on the next exchange. Disconnecting forces
// a reconnect-and-resync flow which the CRDT's pending-structs
// machinery handles cleanly.
//
// A target past Server.PeerWriteQueueBytes is closed before the frame cap is
// checked (see enqueueLocked).
func (p *peer) broadcast(data []byte, excludeSelf bool) {
	p.room.mu.Lock()
	targets := make([]*peer, 0, len(p.room.peers))
	for other := range p.room.peers {
		if excludeSelf && other == p {
			continue
		}
		targets = append(targets, other)
	}
	p.room.mu.Unlock()

	for _, other := range targets {
		// Guard against sending to a closed channel: check p.closed under
		// wmu before attempting the channel send. handleDisconnect sets closed
		// under wmu before closing writeCh, so this is race-free. A closing
		// peer is skipped too (closingLocked).
		other.wmu.Lock()
		if other.closed || other.queueClosed || other.closingLocked() {
			other.wmu.Unlock()
			continue
		}
		if full := other.enqueueLocked(data, "broadcast", false); full {
			// Queue full.
			if p.server.SlowPeerPolicy == SlowPeerResync {
				// Drop this stale delta and flag an in-place resync; runWriter
				// sends a full-state SyncStep2 once the queue drains, so the peer
				// converges without a reconnect.
				other.needsResync = true
				p.server.log().Debug("peer write queue full; scheduling in-place resync",
					"room", other.roomName,
					"queueSize", cap(other.writeCh))
			} else {
				// Disconnect the slow peer; the read loop runs handleDisconnect.
				p.server.log().Warn("peer write queue full; closing slow peer",
					"room", other.roomName,
					"queueSize", cap(other.writeCh))
				other.closeQueueLocked()
			}
		}
		other.wmu.Unlock()
	}
}

// write enqueues a raw binary message for delivery to this peer via the
// per-peer writer goroutine. H2: skips the write if the peer has already
// been marked closed, or is closing (closingLocked). If the queue is
// full the peer is disconnected: a dropped handshake reply (sendSync /
// sendAwareness) leaves the remote peer hung waiting for a response it will
// never receive. Closing the connection forces a reconnect-and-resync,
// matching the broadcast contract.
// A frame over Server.PeerWriteQueueBytes closes it too (see enqueueLocked).
func (p *peer) write(data []byte) {
	p.wmu.Lock()
	p.writeLocked(data, false)
	p.wmu.Unlock()
}

// writeLocked is write with wmu held, leaving handshake frames outside the
// byte budget.
func (p *peer) writeLocked(data []byte, handshake bool) {
	if p.closed || p.queueClosed || p.closingLocked() {
		return
	}
	if full := p.enqueueLocked(data, "direct send", handshake); full {
		// Queue full during a direct send (e.g. handshake reply) — disconnect.
		// Unlike a silent drop, closing the connection lets the CRDT
		// pending-structs machinery recover via reconnect-and-resync.
		p.server.log().Warn("peer write queue full during direct send; closing peer",
			"room", p.roomName,
			"queueSize", cap(p.writeCh))
		p.closeQueueLocked()
	}
}

// closeConn closes the connection and makes the read loop drop the input it
// has not handled. It ends a peer the server is done with while the peer is
// still there to reconnect, such as one whose queue overflowed, one cancelled
// or shut down, or one that asked to close, and a client that reconnects
// sends its updates again. A write that fails while the read loop still takes
// the peer's input does not call it: the peer may be gone for good with its
// last frames unread (see writeToConn).
func (p *peer) closeConn() {
	p.inputClosed.Store(true)
	_ = p.conn.Close()
}

// closeQueueLocked closes a peer whose write queue overflowed, with wmu held,
// and marks it so that the overflow is logged once.
func (p *peer) closeQueueLocked() {
	p.queueClosed = true
	p.closeHeldLocked()
	p.closeConn()
}

// runWriter is the dedicated per-peer broadcast writer, serialising writeCh
// to the connection until writeCh closes or a write fails. With
// Server.OnPeerSend set it also moves the messages the hook held into
// writeCh as their waits close (nextFrame).
//
// This pattern mirrors Rust yrs-warp's per-peer sink task. It replaces
// the previous "spawn one goroutine per peer per broadcast" model, which
// produced unbounded goroutine churn under high broadcast cardinality
// and had no backpressure mechanism.
func (p *peer) runWriter() {
	defer close(p.writerDone)
	for {
		data, ok := p.nextFrame()
		if !ok {
			return
		}
		if data == nil {
			// close-directive sentinel (#104 G1): flush is done; emit the WS
			// close control frame on this goroutine, then stop.
			p.sendCloseFrame()
			return
		}
		if p.writeBudget > 0 {
			p.wmu.Lock()
			p.creditLocked(len(data))
			p.wmu.Unlock()
		}
		if !p.writeToConn(data) {
			return
		}

		// SlowPeerResync: if a broadcast was dropped while this peer was behind,
		// resync it now that the backlog has drained. Gated on the policy so the
		// default SlowPeerDisconnect path takes no extra lock per write.
		// SlowPeerPolicy, like the other Server config fields, is expected to be
		// set before ServeHTTP and not mutated while serving, so this read is
		// unsynchronised.
		if p.server.SlowPeerPolicy == SlowPeerResync && !p.maybeResync() {
			return
		}
	}
}

// writeToConn performs one conn write for the runWriter goroutine. wmu is held
// only long enough to read the closed flag; the (possibly blocking) WriteMessage
// runs WITHOUT wmu so that a slow peer cannot stall broadcast(), which must take
// the same wmu to enqueue frames for OTHER peers. This is safe because runWriter
// is the sole goroutine that ever calls conn.WriteMessage (all sends funnel
// through writeCh), and gorilla/websocket permits conn.Close() — used by the
// disconnect path and teardown — to run concurrently with a write. Returns false
// when the writer goroutine should exit.
//
// A failed write stops the writer (stopWriting): what is queued is dropped and
// nothing more is queued for the peer, but the connection stays open, and the
// read loop goes on handling what the peer sent until the peer's close frame,
// the end of the stream, or a deadline failedWriteReadWait away, whichever
// comes first; its teardown then ends the connection and the peer leaves its
// room. A browser closing a page sends its close frame behind its last edit and
// drops the connection without waiting for the server's, so a write to it
// fails while that edit still waits to be read, and closing the connection
// here would lose the edit. The deadline is what ends a peer that stays
// connected, since gorilla's read side outlives a write timeout and would
// keep the peer in its room. A write that fails once the read loop drops the
// peer's input (inputClosed) closes the connection with closeConn, since
// nothing it could read is wanted. A write refused because a close frame went
// out first does neither: that close's handshake ends the connection.
func (p *peer) writeToConn(data []byte) bool {
	p.wmu.Lock()
	closed := p.closed
	p.wmu.Unlock()
	if closed {
		return false
	}
	if p.hocuspocusFraming {
		data = encoding.EncodeBytes(func(enc *encoding.Encoder) {
			enc.WriteVarString(p.roomName)
			enc.WriteRaw(data)
		})
	}
	if err := p.conn.SetWriteDeadline(time.Now().Add(p.server.peerWriteTimeout())); err != nil {
		p.server.log().Debug("set write deadline failed; closing", "room", p.roomName, "err", err)
		p.closeConn()
		return false
	}
	if err := p.conn.WriteMessage(gws.BinaryMessage, data); err != nil {
		if errors.Is(err, gws.ErrCloseSent) {
			// The close frame went out ahead of this frame, from enqueueClose's
			// full-queue fallback or for a cancel cause (closeForCause), and
			// gorilla writes nothing after it. Closing the connection here
			// would lose that frame to a reset (see sendCloseFrame). What is
			// still queued is dropped now rather than held until the handshake
			// ends; a closing peer is queued nothing more (closingLocked), and
			// handleDisconnect closes writeCh, which ends this loop.
			p.server.log().Debug("close frame sent ahead of queued frames; dropping them", "room", p.roomName)
			for range p.writeCh {
			}
			return false
		}
		if p.inputClosed.Load() {
			// A write that fails after the server closed the connection, or
			// began to close it, is expected.
			p.server.log().Debug("write to peer failed; closing", "room", p.roomName, "err", err)
			p.closeConn()
			return false
		}
		p.stopWriting(err)
		return false
	}
	return true
}

// stopWriting ends the writer's work for a peer whose write failed with err
// while the read loop still takes its input, and gives the read loop
// failedWriteReadWait at most to finish. Nothing more is queued for the peer
// (queueClosed), and what is queued is dropped until handleDisconnect closes
// writeCh, as after a close frame (see writeToConn). The read deadline is
// stored before it is set, so the read loop keeps it (setReadLoopDeadline),
// and is set on the net.Conn, whose methods any goroutine may call, since
// gorilla leaves its own SetReadDeadline to the read loop. The warning is
// logged once the deadline is in place. A deadline that cannot be set closes
// the connection.
func (p *peer) stopWriting(err error) {
	p.wmu.Lock()
	p.queueClosed = true
	p.wmu.Unlock()
	wait := p.server.failedWriteReadWait()
	deadline := time.Now().Add(wait)
	p.failedWriteDeadline.Store(deadline.UnixNano())
	if derr := p.conn.NetConn().SetReadDeadline(deadline); derr != nil {
		p.server.log().Warn("write to peer failed; closing", "room", p.roomName, "err", err)
		p.closeConn()
	} else {
		p.server.log().Warn("write to peer failed; stop writing, read on until the close",
			"room", p.roomName, "err", err, "readWait", wait)
	}
	for range p.writeCh {
	}
}

// setReadLoopDeadline sets the read loop's own read deadline, t, and then sets
// back the deadline a failed write set (stopWriting), if one did, so that
// neither the read loop's first-read deadline nor its clearing of that deadline
// on the peer's first frame lifts the bound on a peer the server no longer
// writes to. It runs only on the read loop. However it interleaves with
// stopWriting, the failed write's deadline is the last one set: stopWriting
// stores the deadline before it sets it, and this loads it after it sets t, so
// either the load sees it and sets it again after t, or the load came before
// the store, and so t was set before stopWriting sets the deadline.
func (p *peer) setReadLoopDeadline(t time.Time) error {
	if err := p.conn.SetReadDeadline(t); err != nil {
		return err
	}
	if d := p.failedWriteDeadline.Load(); d != 0 {
		return p.conn.SetReadDeadline(time.Unix(0, d))
	}
	return nil
}

// maybeResync sends a one-shot full-state resync (SyncStep2 + current awareness)
// when a broadcast was dropped under SlowPeerResync and the write queue has since
// drained. The full state supersedes the dropped incremental updates, so the peer
// converges without a reconnect. Returns false if the connection is dead and the
// writer goroutine should exit.
//
// This runs only in the runWriter goroutine, so the frame writes here cannot race
// another conn writer; wmu is taken only to read the closed/needsResync flags,
// never held across a write (see writeToConn for why).
func (p *peer) maybeResync() bool {
	p.wmu.Lock()
	// Wait until the backlog has fully drained so the resync is not immediately
	// followed by now-stale queued deltas.
	if p.closed || p.queueClosed || !p.needsResync || len(p.writeCh) > 0 {
		notClosed := !p.closed && !p.queueClosed
		p.wmu.Unlock()
		return notClosed
	}
	p.needsResync = false
	p.wmu.Unlock()

	// Build resync frames without holding wmu: crdt.Doc and Awareness are
	// internally synchronised.
	step2 := syncFrame(encodeSyncStep2Msg(crdt.EncodeStateAsUpdateV1(p.room.doc, nil)))
	aw := awarenessFrame(p.room.awareness.EncodeUpdate(nil))

	// Send the frames via the same wmu-free write path as normal broadcasts, so a
	// slow peer cannot stall broadcast() during the resync either.
	for _, frame := range [][]byte{step2, aw} {
		if !p.writeToConn(frame) {
			return false
		}
	}
	p.server.log().Debug("sent in-place resync to recovered slow peer", "room", p.roomName)
	return true
}
