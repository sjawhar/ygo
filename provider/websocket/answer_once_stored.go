package websocket

import (
	"context"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/reearth/ygo/crdt"
	ygsync "github.com/reearth/ygo/sync"
)

// PersistenceAdapterStored is an optional extension to PersistenceAdapter
// for Server.AnswerOnceStored. StoreUpdateStored is StoreUpdateContext that
// also says whether the update is stored once the call returns: an adapter
// may return nil for an update it dropped (one of a room it has given up on,
// say), which AnswerOnceStored must not answer as stored. Under
// AnswerOnceStored the persistence worker calls it, when the adapter
// implements it, in place of StoreUpdateContext and StoreUpdate; otherwise an
// update is stored when the call that took it returned nil. Without the
// option it is never called.
type PersistenceAdapterStored interface {
	StoreUpdateStored(ctx context.Context, room string, update []byte) (stored bool, err error)
}

// answersOnceStored is whether a peer's answers wait for the store: under
// AnswerOnceStored, on a server with persistence. Without persistence nothing
// stores an update, and every answer goes out as without the option.
func (s *Server) answersOnceStored() bool {
	return s.AnswerOnceStored && s.persistence != nil
}

// relaysOnceStored is whether a rewritten commit's relay waits for its
// store: under RelayRewrittenOnceStored with the options it needs.
func (s *Server) relaysOnceStored() bool {
	return s.RelayRewrittenOnceStored && s.RelayIntegratedOnly && s.RelayRewrittenApplies && s.answersOnceStored()
}

// storeOne is one adapter call for update, the call the persistence worker
// makes, and whether it stored update: under AnswerOnceStored,
// StoreUpdateStored's answer where the adapter implements it, and otherwise a
// nil error.
func (s *Server) storeOne(ctx context.Context, name string, update []byte) (bool, error) {
	if st, ok := s.persistence.(PersistenceAdapterStored); ok && s.answersOnceStored() {
		return st.StoreUpdateStored(ctx, name, update)
	}
	var err error
	if pac, ok := s.persistence.(PersistenceAdapterContext); ok {
		err = pac.StoreUpdateContext(ctx, name, update)
	} else {
		err = s.persistence.StoreUpdate(name, update)
	}
	return err == nil, err
}

// updateKey is what a commit's store is found by: the first byte of the very
// update slice the room's OnUpdate observers were handed, which the
// persistence worker is handed too. Until its store is known the update is
// held by the worker's queue, so no other update has that address.
func updateKey(update []byte) *byte { return unsafe.SliceData(update) }

// noteStored records whether update, a commit of r, was stored, and sends
// the relay and the answers that waited for it (roomStores.settle). A
// second call for the same update finds nothing. It runs on the
// persistence worker's goroutine, or on the committing one for a retired
// room's write (persistStranded).
func (s *Server) noteStored(r *room, update []byte, stored bool) {
	if !s.answersOnceStored() || len(update) == 0 {
		return
	}
	r.stores.settle(update, stored)
}

// armStore is the first step of the room's persistence observer, which runs
// on the committing goroutine before the update reaches the worker: every
// commit of the room, whoever made it, is a store the answers wait for.
// Under RelayRewrittenOnceStored the commit of a peer's apply or of a
// guarded landing is kept for its relay to claim (roomStores.claim).
func (s *Server) armStore(r *room, update []byte, origin any) {
	if !s.answersOnceStored() || len(update) == 0 {
		return
	}
	var kept any
	if s.relaysOnceStored() {
		switch origin.(type) {
		case *peer, *crdt.GuardedLanding:
			kept = origin
		}
	}
	r.stores.arm(update, kept)
}

// roomStores is a room instance's record, under AnswerOnceStored, of the
// stores of its commits: each commit the room's persistence observer sees is
// numbered (arm), and settled when the worker reports its store (settle). A
// peer's answer of 1 waits until every commit numbered when the answer was
// decided is settled (after), and goes out as 0 once a commit of the room
// instance was not stored (unstored). So a frame whose apply commits
// nothing - a SyncStep2 or a resend of what the room holds - takes the
// verdict of the newest store still running, whichever peer's commit it
// stores, as a frame that commits takes its own; and an edit the room holds
// only because a commit that was not stored put it there is never answered
// applied. A room loaded again is a new instance and starts clean.
//
// Under RelayRewrittenOnceStored it also holds the relay of a rewritten
// commit until its store is reported (relayOnceStored), and holds back the
// answers of the room's state to a peer while such a commit may wait
// (holds).
type roomStores struct {
	mu       sync.Mutex
	numbered uint64               // commits numbered so far
	open     map[*byte]*openStore // the commits not yet settled, by updateKey
	queue    []*openStore         // the same and settled ones, in number order, from the oldest not settled
	waits    []storesWait         // answers waiting, in the order of through
	unstored atomic.Bool          // a commit of the room instance was not stored
	// kept is each origin's commits that arm kept and its relay has not
	// claimed yet: a peer's, or a guarded landing's.
	kept map[any][]*openStore
	// held is the kept commits that hold state answers back: each until its
	// store is reported or its relay is found not to wait for it.
	held map[*openStore]struct{}
	// run is held from the release of a relay or an answer until it has
	// run: settle takes it before it frees mu, so an answer that after or
	// relayOnceStored finds ready runs only once what an earlier settle
	// released has.
	run sync.Mutex
}

// openStore is one commit whose store the answers wait for, and, once it is
// settled, whether it was stored. relay is the relay waiting for it. A kept
// commit holds state answers back (roomStores.holds) until released closes
// hold.
type openStore struct {
	n               uint64
	settled, stored bool
	key             *byte
	relay           func()
	hold            chan struct{}
}

// storesWait is an answer waiting until every commit up to through is settled.
type storesWait struct {
	through uint64
	then    func()
}

// arm numbers update, a commit of the room, and keeps it for origin's relay
// when origin is not nil.
func (rs *roomStores) arm(update []byte, origin any) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.numbered++
	o := &openStore{n: rs.numbered, key: updateKey(update)}
	if rs.open == nil {
		rs.open = make(map[*byte]*openStore)
	}
	rs.open[o.key] = o
	rs.queue = append(rs.queue, o)
	if origin != nil {
		if rs.kept == nil {
			rs.kept, rs.held = make(map[any][]*openStore), make(map[*openStore]struct{})
		}
		o.hold = make(chan struct{})
		rs.kept[origin] = append(rs.kept[origin], o)
		rs.held[o] = struct{}{}
	}
}

// claim takes the commit update that arm kept for origin, nil when it kept
// none, and releases every other commit kept for origin, as one made under
// the same origin outside the apply, by a hook say. A peer's apply claims
// after it returns and a guarded landing in its OnGuardedCommit observer,
// which runs after the persistence observer, so the store of the commit may
// already be settled, which the openStore still records. A claimed commit
// holds state answers back until its store is reported or release says its
// relay does not wait for it.
func (rs *roomStores) claim(origin any, update []byte) *openStore {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	var claimed *openStore
	for _, o := range rs.kept[origin] {
		if len(update) > 0 && o.key == updateKey(update) {
			claimed = o
		} else {
			rs.releaseLocked(o)
		}
	}
	delete(rs.kept, origin)
	return claimed
}

// release says o's relay does not wait for its store: o no longer holds
// state answers back.
func (rs *roomStores) release(o *openStore) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.releaseLocked(o)
}

func (rs *roomStores) releaseLocked(o *openStore) {
	if o.hold != nil {
		close(o.hold)
		o.hold = nil
		delete(rs.held, o)
	}
}

// holds is a channel for each kept commit that holds state answers back,
// closed once it no longer does.
func (rs *roomStores) holds() []chan struct{} {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if len(rs.held) == 0 {
		return nil
	}
	holds := make([]chan struct{}, 0, len(rs.held))
	for o := range rs.held {
		holds = append(holds, o.hold)
	}
	return holds
}

// relayOnceStored runs relay once o's commit is stored, at once when it
// already is, and never when it was not stored. A relay runs before an
// answer released by the same store or after it (run), so a sender is sent
// its commit before its answer and before a close queued behind it.
func (rs *roomStores) relayOnceStored(o *openStore, relay func()) {
	rs.mu.Lock()
	if !o.settled {
		o.relay = relay
		rs.mu.Unlock()
		return
	}
	if !o.stored {
		rs.mu.Unlock()
		return
	}
	rs.run.Lock()
	rs.mu.Unlock()
	defer rs.run.Unlock()
	relay()
}

// settle records whether update was stored and runs what it releases: the
// relay waiting for update when it was stored, then the answers.
func (rs *roomStores) settle(update []byte, stored bool) {
	rs.mu.Lock()
	o, ok := rs.open[updateKey(update)]
	if !ok {
		rs.mu.Unlock()
		return
	}
	delete(rs.open, o.key)
	o.settled, o.stored = true, stored
	if !stored {
		rs.unstored.Store(true)
	}
	for len(rs.queue) > 0 && rs.queue[0].settled {
		rs.queue[0] = nil
		rs.queue = rs.queue[1:]
	}
	through := rs.numbered
	if len(rs.queue) > 0 {
		through = rs.queue[0].n - 1
	}
	var ready []func()
	if o.relay != nil && stored {
		ready = append(ready, o.relay)
	}
	o.relay = nil
	// Once the store is reported a state answer may carry the commit,
	// whether or not its relay was decided yet.
	rs.releaseLocked(o)
	for len(rs.waits) > 0 && rs.waits[0].through <= through {
		ready = append(ready, rs.waits[0].then)
		rs.waits[0] = storesWait{}
		rs.waits = rs.waits[1:]
	}
	rs.run.Lock()
	rs.mu.Unlock()
	defer rs.run.Unlock()
	for _, then := range ready {
		then()
	}
}

// after runs then once every commit numbered so far is settled, at once when
// every one is.
func (rs *roomStores) after(then func()) {
	rs.mu.Lock()
	if len(rs.queue) > 0 {
		rs.waits = append(rs.waits, storesWait{through: rs.numbered, then: then})
		rs.mu.Unlock()
		return
	}
	rs.run.Lock()
	rs.mu.Unlock()
	defer rs.run.Unlock()
	then()
}

// answerOnceStored resolves a, a frame's SyncStatus, with applied and
// closeWith once every commit of the room numbered by now is stored or
// known not to be (roomStores.after): the frame's own commit when it made
// one, and every other commit that may have put in the room what the frame
// carries. An answer of 0 needs no store, and is ready at once, unless the
// frame's relay waits for its store (held), which the answer must not
// overtake.
func (p *peer) answerOnceStored(a *peerAnswer, applied, held bool, closeWith *PeerClose) {
	if !applied && !held {
		p.resolveAnswer(a, false, closeWith)
		return
	}
	p.room.stores.after(func() { p.resolveAnswer(a, applied, closeWith) })
}

// awaitHeldRelays returns once no commit whose relay may wait for its store
// under RelayRewrittenOnceStored when it was called still waits, so that an
// answer of the room's state sends no repair before the store holds it, or
// once the room's persistence worker retires, or stop closes; it reports
// whether stop closed. A commit whose store failed stops holding too, and
// the state is answered as the room then stands.
func (p *peer) awaitHeldRelays(stop <-chan struct{}) bool {
	if !p.server.relaysOnceStored() {
		return false
	}
	for _, hold := range p.room.stores.holds() {
		select {
		case <-hold:
		case <-p.room.persistRetire:
			return false
		case <-stop:
			return true
		}
	}
	return false
}

// peerAnswers is what a peer is owed under AnswerOnceStored, in the order its
// frames arrived: each frame's SyncStatus, a close the server decided on (a
// hook's refusal, Server.ClosePeer), and the room's SyncStep1
// (Server.ResyncPeer). Each goes out once it is ready and everything before
// it has gone out.
type peerAnswers struct {
	mu    sync.Mutex
	queue []*peerAnswer
}

// peerAnswer is one entry: a frame's SyncStatus (status, applied), a close,
// or both, ready once the stores it waits for are known; or a frame to
// write, ready once it is built.
type peerAnswer struct {
	ready, status, applied bool
	close                  *PeerClose
	frame                  []byte
}

// reserveAnswer takes the next place in p's answers for a frame's SyncStatus.
func (p *peer) reserveAnswer() *peerAnswer {
	return p.reserve(&peerAnswer{status: true})
}

// reserve takes the next place in p's answers for a.
func (p *peer) reserve(a *peerAnswer) *peerAnswer {
	p.answers.mu.Lock()
	p.answers.queue = append(p.answers.queue, a)
	p.answers.mu.Unlock()
	return a
}

// resolveAnswer makes a ready with its answer and close, and sends every
// ready entry at the head of p's answers, in order (sendReadyLocked).
func (p *peer) resolveAnswer(a *peerAnswer, applied bool, closeWith *PeerClose) {
	p.answers.mu.Lock()
	defer p.answers.mu.Unlock()
	a.ready, a.applied, a.close = true, applied, closeWith
	p.sendReadyLocked()
}

// resolveFrame makes a ready with frame to write, and sends every ready
// entry at the head of p's answers, in order (sendReadyLocked).
func (p *peer) resolveFrame(a *peerAnswer, frame []byte) {
	p.answers.mu.Lock()
	defer p.answers.mu.Unlock()
	a.ready, a.frame = true, frame
	p.sendReadyLocked()
}

// sendReadyLocked sends every ready entry at the head of p's answers, in
// order, with the answers' lock held, so two goroutines resolving at once
// cannot send out of order. A SyncStatus goes out as 0 once a commit of the
// room instance was not stored (roomStores.unstored), whatever it was
// resolved with: the room then holds content no store holds, which the
// frame may carry. A refusal's PeerClose.Stateless message goes out here,
// once every earlier answer has, and before this entry's SyncStatus and
// close.
func (p *peer) sendReadyLocked() {
	q := &p.answers
	for len(q.queue) > 0 && q.queue[0].ready {
		head := q.queue[0]
		q.queue[0] = nil
		q.queue = q.queue[1:]
		if head.close != nil {
			p.sendRefusalStateless(head.close)
		}
		if head.status {
			p.sendSyncStatus(head.applied && !p.room.stores.unstored.Load())
		}
		if head.frame != nil {
			p.write(head.frame)
		}
		if head.close != nil {
			p.closeFromAnyGoroutine(head.close.Code, head.close.Reason)
		}
	}
}

// closeFromAnyGoroutine is enqueueClose for a caller on any goroutine. It
// holds wmu across the send of the close sentinel, as write holds it across
// its send, so the send cannot race handleDisconnect's close of writeCh, and
// sends the close frame itself, once wmu is released, when the queue is full.
// It reports whether it queued or sent the close: false for a peer that is
// closed or already closing.
func (p *peer) closeFromAnyGoroutine(code int, reason string) bool {
	p.inputClosed.Store(true)
	p.wmu.Lock()
	if p.closed || p.closeCode != 0 {
		p.wmu.Unlock()
		return false
	}
	p.closeCode, p.closeReason = code, reason
	queued := false
	select {
	case p.writeCh <- nil:
		queued = true
	default:
	}
	p.wmu.Unlock()
	if !queued {
		p.sendCloseFrame()
	}
	return true
}

// ClosePeer closes the peer whose updates carry origin as their transaction
// origin - PeerUpdateInfo.Origin, the origin the room's document records for
// what that peer's updates did - with code and reason, and reports whether
// origin was a peer of s still open. It may be called from any
// goroutine, an OnPeerUpdate hook included. A code ServeHTTP would not send
// (see PeerClose) closes with 4205 "Reset Connection" instead, and a reason
// is cut as a PeerClose's is. Nothing the peer sends from then on lands.
//
// Under AnswerOnceStored the close goes out after every SyncStatus the peer
// is owed for frames it sent before the call, once those are answered, so a
// client reads the answers to its frames before the close; otherwise it goes
// out behind what the peer's write queue holds, as a hook's refusal does.
func (s *Server) ClosePeer(origin any, code int, reason string) bool {
	p, ok := s.openPeer(origin)
	if !ok {
		return false
	}
	if c, r, sendable := sendableClose(code, reason); sendable {
		code, reason = c, r
	} else {
		code, reason = wsCodeResetConnection, wsReasonResetConnection
	}
	p.inputClosed.Store(true)
	if s.answersOnceStored() {
		p.resolveAnswer(p.reserve(&peerAnswer{}), false, &PeerClose{Code: code, Reason: reason})
		return true
	}
	return p.closeFromAnyGoroutine(code, reason)
}

// ResyncPeer sends the peer whose updates carry origin as their transaction
// origin, as for ClosePeer, the room's SyncStep1, which states the room's
// state vector, and reports whether origin was a peer of s still open. A
// provider answers a SyncStep1 with a SyncStep2 carrying what it holds and
// the room lacks, and the room applies and answers that as any other update.
// So a caller that sees the room land content a peer's frame parked, which
// that peer was answered as not applied (AnswerParkedNotApplied), can have
// the peer send its state again and be answered applied.
//
// It may be called from any goroutine, with the room's document locked too
// (from inside a Transact on it, or from an observer that runs under its
// lock): the state vector is read on a goroutine of its own once the
// document's lock is free, so the SyncStep1 states the room as it is then.
// Under AnswerOnceStored the SyncStep1 goes out after every answer the peer
// is owed for frames it sent before the call, once those are answered;
// otherwise it goes out behind what the peer's write queue holds when it is
// read, the answers to those frames included.
func (s *Server) ResyncPeer(origin any) bool {
	p, ok := s.openPeer(origin)
	if !ok {
		return false
	}
	var a *peerAnswer
	if s.answersOnceStored() {
		a = p.reserve(&peerAnswer{})
	}
	go func() {
		frame := syncFrame(ygsync.EncodeSyncStep1(p.room.doc))
		if a != nil {
			p.resolveFrame(a, frame)
			return
		}
		p.write(frame)
	}()
	return true
}

// openPeer is origin as a peer of s that is neither closed nor closing.
func (s *Server) openPeer(origin any) (*peer, bool) {
	p, ok := origin.(*peer)
	if !ok || p.server != s {
		return nil, false
	}
	p.wmu.Lock()
	open := !p.closed && p.closeCode == 0
	p.wmu.Unlock()
	return p, open
}
