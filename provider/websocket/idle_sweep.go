package websocket

import (
	"sort"
	"time"
)

// defaultIdleSweepCap bounds the derived sweep cadence so a very large
// RoomIdleTimeout does not leave eviction latency unbounded.
const defaultIdleSweepCap = 30 * time.Second

// ensureIdleSweeper starts the single per-Server idle-room sweeper goroutine the
// first time it is called while RoomIdleTimeout > 0 and ManualIdleSweep is
// false. It is a cheap sync.Once fast-path on every subsequent call and a
// complete no-op in eager-evict mode (RoomIdleTimeout == 0) or while
// ManualIdleSweep is true, so calling it on every room creation is safe. The
// goroutine runs until Shutdown closes s.shutdownCh, then closes s.sweeperDone.
func (s *Server) ensureIdleSweeper() {
	if s.RoomIdleTimeout <= 0 {
		return
	}
	if s.ManualIdleSweep {
		return
	}
	s.sweeperOnce.Do(func() {
		s.sweeperStarted.Store(true)
		go s.idleSweepLoop()
	})
}

// idleSweepInterval returns how often the sweeper wakes. Tests may set
// s.idleSweepInterval for a short deterministic period; otherwise it is derived
// from RoomIdleTimeout (half the timeout, clamped to [1s, defaultIdleSweepCap])
// so eviction latency stays bounded without polling needlessly often.
func (s *Server) idleSweepIntervalDur() time.Duration {
	if s.idleSweepInterval > 0 {
		return s.idleSweepInterval
	}
	d := s.RoomIdleTimeout / 2
	if d < time.Second {
		d = time.Second
	}
	if d > defaultIdleSweepCap {
		d = defaultIdleSweepCap
	}
	return d
}

// idleSweepLoop is the sweeper goroutine body. It ticks at idleSweepIntervalDur
// and evicts expired / over-cap idle rooms each tick until Shutdown fires. It
// closes s.sweeperDone on exit so Shutdown / tests can observe a clean stop.
func (s *Server) idleSweepLoop() {
	defer close(s.sweeperDone)
	ticker := time.NewTicker(s.idleSweepIntervalDur())
	defer ticker.Stop()
	for {
		select {
		case <-s.shutdownCh:
			return
		case <-ticker.C:
			s.sweepIdleRooms(time.Now())
		}
	}
}

// idleCandidate is a snapshot of one idle-resident room taken under s.rmu.
type idleCandidate struct {
	name      string
	rm        *room
	idleSince time.Time
}

// SweepIdleRooms runs one pass of the idle-room sweeper at now, as one tick of
// the background sweeper does. It evicts empty rooms idle for RoomIdleTimeout
// or longer and, when MaxResidentRooms > 0, the least-recently-idle rooms over
// that bound. It uses the same eviction path: flush before eviction, then
// OnUnloadDocument.
//
// The pass reads no clock: now determines which rooms have expired.
// It does nothing when RoomIdleTimeout is 0. A test can keep its production
// timeout and run a pass at an instant past the idle deadline.
//
// It is safe to call alongside the background sweeper because eviction
// re-checks each room under its lock. Do not call it during or after Shutdown,
// which joins the background sweeper.
func (s *Server) SweepIdleRooms(now time.Time) { s.sweepIdleRooms(now) }

// sweepIdleRooms performs one sweep pass. It snapshots the idle-resident rooms
// under s.rmu (O(1) per room; no I/O and no flush under the lock), then decides
// which to evict: any room idle longer than RoomIdleTimeout, plus — when
// MaxResidentRooms > 0 — the least-recently-idle rooms in excess of the bound
// (LRU). Each eviction goes through evictIdleRoom, which re-checks emptiness
// under rm.mu and performs the v1.37.0 flush-before-evict teardown. s.rmu is
// never held across a flush or eviction.
func (s *Server) sweepIdleRooms(now time.Time) {
	timeout := s.RoomIdleTimeout
	if timeout <= 0 {
		return
	}

	// Snapshot idle-resident rooms. A room counts as idle only when it is empty
	// (len(peers)==0) AND carries a non-zero idleSince stamp — i.e. genuinely
	// idle, not merely looked up. Skip rooms still loading (ready not closed):
	// idleSince is only ever stamped post-load, so this is belt-and-braces.
	var idle []idleCandidate
	s.rmu.RLock()
	for name, rm := range s.rooms {
		select {
		case <-rm.ready:
		default:
			continue
		}
		rm.mu.Lock()
		if len(rm.peers) == 0 && !rm.idleSince.IsZero() {
			idle = append(idle, idleCandidate{name: name, rm: rm, idleSince: rm.idleSince})
		}
		rm.mu.Unlock()
	}
	s.rmu.RUnlock()

	if len(idle) == 0 {
		return
	}

	// Order least-recently-idle first so the LRU overflow slice is the oldest
	// rooms and eviction below happens oldest-first.
	sort.Slice(idle, func(i, j int) bool {
		return idle[i].idleSince.Before(idle[j].idleSince)
	})

	// overflow is how many of the oldest idle rooms must go purely to satisfy the
	// MaxResidentRooms LRU bound, independent of the timeout.
	overflow := 0
	if s.MaxResidentRooms > 0 && len(idle) > s.MaxResidentRooms {
		overflow = len(idle) - s.MaxResidentRooms
	}

	for i, c := range idle {
		expired := now.Sub(c.idleSince) >= timeout
		lru := i < overflow
		if expired || lru {
			// evictIdleRoom re-verifies peers==0 and the exact idle stamp under
			// rm.mu before committing, so a room that was rejoined or re-stamped
			// between the snapshot and here is safely left alone.
			s.evictIdleRoom(c.name, c.rm, c.idleSince)
		}
	}
}

// evictIdleRoom evicts a single idle-resident room using the same teardown
// primitives as handleDisconnect / CloseRoom: a flush request before the
// eviction (flushReq/ack, no lock held across it), a pointer-identity guarded
// delete from s.rooms under s.rmu+rm.mu, closing persistStop, waiting persistDone,
// stopping awareness auto-expiry, tearing down relay observers, and firing
// OnUnloadDocument. It is purpose-built for the sweeper rather than shared with
// those two paths (whose eviction is interleaved with peer removal, semaphore
// release, OnLastPeer, and awareness-removal broadcasts) so their reviewed code
// is left untouched; it follows the same steps, except that it waits for
// persistDone only when it removed the room itself, and that it stops at a
// false flush ack, which CloseRoom only logs.
//
// CRITICAL: expectIdle is the idleSince observed in the snapshot. Eviction
// commits only if, under rm.mu, the room is STILL empty AND idleSince is
// unchanged AND no caller is mid-join (inflight == 0). A rejoin clears
// idleSince (→ zero); any join/leave churn restamps it to a different
// time.Now(); relay/Apply activity clears it via clearIdle and restamps it to
// a later time.Now() on return (markIdleIfEmpty). All three make the
// Equal check fail, so the sweeper never evicts a room that became active — it
// evicts on emptiness, never on the stale stamp alone. The inflight guard
// additionally covers the #192 orphan-reap paths (ServeHTTP pre-registration
// failures): a concurrent joiner that has obtained the room via
// getOrCreateRoom but not yet registered its peer holds inflight > 0, which
// blocks eviction even though peers is still 0 and idleSince is still zero
// (#193 review).
//
// On a false flush ack this path neither removes the room nor stops the
// worker, so a batch the coalescing path retained is attempted again later,
// and a reconnect meanwhile, while the room stays in s.rooms, finds the warm
// in-memory doc rather than reloading a stale store. With no ack, because the
// worker had already exited, flushOK stays true and the eviction below can go
// on, subject to its re-check.
func (s *Server) evictIdleRoom(name string, rm *room, expectIdle time.Time) bool {
	return s.evictIdleRoomAt(rm, idleEvictionAttempt{name: name, stamp: expectIdle})
}

func (rm *room) idleEvictionAllowed(stamp time.Time) bool {
	return rm.inflight == 0 && len(rm.peers) == 0 && rm.idleSince.Equal(stamp) &&
		(!rm.departure.held || rm.departure.notified)
}

func (s *Server) evictIdleRoomAt(rm *room, attempt idleEvictionAttempt) bool {
	// A rejected join must not flush a room that still has peers or callers.
	s.rmu.RLock()
	rm.mu.Lock()
	uses := rm.roomUses
	eligible := s.rooms[attempt.name] == rm && rm.idleEvictionAllowed(attempt.stamp) &&
		(attempt.uses == 0 || attempt.uses == uses)
	rm.mu.Unlock()
	s.rmu.RUnlock()
	if !eligible {
		return false
	}
	// FLUSH-BEFORE-EVICT (#175 follow-up). Ask the worker to flush the pending
	// batch before this path removes rm from s.rooms, if the worker has not
	// exited; a racing CloseRoom may already have removed rm, and the worker
	// can take this request after that removal, before it selects its closed
	// persistStop. No lock is held across the send/ack; the ack is buffered
	// (cap 1) so the worker never blocks. Guard against a worker that already
	// exited via the persistDone branch.
	flushOK := true
	if rm.flushReq != nil {
		ack := make(chan bool, 1)
		rm.awaitOverflow()
		select {
		case rm.flushReq <- ack:
			flushOK = <-ack
		case <-rm.persistDone:
			// Worker already gone; its exit-flush handled durability best-effort.
		}
	}
	if !flushOK {
		// Abort: neither remove the room nor stop the worker; a batch the coalescing path retained is attempted again later.
		return false
	}

	evicted := false
	s.rmu.Lock()
	rm.mu.Lock()
	// Re-check under the locks: only evict a room that is STILL empty and STILL
	// carries the exact idle stamp we snapshotted. This mirrors handleDisconnect's
	// own re-check and is the guarantee that we never evict on idleSince alone.
	if s.rooms[attempt.name] == rm && rm.roomUses == uses && rm.idleEvictionAllowed(attempt.stamp) {
		delete(s.rooms, attempt.name)
		evicted = true
		if rm.persistStop != nil {
			select {
			case <-rm.persistStop:
				// already closed by a racing teardown
			default:
				close(rm.persistStop)
			}
		}
	}
	rm.mu.Unlock()
	s.rmu.Unlock()

	if !evicted {
		return false
	}

	// Wait for the persistence goroutine to drain and exit before the room
	// reference becomes garbage.
	if rm.persistDone != nil {
		<-rm.persistDone
	}
	// Stop awareness auto-expiry, tear down relay observers, fire OnUnloadDocument.
	rm.awareness.Destroy()
	s.teardownRelayRoom(rm, attempt.name)
	s.notifyDocumentUnload(attempt.name, rm.doc)
	return true
}

type roomDeparture struct {
	name                    string
	held, flushed, notified bool // guarded by room.mu
}

type idleEvictionAttempt struct {
	name  string
	stamp time.Time
	uses  uint64
}

func (s *Server) finishPeerDeparture(rm *room, arrival uint64) {
	rm.mu.Lock()
	if rm.peerArrival != arrival {
		rm.mu.Unlock()
		return
	}
	rm.departure.notified = true
	attempt := rm.scheduleHeldEvictionLocked(s.RoomIdleTimeout)
	rm.mu.Unlock()
	if attempt.name != "" {
		s.startDeferredEagerEviction(rm, attempt)
	}
}

func (rm *room) scheduleHeldEvictionLocked(idleTimeout time.Duration) idleEvictionAttempt {
	if !rm.departure.held || !rm.departure.notified || !rm.departure.flushed || rm.inflight != 0 {
		return idleEvictionAttempt{}
	}
	rm.idleSince = time.Now()
	if idleTimeout > 0 || rm.eagerEvictionRunning {
		return idleEvictionAttempt{}
	}
	rm.eagerEvictionRunning = true
	return idleEvictionAttempt{name: rm.departure.name, stamp: rm.idleSince, uses: rm.roomUses}
}

func (s *Server) startDeferredEagerEviction(rm *room, attempt idleEvictionAttempt) {
	// Register before Shutdown snapshots the room map, or leave the room
	// for Shutdown to drain. The release path must not wait on persistence.
	s.rmu.Lock()
	if s.rooms[attempt.name] != rm || s.shuttingDown() {
		s.rmu.Unlock()
		return
	}
	s.eagerEvictions.enter()
	s.rmu.Unlock()
	go s.finishDeferredEagerEviction(rm, attempt)
}

func (s *Server) finishDeferredEagerEviction(rm *room, attempt idleEvictionAttempt) {
	defer s.eagerEvictions.leave()
	for {
		evicted := s.evictIdleRoomAt(rm, attempt)
		rm.mu.Lock()
		next := idleEvictionAttempt{name: rm.departure.name, stamp: rm.idleSince, uses: rm.roomUses}
		// A new caller can add writes while the worker flushes off-lock.
		// Once that caller leaves, flush again before trying to remove it.
		again := !evicted && rm.departure.held && rm.departure.flushed && rm.idleEvictionAllowed(next.stamp) &&
			next.uses != attempt.uses && !s.shuttingDown()
		if !again {
			rm.eagerEvictionRunning = false
		}
		rm.mu.Unlock()
		if !again {
			return
		}
		attempt = next
	}
}
