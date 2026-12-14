package websocket

import (
	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
)

// sendRefusalStateless is deliberately separate from sending the status: an
// answer queue can call it only when all earlier answers have gone out.
func (p *peer) sendRefusalStateless(closeWith *PeerClose) {
	if closeWith.Stateless == "" {
		return
	}
	p.write(encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgStateless)
		enc.WriteVarString(closeWith.Stateless)
	}))
}

// observeGuardedLandings forwards each guarded landing's commit, not the raw
// parked frame, to every peer: the sender of its predecessor and the original
// sender both need it. The commit also carries the ordinary parked work the
// landing unblocked, which it drains in its own transaction. It uses
// OnGuardedCommit, so other transactions pay no observer snapshot or encode
// for it. It does not use the public BroadcastUpdate method: during
// OnRoomReady the room's ready barrier is intentionally still open. Under
// Server.RelayRewrittenOnceStored a landing the room's repair wrote in
// (crdt.GuardedLanding.Rewritten) is forwarded once its commit is stored,
// and not at all when it was not stored.
func (s *Server) observeGuardedLandings(r *room) {
	r.doc.OnGuardedCommit(func(update []byte, origin any) {
		if len(update) == 0 {
			return
		}
		relay := func() {
			r.mu.Lock()
			peers := make([]*peer, 0, len(r.peers))
			for p := range r.peers {
				peers = append(peers, p)
			}
			r.mu.Unlock()
			if len(peers) == 0 {
				return
			}
			frame := encodeBroadcastWire(update)
			for _, p := range peers {
				p.write(frame)
			}
		}
		if s.relaysOnceStored() {
			stored := r.stores.claim(origin, update)
			landing, _ := origin.(*crdt.GuardedLanding)
			switch {
			case landing == nil || !landing.Rewritten:
				if stored != nil {
					r.stores.release(stored)
				}
			case stored != nil:
				r.stores.relayOnceStored(stored, relay)
				return
			default:
				// Without the record of its store the commit could go out
				// before the store holds it, or after a store that failed.
				s.log().Debug("relayed a rewritten guarded landing to no peer: its store is not recorded")
				return
			}
		}
		relay()
	})
}
