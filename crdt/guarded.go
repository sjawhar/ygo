package crdt

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
)

// GuardedLanding is the origin of a remote transaction that judges previously
// guarded structs. A landing always keeps a rollback journal and runs the
// apply check, even when SetJudgedOrigins does not select this origin. Its
// commit also carries the ordinary pending structs and deletions the landed
// structs unblocked (SetJudgedOrigins).
type GuardedLanding struct {
	// Update is this landing's committed V1 diff, published before its
	// after-transaction observers run. It is nil when nothing commits.
	// Observers must treat it as read-only. The library does not mutate it
	// after publication and reuses the commit's OnUpdate bytes when present.
	Update []byte
	// Rewritten is whether the document's apply repair (WithApplyRepair)
	// wrote in the landing's transaction, so that its commit carries writes
	// no peer sent. It is set before the landing's observers run. A write
	// the refusal of the landing's drain took back still counts, so a
	// landing can be Rewritten with none of the repair's writes left in its
	// commit.
	Rewritten    bool
	parents      map[ID]ID
	source       *guardedQueue
	refusedRoots []ID
}

// replayingGuarded is txn's landing while the landing's apply of the guarded
// structs runs, and nil at every other time: outside a landing, and in the
// drain the landing runs after that apply (drainAfterLanding), which is an
// ordinary apply whose parked structs are dropped as any drain drops them.
func replayingGuarded(txn *Transaction) *GuardedLanding {
	if landing, ok := txn.Origin.(*GuardedLanding); ok && landing != nil && landing.source != nil {
		return landing
	}
	return nil
}

func (l *GuardedLanding) refuseRoot(id ID) {
	l.refusedRoots = append(l.refusedRoots, id)
}

// attachParkedRoots copies each guarded struct's original parking sender's
// allowed-roots list onto its freshly decoded landing counterpart.
func (l *GuardedLanding) attachParkedRoots(pending, group []*Item) {
	for _, list := range [][]*Item{pending, group} {
		for _, it := range list {
			if src := l.source.find(it.ID); src != nil && len(src.parkedRoots) > 0 {
				it.parkedRoots = src.parkedRoots
			}
		}
	}
}

// RefusedItemsError identifies the items an apply check refuses. Items names
// each item by its Yjs client and starting clock; Cause explains the refusal.
// It wraps ErrApplyCheck and Cause. A page apply is refused whole; a guarded
// landing drops these items and their children and retries the survivors once.
type RefusedItemsError struct {
	Items []ID
	Cause error
}

// Error describes the refused items and their cause.
func (e *RefusedItemsError) Error() string {
	return fmt.Sprintf("crdt: apply check refused items %v: %v", e.Items, e.Cause)
}

// Unwrap lets errors.Is find ErrApplyCheck and the check's cause.
func (e *RefusedItemsError) Unwrap() []error { return []error{ErrApplyCheck, e.Cause} }

// SetJudgedOrigins selects which remote applies use the document's bounds,
// rollback journal and apply check. The predicate runs once as an apply begins,
// under the write lock, before a journal is allocated. It must not call the
// document. An origin it does not select follows the unbounded apply path,
// including support for moves and subdocuments. Nil restores the usual bounds
// on every remote apply. Local transactions are unaffected. Guarded landings
// are always judged.
//
// A landing drains the ordinary pending queue in its own commit, as an apply
// of its own that the predicate judges under an origin of an unexported type,
// not under the landing's. A predicate that selects only the origins it knows
// leaves that drain unbounded, so what a trusted origin parked behind a
// guarded struct lands as that origin's applies do. With no predicate, or one
// that selects every origin, the drain is judged: the apply check runs on it
// with the landing's origin and ApplyView.Drained true, and a drain it refuses
// is taken back while the landing stands.
func (d *Doc) SetJudgedOrigins(judge func(origin any) bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.judgedOrigins = judge
}

// SetGuardedParking keeps structs parked by judged applies in a separate queue.
// Ordinary applies and pending drains never integrate this queue, and no state
// encode or Clone contains it. Commits report new guarded structs separately
// in LoggedUpdate.Guarded. Deletions still use the ordinary pending queue.
// Turning the option off affects future parks, not structs already guarded.
func (d *Doc) SetGuardedParking(on bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.guardedParking = on
}

// OnGuardedRefused sets the callback for items a guarded landing drops. It runs
// outside the document lock, after the landing's observers. Nil removes it.
// The callback may call document methods; it must not modify items.
func (d *Doc) OnGuardedRefused(fn func(items []ID, cause error)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.onGuardedRefused = fn
}

// OnGuardedCommit registers a callback that fires after every committed
// guarded landing that changes the document, with the landing's immutable V1
// diff and its *GuardedLanding origin. The diff also carries the ordinary
// pending structs and deletions the landing unblocked, which it drains in
// its own commit. It runs outside the document lock after OnUpdate observers.
// Ordinary transactions neither encode for nor snapshot this observer list.
// Returns a concurrent-safe unsubscribe function.
func (d *Doc) OnGuardedCommit(fn func(update []byte, origin any)) func() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.subIDGen++
	id := d.subIDGen
	d.onGuardedCommit = append(d.onGuardedCommit, updateSub{id: id, fn: fn})
	return func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		for i, s := range d.onGuardedCommit {
			if s.id == id {
				d.onGuardedCommit = slices.Delete(d.onGuardedCommit, i, i+1)
				return
			}
		}
	}
}

// guardedRestoreOrigin marks a restore's observer phase even before the
// document enables guarded parking for subsequent page applies.
type guardedRestoreOrigin struct{}

// guardedPendingRetryOrigin is the origin SetJudgedOrigins judges the drain
// of the ordinary pending queue as, when a guarded landing runs that drain in
// its own transaction (drainAfterLanding). It is the origin of no
// transaction: the landing's commit keeps the *GuardedLanding origin.
type guardedPendingRetryOrigin struct{}

// isGuardedCommitOrigin reports whether origin is a guarded landing's, the
// commits OnGuardedCommit observes.
func isGuardedCommitOrigin(origin any) bool {
	landing, ok := origin.(*GuardedLanding)
	return ok && landing != nil
}

// ApplyGuardedUpdateV1 restores structs stored with guarded markers. It queues
// them without applying them, then runs a judged landing for any ready content
// after the queueing transaction's observers. An incomplete group stays
// guarded. Already held structs leave as held. The update's delete set follows
// the ordinary apply path, since deletions are not guarded.
func (d *Doc) ApplyGuardedUpdateV1(update []byte) error {
	structs, ds, err := decodeStructsV1(New(), update)
	if err != nil {
		return err
	}
	return d.TransactE(func(txn *Transaction) error {
		txn.Local = false
		var items []*Item
		for _, c := range clientsSorted(structs) {
			items = append(items, structs[c]...)
		}
		next, _, err := d.mergeGuarded(items)
		if err != nil {
			return err
		}
		if len(ds.clients) > 0 {
			if err := applyV1Txn(txn, encodeStructStoreV1(nil, ds, nil)); err != nil {
				return err
			}
		}
		d.guarded = next
		if next != nil {
			next.force = true
		}
		return nil
	}, guardedRestoreOrigin{})
}

// guardedQueue owns immutable, disjoint, client-clock-ordered structs. A park
// replaces its map and affected client slices, so a journal saves one pointer
// rather than copying the backlog on each ordinary checked apply.
type guardedQueue struct {
	clients map[ClientID][]*Item
	count   int
	wait    StateVector
	force   bool
	// budget is the pending-cap check's read-only view, built only if a
	// later judged apply needs to compare overlapping parked ranges.
	budget *pendingUpdate
}

func (d *Doc) guardedCount() int {
	if d.guarded == nil {
		return 0
	}
	return d.guarded.count
}

func (q *guardedQueue) pendingView() *pendingUpdate {
	if q == nil {
		return nil
	}
	if q.budget == nil {
		items := make([]*Item, 0, q.count)
		for _, c := range clientsSorted(q.clients) {
			items = append(items, q.clients[c]...)
		}
		q.budget = &pendingUpdate{items: items}
	}
	return q.budget
}

// selectJudgedOrigin runs inside the apply's panic recovery. scanBounded sees
// this one decision throughout decoding, integration and rollback. The origin
// judged is the transaction's, but for the drain a landing runs in its own
// transaction (applyOptions.guardedDrain).
func (txn *Transaction) selectJudgedOrigin() {
	d := txn.doc
	origin := txn.Origin
	if txn.apply.guardedDrain {
		origin = guardedPendingRetryOrigin{}
	}
	_, landing := origin.(*GuardedLanding)
	d.landingApply = landing
	d.unjudgedApply = !landing && d.judgedOrigins != nil && !d.judgedOrigins(origin)
}
func (txn *Transaction) endJudgedOrigin() {
	txn.doc.unjudgedApply = false
	txn.doc.landingApply = false
}

func (d *Doc) guardsApply(txn *Transaction) bool {
	return (d.guardedParking || d.landingApply) && txn.applyJournal() != nil && !txn.applyJournal().inDrain()
}

// mergeGuarded computes a replacement before publishing anything. Only
// clients whose held runs overlap arrivals need content copies; all other
// structs remain immutable and shared with the journal's saved queue.
func (d *Doc) mergeGuarded(items []*Item) (*guardedQueue, []*Item, error) {
	old := d.guarded
	q := &guardedQueue{clients: make(map[ClientID][]*Item)}
	if old != nil {
		q.clients = maps.Clone(old.clients)
		q.count = old.count
		q.force = old.force
	}
	arrived := make(map[ClientID][]*Item)
	for _, it := range items {
		if it.ID.Clock+it.Content.Len() > d.store.NextClock(it.ID.Client) {
			arrived[it.ID.Client] = append(arrived[it.ID.Client], it)
		}
	}
	var added []*Item
	for c, run := range arrived {
		held := q.clients[c]
		// A resend wholly covered by the queue must neither consume another slot
		// nor produce another guarded log entry.
		fresh := run[:0]
		overlap := false
		for _, it := range run {
			i := sort.Search(len(held), func(i int) bool { return held[i].ID.Clock+held[i].Content.Len() > it.ID.Clock })
			if i < len(held) && held[i].ID.Clock <= it.ID.Clock && held[i].ID.Clock+held[i].Content.Len() >= it.ID.Clock+it.Content.Len() {
				continue
			}
			overlap = overlap || i < len(held) && held[i].ID.Clock < it.ID.Clock+it.Content.Len()
			fresh = append(fresh, it)
		}
		if len(fresh) == 0 {
			continue
		}
		combined := make([]*Item, 0, len(held)+len(fresh))
		for _, it := range held {
			if overlap {
				copy := *it
				copy.Content = it.Content.Copy()
				combined = append(combined, &copy)
			} else {
				combined = append(combined, it)
			}
		}
		combined = append(combined, fresh...)
		combined = dedupClientStructs(combined)
		q.count += len(combined) - len(held)
		q.clients[c] = combined
		added = append(added, fresh...)
	}
	if q.count+d.store.pending.heldStructs() > max(d.maxPendingItemsLimit(), d.guardedCount()+d.store.pending.heldStructs()) {
		return nil, nil, ErrPendingCap
	}
	if q.count == 0 {
		return nil, nil, nil
	}
	// This apply may have supplied an older group's predecessor before it
	// parked another group. Preserve that readiness across the new wait map.
	q.force = q.force || old.ready(d.store)
	q.setWait(d.store)
	return q, added, nil
}

func (q *guardedQueue) setWait(s *StructStore) {
	q.wait = make(StateVector)
	for c, items := range q.clients {
		q.wait[c] = s.NextClock(c) // also notice an ID supplied by another update
		for _, it := range items {
			if c, at, missing := itemFutureDep(it, s); missing {
				mergePendingMissing(q.wait, c, at)
			}
		}
	}
}
func (q *guardedQueue) ready(s *StructStore) bool {
	if q == nil {
		return false
	}
	if q.force {
		return true
	}
	for c, at := range q.wait {
		if s.NextClock(c) > at {
			return true
		}
	}
	return false
}
func (q *guardedQueue) update() []byte { return encodeStructStoreV1(q.clients, newDeleteSet(), nil) }

func parkGuarded(txn *Transaction, items []*Item) error {
	d := txn.doc
	for _, it := range items {
		notePark(txn, it)
	}
	next, added, err := d.mergeGuarded(items)
	if err != nil {
		return err
	}
	d.guarded = next
	if _, landing := txn.Origin.(*GuardedLanding); !landing {
		state := txn.boundedApply
		state.guardedNew = append(state.guardedNew, added...)
	}
	return nil
}

func guardedUpdate(txn *Transaction) []byte {
	items := txn.newlyGuarded()
	if len(items) == 0 {
		return nil
	}
	byClient := make(map[ClientID][]*Item)
	for _, it := range items {
		if stillParked(txn.doc.store, it) {
			byClient[it.ID.Client] = append(byClient[it.ID.Client], it)
		}
	}
	if len(byClient) == 0 {
		return nil
	}
	for c, items := range byClient {
		byClient[c] = dedupClientStructs(items)
	}
	return encodeStructStoreV1(byClient, newDeleteSet(), nil)
}

// afterGuardedObservers waits for all overlapping observer phases, including
// reentrant transactions, before landing. Another writer can commit meanwhile;
// landGuarded rechecks under the lock and never overtakes its observers.
func (d *Doc) afterGuardedObservers() {
	d.mu.Lock()
	d.guardedObservers--
	ready := d.guardedObservers == 0 && d.guarded.ready(d.store)
	d.mu.Unlock()
	if ready {
		d.landGuarded()
	}
}

// ordinaryPendingReady reports whether a drain of the ordinary pending queue
// has something to try: a parked struct whose missing clock the store now
// holds, or a parked delete range of a client that was given a struct.
func (d *Doc) ordinaryPendingReady() bool {
	s := d.store
	if s.retryable() {
		return true
	}
	for client := range s.pendingDsMoved {
		if ranges := s.pendingDs.clients[client]; len(ranges) > 0 && s.NextClock(client) > ranges[0].Clock {
			return true
		}
	}
	return false
}

// drainAfterLanding drains the ordinary pending queue in the landing's own
// transaction, once the landing's apply has passed its check, so that the
// commit that lands a guarded struct also carries the ordinary structs and
// deletions that waited on it, as the apply that supplies a predecessor
// drains in its own commit. A reader of the document's commits is then never
// handed a landing whose parked deletion a later commit applies.
//
// The drain is a second apply in that transaction, of an update that carries
// nothing, and not a phase of the landing's apply. The landing's check and
// its ApplyView.Inserted are shown the guarded structs alone, and what an
// unjudged origin parked (a move, a subdocument) never enters the landing's
// journal. SetJudgedOrigins judges the drain as guardedPendingRetryOrigin and
// not as the landing. A selector that leaves that origin out gives the drain
// the unbounded path. With no selector, or one that selects it, the drain
// keeps a journal of its own and the document's check judges it
// (ApplyView.Drained); a refusal takes the drain back while the landing
// stands (ErrApplyCheckDrain), moves and subdocuments it landed included, to
// what the landing left (drainParked). The error of this apply is the drain's
// and never the landing's, so the caller drops no guarded item for it and
// tries no landing again. Nor is it anyone else's: a landing runs after
// another commit's observers, with no caller to return an error to, and what
// a refused drain kept parked is drained again by the next apply that fills a
// gap, as after any apply whose drain was refused.
//
// The commit reads the landing's apply state, which is kept across the drain
// and takes from the drain's what the commit owes it (keepDrain). A landing
// is always bounded, so that state is there.
func drainAfterLanding(txn *Transaction) {
	landed, options := txn.boundedApply, txn.apply
	// An unjudged drain has no journal or report of its own. When parked
	// content is out of state, count the structs, splits and deletions it
	// adds to the landing's encoded state without bounding that drain.
	var deletedBefore DeleteSet
	if landed.reportDue && txn.doc.store.parkedOutOfState && len(txn.deleteSet.clients) > 0 {
		deletedBefore = cloneDeleteSet(txn.deleteSet)
	}
	txn.boundedApply = nil
	txn.apply = applyOptions{guardedDrain: true}
	_ = applyV1Txn(txn, []byte{0, 0})
	drained := txn.boundedApply
	// beginRemoteApply keeps only a state tally for an unjudged drain that
	// introduces parked-out content. A judged drain ended its own tally.
	counted := txn.doc.applying
	txn.doc.applying = nil
	txn.boundedApply, txn.apply, txn.refused = landed, options, false
	if drained != nil {
		landed.keepDrain(drained)
	} else if counted != nil {
		landed.report.StateBytes += counted.state + deleteSetGrowthSince(txn, counted, DeleteSet{}, deletedBefore)
	}
}

// keepDrain adds to landed, a landing's apply state, what the drain apply
// that followed the landing in its transaction left for the commit: the
// counts of its report, so the one report the commit makes is of both
// applies and the landing's counts are not replaced by the drain's, and the
// panic of its check, which the commit raises once the lock is released.
// It is the one place the two applies' states meet: whatever else a commit
// reads off the apply state is merged here.
func (landed *boundedApplyState) keepDrain(drained *boundedApplyState) {
	if drained.reportDue {
		landed.report.Integrated += drained.report.Integrated
		landed.report.Bytes += drained.report.Bytes
		landed.report.Split += drained.report.Split
		landed.report.Decoded += drained.report.Decoded
		landed.report.StateBytes += drained.report.StateBytes
		landed.reportDue = true
	}
	// Only commit-visible results cross the apply boundary, never the
	// drain's journal, rollback flag, or scan allowance.
	landed.drainTakenBack = landed.drainTakenBack || drained.drainTakenBack
	landed.discardedStructs += drained.discardedStructs
	landed.discardedRanges += drained.discardedRanges
	landed.discardedSenders = append(landed.discardedSenders, drained.discardedSenders...)
	landed.drainScanned += drained.drainScanned
	if landed.drainRefused == nil {
		landed.drainRefused = drained.drainRefused
	}
	if landed.integrated == nil {
		landed.integrated = drained.integrated
	}
	if drained.checkPanic != nil {
		landed.checkPanic = drained.checkPanic
	}
}

func (d *Doc) landGuarded() {
	var refused []ID
	var cause error
	var notify func([]ID, error)
	origin := &GuardedLanding{}
	d.Transact(func(txn *Transaction) {
		if d.guardedObservers != 1 || !d.guarded.ready(d.store) {
			return
		}
		txn.Local = false
		// Only guarded structs belong to the landing's apply and its check.
		// The ordinary pending queue drains after it, as an apply of its own
		// in this transaction (drainAfterLanding).
		txn.apply.noPendingRetry = true
		q := d.guarded.withoutHeld(d.store)
		d.guarded = q
		if q == nil {
			return
		}
		// Allow up to one drop-and-retry for parked-root refusals plus one for
		// apply-check RefusedItemsError (at most three apply attempts).
		rootDropped, checkDropped := false, false
		for range 3 {
			ready, blocked := q.partitionReady(d.store)
			if ready == nil {
				d.guarded = blocked
				if blocked != nil {
					blocked.force = false
					blocked.setWait(d.store)
				}
				return
			}
			d.guarded = blocked
			origin.parents = make(map[ID]ID)
			origin.source = ready
			origin.refusedRoots = nil
			// An attempt refused whole took back what its repair wrote.
			origin.Rewritten = false
			err := applyV1Txn(txn, ready.update())
			origin.source = nil
			if err == nil {
				origin.parents = nil
				if d.guarded != nil {
					// What is left waits from here, before the drain: a
					// struct the drain integrates can complete another group,
					// which then lands after this commit's observers.
					d.guarded.force = false
					d.guarded.setWait(d.store)
				}
				if d.ordinaryPendingReady() {
					drainAfterLanding(txn)
				}
				return
			}
			var dropIDs []ID
			if len(origin.refusedRoots) > 0 && !rootDropped {
				dropIDs = origin.refusedRoots
				rootDropped = true
			} else {
				var rejection *RefusedItemsError
				if errors.As(err, &rejection) && rejection != nil && len(rejection.Items) > 0 && !checkDropped {
					dropIDs = rejection.Items
					checkDropped = true
				}
			}
			if len(dropIDs) == 0 {
				d.guarded = q
				q.force = false
				q.setWait(d.store)
				return
			}
			remaining, dropped := q.without(dropIDs, origin.parents, d.store)
			refused = append(refused, dropped...)
			cause = err
			notify = d.onGuardedRefused
			q = remaining
			d.guarded = q
			// A whole-apply refusal leaves no observer-visible change. The retry
			// starts a fresh journal at exactly that same state.
			txn.boundedApply = nil
			txn.refused = false
			if q == nil {
				return
			}
		}
		// Exhausted retries after dropping refused items: keep remaining items
		// guarded and re-arm wait thresholds.
		d.guarded = q
		q.force = false
		q.setWait(d.store)
	}, origin)
	if len(refused) > 0 && notify != nil {
		notify(refused, cause)
	}
}

// partitionReady splits q into the dependency-closed subset whose clocks and
// cross-client references are satisfied by s plus earlier ready items in q,
// and the remaining blocked structs. It reuses waiterQueue and the same four
// readiness checks as updateSplitter.blocker / itemFutureDep.
func (q *guardedQueue) partitionReady(s *StructStore) (ready, blocked *guardedQueue) {
	if q == nil || q.count == 0 {
		return nil, nil
	}
	held := make(StateVector, len(q.clients))
	cursor := make(map[ClientID]int, len(q.clients))
	waiting := make(map[ClientID]waiterQueue)
	work := make([]ClientID, 0, len(q.clients))
	for c := range q.clients {
		held[c] = s.NextClock(c)
		work = append(work, c)
	}
	knownClock := func(c ClientID) uint64 {
		if v, ok := held[c]; ok {
			return v
		}
		return s.NextClock(c)
	}
	blocker := func(it *Item) (ClientID, uint64, bool) {
		if it.ID.Clock > knownClock(it.ID.Client) {
			return it.ID.Client, it.ID.Clock, true
		}
		if o := it.Origin; o != nil && o.Clock >= knownClock(o.Client) {
			return o.Client, o.Clock + 1, true
		}
		if o := it.OriginRight; o != nil && o.Clock >= knownClock(o.Client) {
			return o.Client, o.Clock + 1, true
		}
		if p := it.parentID; p != nil && it.Parent == nil && p.Clock >= knownClock(p.Client) {
			return p.Client, p.Clock + 1, true
		}
		return 0, 0, false
	}
	for len(work) > 0 {
		c := work[len(work)-1]
		work = work[:len(work)-1]
		items := q.clients[c]
		i := cursor[c]
		advanced := false
		for i < len(items) {
			it := items[i]
			if dep, need, waits := blocker(it); waits {
				// A struct blocked on its own client cannot be unblocked by
				// advancing another client; register only cross-client waits.
				if dep != c && need > 0 {
					wq := waiting[dep]
					wq.push(waiter{clock: need, client: c})
					waiting[dep] = wq
				}
				break
			}
			if end := it.ID.Clock + it.Content.Len(); end > held[c] {
				held[c] = end
				advanced = true
			}
			i++
		}
		cursor[c] = i
		if advanced {
			wq := waiting[c]
			now := held[c]
			for len(wq) > 0 && wq[0].clock <= now {
				w := wq.pop()
				work = append(work, w.client)
			}
			if len(wq) == 0 {
				delete(waiting, c)
			} else {
				waiting[c] = wq
			}
		}
	}
	var rQ, bQ *guardedQueue
	for c, items := range q.clients {
		n := cursor[c]
		if n > 0 {
			if rQ == nil {
				rQ = &guardedQueue{clients: make(map[ClientID][]*Item)}
			}
			rQ.clients[c] = items[:n]
			rQ.count += n
		}
		if n < len(items) {
			if bQ == nil {
				bQ = &guardedQueue{clients: make(map[ClientID][]*Item)}
			}
			bQ.clients[c] = items[n:]
			bQ.count += len(items) - n
		}
	}
	return rQ, bQ
}

// withoutHeld retires even a guarded encoding whose old dependencies are
// still missing when another update supplied its IDs with different content.
func (q *guardedQueue) withoutHeld(s *StructStore) *guardedQueue {
	next := &guardedQueue{clients: make(map[ClientID][]*Item)}
	for c, items := range q.clients {
		first := sort.Search(len(items), func(i int) bool {
			return items[i].ID.Clock+items[i].Content.Len() > s.NextClock(c)
		})
		if first < len(items) {
			next.clients[c] = items[first:]
			next.count += len(items) - first
		}
	}
	if next.count == 0 {
		return nil
	}
	return next
}

func (q *guardedQueue) find(id ID) *Item {
	items := q.clients[id.Client]
	i := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock+items[i].Content.Len() > id.Clock })
	if i < len(items) && items[i].ID.Clock <= id.Clock {
		return items[i]
	}
	return nil
}

// without drops refused structs and the containment descendants of those
// structs. Origins inherit a parent's identity; they are not themselves
// containment edges, so a valid sibling of a refused child is retained.
func (q *guardedQueue) without(ids []ID, parents map[ID]ID, s *StructStore) (*guardedQueue, []ID) {
	children := make(map[ID][]ID)
	memo := make(map[*Item]*ID)
	for _, items := range q.clients {
		for _, it := range items {
			parent, ok := parents[it.ID]
			if !ok {
				if p := guardedParent(it, q, s, memo); p != nil {
					parent, ok = *p, true
				}
			}
			if ok {
				if p := q.find(parent); p != nil {
					children[p.ID] = append(children[p.ID], it.ID)
				}
			}
		}
	}
	dropped := make(map[ID]bool)
	var queue []ID
	for _, id := range ids {
		if it := q.find(id); it != nil && !dropped[it.ID] {
			dropped[it.ID] = true
			queue = append(queue, it.ID)
		}
	}
	for at := 0; at < len(queue); at++ {
		for _, id := range children[queue[at]] {
			if !dropped[id] {
				dropped[id] = true
				queue = append(queue, id)
			}
		}
	}
	next := &guardedQueue{clients: make(map[ClientID][]*Item)}
	for c, items := range q.clients {
		var kept []*Item
		for _, it := range items {
			if !dropped[it.ID] {
				kept = append(kept, it)
			}
		}
		if len(kept) > 0 {
			next.clients[c] = kept
			next.count += len(kept)
		}
	}
	if next.count == 0 {
		return nil, queue
	}
	next.setWait(s)
	return next, queue
}

func guardedParent(it *Item, q *guardedQueue, s *StructStore, memo map[*Item]*ID) *ID {
	var chain []*Item
	seen := make(map[*Item]bool)
	var parent *ID
	for it != nil && !seen[it] {
		if p, known := memo[it]; known {
			parent = p
			break
		}
		seen[it] = true
		chain = append(chain, it)
		if it.Parent != nil {
			if it.Parent.item != nil {
				id := it.Parent.item.ID
				parent = &id
			}
			break
		}
		if it.parentID != nil {
			parent = it.parentID
			break
		}
		ref := it.Origin
		if ref == nil {
			ref = it.OriginRight
		}
		if ref == nil {
			break
		}
		it = q.find(*ref)
		if it == nil {
			it = s.Find(*ref)
		}
	}
	for _, it := range chain {
		memo[it] = parent
	}
	return parent
}
