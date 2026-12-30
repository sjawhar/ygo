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
	// Message is the message this landing is of, where the apply check asked
	// for messages to land one at a time (HeldMessagesError), and nil in a
	// landing of everything that was ready. Its landings share one, which the
	// library does not read, so what a reader changes there only readers see.
	Message      *GuardedMessage
	parents      map[ID]ID
	source       *guardedQueue
	refusedRoots []ID
	// looped marks a landing that landGuarded made, whose loop makes the next.
	looped bool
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
// It wraps ErrApplyCheck and Cause. A page apply is refused whole. A guarded
// landing of everything that is ready drops these items and their children and
// is checked again with what is left, in the same transaction and for as long as
// the check refuses something. So Items must name all that the check refuses: one
// that names a single item at a time runs once for each of them. A landing of one
// message (GuardedLanding.Message) drops all that is guarded of the message, with
// its children, whatever Items names.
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

// OnGuardedRefused sets the callback for items a guarded landing drops. It is
// called once for each refusal, with that refusal's cause, outside the document
// lock, after the landing's observers and before the next landing. An item can
// be the refused part of a struct, and its ID is then the part's first clock.
// Nil removes the callback. It may call document methods; it must not modify
// items.
func (d *Doc) OnGuardedRefused(fn func(items []ID, cause error)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.onGuardedRefused = fn
}

// SetGuardedRefusalNote sets a callback for the items a guarded landing drops
// that runs before another transaction can start. It is called once for each
// refusal OnGuardedRefused reports, in the same order and with the same items
// and cause, after the landing's commit note and its log row and before the
// document lock is released. A landing that only refuses has neither of those,
// and is reported too. An attempt that drops nothing is not: its check held a
// message, panicked, or failed without refusing items.
//
// view reads the document as Doc.View does, and expires when fn returns. fn must
// not call methods that take the document's lock. items is fn's own copy. A
// panic in fn stops neither its calls for the other refusals nor the landing's
// observers nor OnGuardedRefused. The first is raised after the lock is
// released, unless the transaction raises a panic of its own.
//
// Nil removes the callback. It takes the document's write lock.
func (d *Doc) SetGuardedRefusalNote(fn func(view *ApplyView, items []ID, cause error)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.refusalNote = fn
}

// guardedRefusal is what a landing dropped for one cause.
type guardedRefusal struct {
	items []ID
	cause error
}

// noteRefusals calls the refusal note for each of refusals, and returns the
// first panic of those calls.
func (d *Doc) noteRefusals(refusals []guardedRefusal) (panicked any) {
	if d.refusalNote == nil {
		return nil
	}
	for _, r := range refusals {
		if p := d.noteRefusal(r); p != nil && panicked == nil {
			panicked = p
		}
	}
	return panicked
}

func (d *Doc) noteRefusal(r guardedRefusal) (panicked any) {
	view := newApplyView(d, nil, false)
	defer view.state.expire()
	defer func() {
		panicked = recover()
	}()
	d.refusalNote(view, slices.Clone(r.items), r.cause)
	return nil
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
		next, _, err := d.mergeGuarded(items, nil)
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
	// messages is what an apply check asked to land one at a time, for as long
	// as some of it can (HeldMessagesError).
	messages []*heldMessage
	// order is of messages, where the landings of a list have made it.
	order *messageOrder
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
		q.budget = &pendingUpdate{unread: q}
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

// endOf is the clock after the last of items, which are one client's in order.
func endOf(items []*Item) uint64 {
	if len(items) == 0 {
		return 0
	}
	return clocksIn(items[len(items)-1]).end()
}

// mergeGuarded computes a replacement before publishing anything. Only
// clients whose held runs overlap arrivals need content copies; all other
// structs remain immutable and shared with the journal's saved queue. The
// structs that spans covers together join where they continue one another
// (joinContinuing).
func (d *Doc) mergeGuarded(items []*Item, spans map[ClientID][]ClockRange) (*guardedQueue, []*Item, error) {
	old := d.guarded
	q := &guardedQueue{clients: make(map[ClientID][]*Item)}
	if old != nil {
		q.clients = maps.Clone(old.clients)
		q.count = old.count
		q.force = old.force
		q.messages = old.messages
	}
	arrived := make(map[ClientID][]*Item)
	for _, it := range items {
		if it.ID.Clock+it.Content.Len() > d.store.NextClock(it.ID.Client) {
			arrived[it.ID.Client] = append(arrived[it.ID.Client], it)
		}
	}
	var added []*Item
	recut := false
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
		arrived[c], recut = fresh, recut || overlap
		if len(fresh) == 0 {
			continue
		}
		var combined []*Item
		if end := endOf(held); end > 0 && !slices.ContainsFunc(fresh, func(it *Item) bool { return it.ID.Clock < end }) {
			// A keystroke behind a long queue does not read it.
			combined = slices.Concat(held, dedupClientStructs(slices.Clone(fresh)))
		} else {
			combined = make([]*Item, 0, len(held)+len(fresh))
			for _, it := range held {
				if overlap {
					copy := *it
					copy.Content = it.Content.Copy()
					combined = append(combined, &copy)
				} else {
					combined = append(combined, it)
				}
			}
			combined = dedupClientStructs(append(combined, fresh...))
		}
		q.count += len(combined) - len(held)
		q.clients[c] = combined
		added = append(added, fresh...)
	}
	for c, clocks := range spans {
		if run, joined := joinContinuing(q.clients[c], clocks); len(joined) > 0 {
			q.count += len(run) - len(q.clients[c])
			q.clients[c] = run
			added = append(added, joined...)
			recut = true
		}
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
	if q.force || recut || old == nil || old.wait == nil {
		q.setWait(d.store)
		return q, added, nil
	}
	// Nothing that old waits for has arrived, so its structs wait for it still.
	q.wait = maps.Clone(old.wait)
	for c, fresh := range arrived {
		q.addWaits(d.store, c, fresh)
	}
	return q, added, nil
}

func (q *guardedQueue) setWait(s *StructStore) {
	q.wait = make(StateVector)
	for c, items := range q.clients {
		q.addWaits(s, c, items)
	}
}

// addWaits adds to q.wait what items, which are client's, wait for.
func (q *guardedQueue) addWaits(s *StructStore, client ClientID, items []*Item) {
	q.wait[client] = s.NextClock(client) // also notice an ID supplied by another update
	for _, it := range items {
		if c, at, missing := itemFutureDep(it, s); missing {
			mergePendingMissing(q.wait, c, at)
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
	next, added, err := d.mergeGuarded(items, txn.frame.joined())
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
// landReady rechecks under the lock and never overtakes its observers. origin
// is that of the transaction whose observers ended.
func (d *Doc) afterGuardedObservers(origin any) {
	d.mu.Lock()
	d.guardedObservers--
	due := d.guardedObservers == 0 && d.guarded.ready(d.store)
	d.mu.Unlock()
	if landing, ok := origin.(*GuardedLanding); ok && landing != nil && landing.looped {
		return
	}
	if due {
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
	txn.boundedApply = nil
	if landed.scanFrom > 0 {
		// The scans of the attempts taken back before the landing are not
		// charged to it, nor to its drain.
		txn.boundedApply = &boundedApplyState{scanFrom: landed.scanFrom}
	}
	txn.apply = applyOptions{guardedDrain: true}
	_ = applyV1Txn(txn, []byte{0, 0})
	drained := txn.boundedApply
	txn.boundedApply, txn.apply, txn.refused = landed, options, false
	if drained != nil {
		landed.keepDrain(drained)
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
	}
	if drained.checkPanic != nil {
		landed.checkPanic = drained.checkPanic
	}
}

// landGuarded makes one landing after another until none is due. It is a loop
// because a landing made inside the last one's observer phase would keep the
// transactions of a whole list of messages alive at once.
func (d *Doc) landGuarded() {
	ended := false
	defer func() {
		if !ended {
			// A check or an observer panicked. What is left still lands
			// before the panic goes on.
			d.landGuarded()
		}
	}()
	for d.landingDue() {
		d.landReady()
	}
	ended = true
}

func (d *Doc) landingDue() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.guardedObservers == 0 && d.guarded.ready(d.store)
}

// landReady makes one landing: one transaction that tries what is ready until
// something passes its check or nothing is left to try. An attempt that does not
// pass is taken back whole, so the commit is of the one that did.
func (d *Doc) landReady() {
	var refusals []guardedRefusal
	var notify func([]ID, error)
	defer func() {
		if notify != nil {
			callAll(refusals, func(r guardedRefusal) { notify(r.items, r.cause) })
		}
	}()
	origin := &GuardedLanding{looped: true}
	d.Transact(func(txn *Transaction) {
		if d.guardedObservers != 1 || !d.guarded.ready(d.store) {
			return
		}
		txn.Local = false
		notify = d.onGuardedRefused
		// Only guarded structs belong to the landing's apply and its check.
		// The ordinary pending queue drains after it, as an apply of its own
		// in this transaction (drainAfterLanding).
		txn.apply.noPendingRetry = true
		q := d.guarded
		if !q.order.current(d.store) {
			q = d.guarded.withoutHeld(d.store)
			if q == nil || q.count < d.guarded.count {
				d.guardedProgress++
			}
		}
		if q != nil {
			q.force, q.wait = false, nil
		}
		refused := false
		// Each round lands, or takes from q, from its unnamed structs or from
		// the messages still to be offered, so the rounds end.
		for {
			order := q.orderOf(d.store)
			if q != nil {
				q.order = order
			}
			message, ready := q.nextLanding(order, d.store)
			if ready == nil {
				break
			}
			pieces := q
			if order != nil {
				pieces = order.pieces
			}
			giveBack := q.take(ready, pieces)
			d.guarded = q
			if q.count == 0 {
				d.guarded = nil
			}
			txn.boundedApply, txn.refused = &boundedApplyState{scanFrom: txn.scanned}, false
			origin.Message = message.forOrigin()
			origin.parents, origin.source, origin.refusedRoots = make(map[ID]ID), ready, nil
			err := applyV1Txn(txn, ready.update())
			origin.source = nil
			if err == nil {
				origin.parents = nil
				// A struct the apply did not store is not offered again until
				// a clock it waits for arrives, or it would be for ever.
				landed := ready.landed(d.store)
				if landed {
					giveBack()
					q.dropHeld(ready, d.store)
					d.guarded = q
					if q.count == 0 {
						d.guarded = nil
					}
					if order != nil {
						order.landed(message, ready, d.store)
					}
					d.guardedProgress++
				} else {
					q.order = nil
				}
				// What is left waits from here, before the drain: a struct the
				// drain integrates can complete another group, which then
				// lands after this commit's observers. A drain of deletions
				// alone moves no clock, and a list that goes on waits for none.
				waits := !landed || d.store.retryable()
				if d.guarded != nil {
					d.guarded.force = false
					if waits {
						d.guarded.setWait(d.store)
					}
				}
				if d.ordinaryPendingReady() {
					drainAfterLanding(txn)
				}
				if landed {
					d.guarded.offerHeldAgain()
					d.guarded.continueList(d.store)
				}
				if d.guarded != nil && !waits && !d.guarded.force {
					d.guarded.setWait(d.store)
				}
				return
			}
			giveBack()
			if order != nil {
				order.appended = d.store.appended
			}
			if checkPanicOf(txn) != nil {
				// The commit raises it, so the next message is another
				// transaction's.
				if message != nil {
					message.failed = true
				} else {
					q.messages, q.order = nil, nil
				}
				q.setWait(d.store)
				q.continueList(d.store)
				d.guarded = q
				return
			}
			contained := func() *containment {
				if order != nil {
					return order.containment(d.store)
				}
				return newContainment(pieces, d.store)
			}
			if dropped := pieces.refused(err, origin, message, contained); len(dropped) > 0 {
				ids := make([]ID, 0, len(dropped))
				for _, it := range dropped {
					ids = append(ids, ID{Client: it.ID.Client, Clock: max(it.ID.Clock, d.store.NextClock(it.ID.Client))})
				}
				refusals = append(refusals, guardedRefusal{ids, err})
				txn.beginExtras().guardedRefusals = refusals
				refused = true
				d.guardedProgress++
				q.cutOut(dropped, d.store)
				if order != nil {
					order.dropped(dropped, d.store)
				}
				q.offerHeldAgain()
				if q.count == 0 {
					q = nil
				}
				continue
			}
			var hold *HeldMessagesError
			held := errors.As(err, &hold) && hold != nil
			if message != nil {
				if held {
					order.hold(message)
				} else {
					message.failed = true
				}
				continue
			}
			if !held || !q.claim(hold.Messages, ready) {
				break
			}
			q.order = nil
		}
		d.guarded = q
		if q != nil {
			q.messages, q.order = nil, nil
			q.setWait(d.store)
		}
		origin.Message = nil
		if refused {
			// The attempts were taken back, but the refusals stand, and this
			// transaction's observers are told of them.
			txn.boundedApply, txn.refused = nil, false
		}
	}, origin)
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
	waiting := make(map[ClientID]waiterQueue[ClientID])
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
	for len(work) > 0 {
		c := work[len(work)-1]
		work = work[:len(work)-1]
		items := q.clients[c]
		i := cursor[c]
		advanced := false
		for i < len(items) {
			it := items[i]
			if dep, need, waits := unmetDep(it, knownClock); waits {
				// A struct blocked on its own client cannot be unblocked by
				// advancing another client; register only cross-client waits.
				if dep != c && need > 0 {
					wq := waiting[dep]
					wq.push(waiter[ClientID]{clock: need, of: c})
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
				work = append(work, w.of)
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

// unmetDep is the first clock that it needs and that next, the next clock of
// each client, does not reach yet: its own client's, its origins' or its
// parent's.
func unmetDep(it *Item, next func(ClientID) uint64) (client ClientID, clock uint64, unmet bool) {
	if it.ID.Clock > next(it.ID.Client) {
		return it.ID.Client, it.ID.Clock, true
	}
	if o := it.Origin; o != nil && o.Clock >= next(o.Client) {
		return o.Client, o.Clock + 1, true
	}
	if o := it.OriginRight; o != nil && o.Clock >= next(o.Client) {
		return o.Client, o.Clock + 1, true
	}
	if p := it.parentID; p != nil && it.Parent == nil && p.Clock >= next(p.Client) {
		return p.Client, p.Clock + 1, true
	}
	return 0, 0, false
}

// withoutHeld retires even a guarded encoding whose old dependencies are
// still missing when another update supplied its IDs with different content.
func (q *guardedQueue) withoutHeld(s *StructStore) *guardedQueue {
	if q == nil {
		return nil
	}
	next := &guardedQueue{clients: make(map[ClientID][]*Item), messages: q.messages}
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

// cutOut takes parts, whole structs of q or of its pieces (messageOrder), out
// of q. A struct that only some of parts are of is cut, and the rest of it kept
// but for what s holds.
func (q *guardedQueue) cutOut(parts []*Item, s *StructStore) {
	edges := make(map[ClientID][]uint64)
	gone := make(map[ID]bool, len(parts))
	for _, it := range parts {
		edges[it.ID.Client] = append(edges[it.ID.Client], it.ID.Clock, it.ID.Clock+it.Content.Len())
		gone[it.ID] = true
	}
	for client, at := range edges {
		slices.Sort(at)
		items := q.clients[client]
		from := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock+items[i].Content.Len() > at[0] })
		to := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock >= at[len(at)-1] })
		next := s.NextClock(client)
		kept := slices.DeleteFunc(cutItems(items[from:to], at), func(it *Item) bool {
			return gone[it.ID] || it.ID.Clock+it.Content.Len() <= next
		})
		if from == 0 && len(kept) == 0 {
			q.set(client, items[to:])
		} else {
			q.set(client, slices.Concat(items[:from], kept, items[to:]))
		}
	}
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
