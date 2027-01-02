package crdt

import (
	"fmt"
	"maps"
	"slices"
	"sort"
)

// A document with a scan bound (WithMaxIntegrateScan, SetMaxIntegrateScan) or
// a scan budget (WithIntegrateScanBudget, SetIntegrateScanBudget) is bounded:
// it applies a remote update whole or not at all. Integration is not a pure
// function of the update: each item is placed by a scan of the list as the
// items before it in the same update left it, so whether an update's scans
// pass the bound is known only by integrating it. An update refused partway -
// by the bound, or for any other reason its apply returns an error - is
// therefore integrated as far as it got and then taken out again
// (applyJournal.rollBack) before the transaction commits, so the document is
// left as it was and the transaction fires no observer
// (boundedApplyState.rolledBack):
// nothing the update carried is persisted, relayed or seen by anyone. The
// apply returns its error as a RefusedUpdateError, which carries what the
// apply's scans passed, since no observer reports it (endRemoteApply).
//
// The pending queue is not the update's. Items an earlier update parked behind
// a gap in its clocks integrate in the apply of the update that fills the gap
// (drainPending), and were a failed drain to refuse that update, an earlier
// sender could make every later update that fills its gap be refused. So the
// drain is a phase that fails on its own: a drain that fails is taken back to
// where it began (applyPoint) and the queue is parked again as the drain found
// it (drainParked), while the update that filled the gap stands. Under a bound
// the drain has an allowance of its own, the bound again (the scan count starts
// again from the drain); under a budget it draws on what the apply's allowance
// has left, so one apply's scans, drain included, never pass what the budget
// gave it. The scans of a drain taken back stay counted
// (Transaction.IntegrateScanned): the work was done. A drain whose result the
// document's apply check refuses (WithApplyCheck) is taken back the same way.
//
// What a rollback has to undo is what integrating and deleting change:
//   - every struct added since the point it rolls back to, which is every
//     struct at or past the point's state vector, unlinked from its parent's
//     list, with the parent's length, and dropped from the store;
//   - the previous value of each map key a new item took (applyPoint.mapPrev);
//   - every item deleted since the point, which the transaction's delete set
//     lists beyond the point's copy of it;
//   - root types named since the point;
//   - the transaction's record of what changed;
//   - for the whole apply, the pending queue, pending deletes and pending moves
//     as they stood, and which move holds each target (movedBefore; a drain
//     taken back keeps its own record, drainMoved). The
//     parked items, the clocks the queue waits on (its missing map) and the
//     pending deletes are kept by reference, not copied, so an apply costs
//     nothing in proportion to what earlier updates parked. The apply only
//     appends to the parked items' slice, past the length the journal keeps,
//     or replaces it with a slice of its own (drainPending); it writes the
//     missing map only to park an item (resolveWithinUpdatePending), and its
//     first such write copies the map (parkedMissing); and it writes into the
//     pending deletes only to merge a delete range it parks (parkDeletes) or
//     to take the ranges a retry applies (retryPendingDs), and each such
//     write goes to a copy of their map and of the ranges of the clients it
//     names (ownPendingDs). The count of parked ranges and the clients
//     moved since the last retry, which the store keeps with them, are kept
//     as values (parkedDeletesAt). A park also adds to the queue's cover of
//     clocks (pendingUpdate.addCover), in place, so a rollback drops the
//     cover and the next park that asks for it builds it from the items
//     kept. The parked items themselves are not touched before the drain,
//     the apply's last step, so the whole apply's rollback needs no record of
//     their fields; a drain taken back gives back what it changed of them
//     (drainParked).
//
// Splits of items the document already held stay: a split leaves the same
// content, and the transaction's commit merges each split back
// (tryMergeWithLefts) once the items between the halves are gone. The one
// split that does not leave the same content cuts a supplementary character in
// two, and is undone here (bisectedText.takeBack). A remote update that would
// integrate a subdocument or a move is refused before anything is integrated,
// since registering either reaches outside the document's lists
// (refuseOnBoundedDoc). A drain can still land one that an unbounded apply
// parked, and a drain taken back gives back what it changed outside the lists,
// as of the drain's start (drainParked).

// applyJournal is what one remote apply on a bounded document records so it
// can leave the document as it found it.
type applyJournal struct {
	speculation *speculativeJournal
	start       applyPoint
	pending     *pendingUpdate
	guarded     *guardedQueue
	// inserted is apart from the journal, since the commit note reads it once
	// the journal is gone.
	inserted     *insertLog
	pendingItems []*Item
	// pendingDead and pendingBytes are pending's count of emptied slots and
	// of content bytes as the apply found it.
	pendingDead, pendingBytes int
	// pendingItemsOwn is whether pendingItems is the journal's own copy of
	// the queue's slots, made before a park's merge first emptied or moved
	// them in place (keepQueueFor).
	pendingItemsOwn bool
	// queuedAs is each queued struct a park's merge cut or grew in place, as
	// the apply found it, its content copied (keepQueueFor).
	queuedAs map[*Item]Item
	missing  StateVector
	// missingCopied is whether pending's missing map is the apply's own copy
	// (parkedMissing).
	missingCopied bool
	// The queue's tail record (pendingUpdate.noteTail) as the apply found it.
	pendingTailClient ClientID
	pendingTail       uint64
	pendingTailValid  bool
	pendingReady      bool
	pendingDs         parkedDeletesAt
	pendingMoves      pendingMovesAt
	// drain is the point the drain began at, once it has; at is the point a
	// map key's previous value is recorded on.
	drain *applyPoint
	at    *applyPoint
	// parkedAs is each parked item the drain changed in place, as the drain
	// found it, for a drain taken back (keepParked).
	parkedAs map[*Item]Item
	// drainOwnAllowance is whether the drain's scans have an allowance of
	// their own (a bound) rather than drawing on the apply's (a budget).
	drainOwnAllowance bool
	// integrating is the item integrate has linked into its parent's list and
	// not yet appended to the store, for a failure between the two.
	integrating *Item
	// tally is what the apply decoded and added, and the allowance it may do
	// so within (WithApplyBudget, WithAllowedRoots). It lives in the journal
	// because an apply that keeps one is exactly an apply that can be
	// refused; the document points at it for the decode (Doc.applying).
	tally applyTally
	// check is the document's apply check (WithApplyCheck), read once as the
	// apply begins, so an apply runs a check only beside the journal that can
	// take back what the check refuses.
	check func(origin any, view *ApplyView) error
	// waitingCheck is the check of SetWaitingCheck, read as check is.
	waitingCheck func(origin any, view *ApplyView) error
	// touched is the clients the apply added or parked a struct for, its drain
	// included, kept only beside a check (touch), so whether the update changed
	// the document is asked of their clocks alone (checkApply, before the drain),
	// and a frame's relay is read from their structs alone (touchedClients);
	// touchedBuf holds a keystroke's few without an allocation.
	touched    []ClientID
	touchedBuf [4]ClientID
}

// applyPoint is a point of an apply a rollback can return the document to.
type applyPoint struct {
	sv       StateVector
	deleted  DeleteSet
	changed  map[*abstractType]changedType
	newItems int
	inserted insertPoint
	bisected int
	cut      int
	recorded factsPoint
	steps    int
	roots    map[string]struct{}
	mapPrev  map[mapSlot]*Item
	// fmtPrev is the formatting flags of each type the apply changed them
	// on, as they were at this point (tookFormatting).
	fmtPrev map[*abstractType]fmtFlags
}

// mapSlot names one key of one map-like type.
type mapSlot struct {
	parent *abstractType
	key    string
}

// fmtFlags is what integrating or deleting a ContentFormat changes on the
// type it hangs under: the two flags that move a text off the plain path and
// the counter the format cache reads (abstractType).
type fmtFlags struct {
	has   bool
	clean bool
	gen   uint64
}

// pointNow is txn's apply as it stands, with the store's state vector sv.
func pointNow(txn *Transaction, sv StateVector) applyPoint {
	point := applyPoint{
		sv:       sv,
		deleted:  copyDeleteSet(txn.deleteSet),
		changed:  make(map[*abstractType]changedType, len(txn.changed)),
		newItems: len(txn.newItems),
		recorded: txn.facts().point(),
		roots:    make(map[string]struct{}, len(txn.doc.share)),
	}
	if x := txn.extras; x != nil {
		point.bisected, point.cut, point.steps = len(x.bisected.order), len(x.cut), len(x.deleteSteps)
	}
	for t, c := range txn.changed {
		if c.keys != nil && c.keys != &childOnlyChangedKeys {
			keys := *c.keys
			keys.spill = maps.Clone(keys.spill)
			c.keys = &keys
		}
		point.changed[t] = c
	}
	for name := range txn.doc.share {
		point.roots[name] = struct{}{}
	}
	return point
}

// newApplyJournal keeps the current store and queue state for rollback. The
// parked items, their missing map, and the pending deletes are kept by
// reference (see the top of this file).
func newApplyJournal(txn *Transaction, before StateVector) *applyJournal {
	s := txn.doc.store
	j := &applyJournal{
		start:             pointNow(txn, before),
		guarded:           txn.doc.guarded,
		drainOwnAllowance: txn.doc.integrateScanBudget == nil,
		tally:             applyTally{budget: noApplyBudget},
		inserted:          &insertLog{},
	}
	j.at = &j.start
	if s.pending != nil {
		j.pending = s.pending
		j.pendingItems = s.pending.items
		j.pendingDead, j.pendingBytes = s.pending.dead, s.pending.bytes
		j.missing = s.pending.missing
		j.pendingReady = s.pending.ready
		j.pendingTail, j.pendingTailValid = s.pending.tail, s.pending.tailValid
		j.pendingTailClient = s.pending.tailClient
	}
	j.pendingDs = parkedDeletesOf(s)
	j.pendingMoves = pendingMovesOf(s)
	return j
}

// beginRemoteApply sets up rollback and the budgets for a bounded apply.
// Speculation already has a journal, including on an unbounded document.
func beginRemoteApply(txn *Transaction, before StateVector) {
	d := txn.doc
	if !d.scanBounded() {
		if txn.apply.guardedDrain {
			// The scan allowance drainAfterLanding hands on is a judged
			// drain's. With any apply state, endRemoteApply would end the
			// count below before drainAfterLanding reads it.
			txn.boundedApply = nil
		}
		// An unjudged landing drain has no rollback journal or report of
		// its own, but its commit still reports the state bytes it gains.
		// Parked-out content first enters encoded state at this drain.
		if txn.apply.guardedDrain && d.applyReport != nil && d.store.parkedOutOfState {
			d.applying = &applyTally{budget: noApplyBudget, stateOn: true, stateClients: -1, parkedOut: true, fresh: true}
		}
		return
	}
	j := txn.applyJournal()
	if j == nil {
		j = newApplyJournal(txn, before)
	}
	// Speculation never reports: keep its budget and apply check, but do not
	// update the queue's encoded-state accounting.
	if d.applyReport != nil && j.speculation == nil {
		// The report's StateBytes is counted where the apply makes each
		// change (state_bytes.go); the queue's size as the apply finds it
		// bounds what the counts it does not keep can be. A queue out of the
		// state bounds nothing.
		j.tally.stateOn, j.tally.stateClients = true, -1
		j.tally.parkedOut = d.store.parkedOutOfState
		if !j.tally.parkedOut {
			j.tally.held = d.store.pending.heldStructs()
		}
		j.tally.fresh = j.tally.held == 0
	}
	state := txn.beginBoundedApply()
	state.journal = j
	// The document points at the journal's tally for the whole apply: the
	// decoders count against it through the document, since they are shared
	// with the merge and snapshot decoders, which have no apply
	// (applyTally). endRemoteApply takes the pointer back.
	d.applying = &j.tally
	// The callbacks run after the journal, so its rollback refuses an apply
	// whose callback panics, and their answers are read once, here, for the
	// whole apply.
	state.scanLimit = d.applyScanLimit(txn.Origin)
	if d.applyBudget != nil {
		j.tally.budget = d.callApplyBudget(txn.Origin)
	}
	if d.allowedRoots != nil {
		j.tally.roots = slices.Clone(d.callAllowedRoots(txn.Origin)) // a struct that parks keeps them
		// The names the document holds are resolved to their types once,
		// here, so each item the apply integrates or deletes is checked by
		// walking up to its root and looking it up (checkItemRoot). A name
		// the document does not hold yet stays allowed by name: the apply
		// may be what creates it (decodeItem's refuseRootOnBoundedDoc).
		if len(j.tally.roots) > 0 {
			j.tally.allowedTypes = make(map[*abstractType]bool, len(j.tally.roots))
			for _, name := range j.tally.roots {
				if shared, held := d.share[name]; held {
					j.tally.allowedTypes[shared.baseType()] = true
				}
			}
		}
	}
	if d.refusedContent != nil {
		j.tally.refusedContent = d.callRefusedContent(txn.Origin)
	}
	j.check, j.waitingCheck = d.applyCheck, d.waitingCheck
	txn.frame.bound(state, j)
}

// pendingMovesAt is the store's pending moves as a point of an apply found
// them: each client's heap copied, since resolvePendingMoves pops it in place,
// with the counts the store keeps of them.
type pendingMovesAt struct {
	moves                  map[ClientID]pendingMoveHeap
	count, deleted, mapCap int
}

func pendingMovesOf(s *StructStore) pendingMovesAt {
	p := pendingMovesAt{count: s.pendingMoveCount, deleted: s.deletedPendingMoves, mapCap: s.pendingMoveMapCap}
	if s.pendingMoves != nil {
		p.moves = make(map[ClientID]pendingMoveHeap, len(s.pendingMoves))
		for c, h := range s.pendingMoves {
			p.moves[c] = append(pendingMoveHeap(nil), h...)
		}
	}
	return p
}

// restore puts the store's pending moves back as p found them.
func (p pendingMovesAt) restore(s *StructStore) {
	s.pendingMoves, s.pendingMoveCount, s.deletedPendingMoves, s.pendingMoveMapCap = p.moves, p.count, p.deleted, p.mapCap
}

// parkedMissing is the pending queue's missing map, for a write that parks an
// item. On a document with a scan bound the journal shares the map the apply
// found, so the apply's first write goes to a copy of it.
func parkedMissing(txn *Transaction) StateVector {
	p := txn.doc.store.pending
	if j := txn.applyJournal(); j != nil && p == j.pending && !j.missingCopied {
		p.missing = maps.Clone(p.missing)
		j.missingCopied = true
	}
	return p.missing
}

// parkedDeletesAt is the store's pending deletes as a point of an apply found
// them: the set, kept by reference (see the top of this file), the count of
// its ranges (StructStore.pendingDsRanges), the most clients its map has held
// (StructStore.pendingDsClientsPeak), which a retry since may have reset with
// a smaller map, and the clients Append gave a struct since the last retry
// (StructStore.pendingDsMoved), copied, since Append writes that set in
// place.
type parkedDeletesAt struct {
	ds           DeleteSet
	ranges, peak int
	moved        map[ClientID]struct{}
}

func parkedDeletesOf(s *StructStore) parkedDeletesAt {
	return parkedDeletesAt{ds: s.pendingDs, ranges: s.pendingDsRanges, peak: s.pendingDsClientsPeak, moved: maps.Clone(s.pendingDsMoved)}
}

// restore puts the store's pending deletes back as p found them.
func (p parkedDeletesAt) restore(s *StructStore) {
	s.pendingDs, s.pendingDsRanges, s.pendingDsClientsPeak, s.pendingDsMoved = p.ds, p.ranges, p.peak, p.moved
}

// ownPendingDs gives the store's pending deletes a map of their own, and
// copies of the ranges of the clients in names, before a write into them
// during txn's apply on a bounded document: the journal, and the drain, keep
// the set they found by reference, and a merge (parkDeletes) appends to a
// client's ranges and sorts them in place, and a retry takes a client's
// ranges out of the map (StructStore.takeReadyDeletes). It does nothing when
// txn keeps no journal.
func ownPendingDs(txn *Transaction, names map[ClientID][]DeleteRange) {
	if txn.applyJournal() == nil {
		return
	}
	s := txn.doc.store
	shared := s.pendingDs
	s.pendingDs = DeleteSet{clients: maps.Clone(shared.clients)}
	if s.pendingDs.clients == nil {
		s.pendingDs.clients = make(map[ClientID][]DeleteRange)
	}
	if shared.order != nil {
		s.pendingDs.order = append([]ClientID{}, shared.order...)
	}
	for c := range names {
		if ranges, ok := shared.clients[c]; ok {
			s.pendingDs.clients[c] = append([]DeleteRange(nil), ranges...)
		}
	}
}

// parkDeletes merges ds, delete ranges whose targets the store does not hold
// yet, into the store's pending deletes (StructStore.parkDeletes, which keeps
// their count), on a bounded document into a set of its own (ownPendingDs).
// One step can fail after this merge and roll the whole apply back: the
// document's apply check of what the update left (checkApply), the last step
// before drainParked, which takes back on its own what it does. The copy is
// what lets that rollback give the pending deletes back as the apply found
// them.
func parkDeletes(txn *Transaction, ds DeleteSet) {
	ownPendingDs(txn, ds.clients)
	txn.doc.store.parkDeletes(ds)
	if t := txn.doc.tally(); t != nil && t.stateOn {
		// The clients whose pending deletes the delete set's growth reads
		// (deleteSetGrowth), so it never walks the whole of them.
		for c := range ds.clients {
			t.parkedDeletes = append(t.parkedDeletes, c)
		}
	}
}

// refuseRemoteApply is the error of a remote apply that failed with err
// before it changed anything: an update it could not read at its header or at
// a later group it scans first, or one the pending cap refused. Its
// transaction is refused (Transaction.refused), so its commit encodes, logs
// and fires nothing (buildPhase2), on any document. On a bounded document err
// is returned as a RefusedUpdateError, as for an apply the journal took back,
// with no scans to report.
func refuseRemoteApply(txn *Transaction, err error) error {
	if err == nil || !txn.doc.scanBounded() {
		return err
	}
	return &RefusedUpdateError{Err: err}
}

// endRemoteApply ends txn's journal and returns the apply's error err. When a
// bounded document's apply failed it rolls the whole apply back and returns
// err as a RefusedUpdateError carrying what the apply's scans passed and what
// it decoded and added, which no observer reports for a rolled-back
// transaction (buildPhase2). When it succeeded it keeps the same counts for
// the report the commit makes (noteApplyReport), and returns the error of a
// drain the document's apply check refused (checkDrain), which was taken back
// while the update stands, or nil.
//
// It raises no refusal of its own. The struct and byte budget is read where
// the apply's struct phase ends (refuseOverBudget), before the delete set
// and before the drain, because a rollback after either cannot give back
// what that step changed.
func endRemoteApply(txn *Transaction, err error) error {
	state := txn.boundedApply
	if state == nil {
		return err
	}
	j := state.journal
	if j == nil || j.speculation == nil {
		state.journal = nil
	}
	// The apply's counting ends here, before the commit that follows it
	// merges the split halves and before the next transaction begins.
	txn.doc.applying = nil
	if j == nil {
		return err
	}
	if err == nil {
		if j.speculation == nil {
			noteApplyReport(txn, j)
			// The apply will commit: its owner's callback runs once the commit
			// has released the lock, before the observers (runIntegrated).
			state.integrated = j.tally.budget.Integrated
			if state.drainTakenBack {
				// The update stands; a drain taken back on a document that
				// discards refused drains discarded what its fill released
				// (discardReleased), and the apply says what.
				return &DrainDiscardedError{
					Structs: state.discardedStructs,
					Ranges:  state.discardedRanges,
					Scanned: state.drainScanned,
					Senders: state.discardedSenders,
					Cause:   state.drainRefused,
				}
			}
		}
		// The update stands; a drain the apply check refused was taken back
		// (checkDrain), and that is the apply's error.
		return state.drainRefused
	}
	state.heldMessages = j.tally.budget.HeldMessages
	if j.speculation == nil {
		j.rollBack(txn)
	} else if !txn.doc.scanBounded() {
		return err
	}
	return &RefusedUpdateError{
		Err:     err,
		Scanned: txn.scanned,
		Decoded: j.tally.decoded,
		Structs: j.tally.structs,
		Bytes:   j.tally.bytes,
		Split:   j.tally.split,
		Root:    j.tally.root,
	}
}

// runIntegrated calls the ApplyBudget.Integrated callback of txn's remote
// apply, kept when the apply reached its end with no error (endRemoteApply),
// and returns what it panicked with. The commit calls it after releasing the
// document lock and before the observers; an apply refused or rolled back
// kept none, so it calls nothing for one.
func runIntegrated(txn *Transaction) (panicked any) {
	state := txn.boundedApply
	if state == nil || state.integrated == nil {
		return nil
	}
	fn := state.integrated
	state.integrated = nil
	defer func() { panicked = recover() }()
	fn()
	return nil
}

// noteApplyReport keeps what txn's apply decoded and added for the report
// the commit makes, where the apply has reached its end with no error and so
// will commit. The counts are the ones a refused apply answers with
// (RefusedUpdateError), so the two routes report one tally.
//
// The report itself is made later, by reportApply at the end of the
// transaction: the totals it carries are of the document the commit leaves,
// and the merges that decide them have not run yet. StateBytes is begun
// here, with what the apply added to the store, the pending queue and the
// delete set, whose deletions are all made by now; the commit takes off it
// what its merges and its collection remove (stateDue).
func noteApplyReport(txn *Transaction, j *applyJournal) {
	if txn.doc.applyReport == nil {
		return
	}
	state := txn.boundedApply
	state.report = ApplyReport{
		Integrated: j.tally.structs,
		Bytes:      j.tally.bytes,
		Split:      j.tally.split,
		Decoded:    j.tally.decoded,
		StateBytes: j.tally.state + deleteSetGrowth(txn, j),
	}
	state.reportDue = true
}

// reportApplyRecovered is reportApply with a panicking callback kept rather than
// raised, so the caller can re-raise it where a panic costs the document
// nothing (transactInternal's deferred commit).
func reportApplyRecovered(txn *Transaction) (panicked any) {
	defer func() { panicked = recover() }()
	reportApply(txn)
	return nil
}

// reportApply makes the report of txn's remote apply (WithApplyReport),
// called at the end of the transaction the apply ran in, under the document
// lock and after the commit's merges (transactInternal). It does nothing for
// a transaction that ran no apply, for an apply the document refused or
// rolled back, which noteApplyReport never marked, and for a document with
// no report callback.
//
// The struct total is three counters read here and nowhere else: the
// structs the store holds, those the pending queue holds for gaps their
// senders have still to fill, which the store's count leaves out, and those
// the guarded queue holds (SetGuardedParking). The deltas are the apply's
// own, as the budget counted them, StateBytes with what the commit's merges
// and collection took off it; no guarded struct is in the encoded state, so
// none adds to StateBytes before a landing integrates it.
func reportApply(txn *Transaction) {
	state := txn.boundedApply
	if state == nil || !state.reportDue {
		return
	}
	state.reportDue = false
	d := txn.doc
	report := state.report
	report.Structs = d.store.Count() + d.store.pending.heldStructs() + d.guardedCount()
	d.applyReport(txn.Origin, report)
}

// drainParked runs drain, the apply's drain of the pending queue and pending
// deletes. On a bounded document it is a phase that can fail on its own: under
// a bound it has an allowance of its own of the bound's size, and under a
// budget it draws on what the apply's allowance has left. One that fails, or
// whose result the document's apply check refuses (checkDrain), is taken back
// to where it began, the pending queue, pending deletes and pending moves are
// put back as it found them (the queue's clocks raised, parkAgain), and the
// apply goes on as if the drain had not run; the scans it did stay counted.
//
// The queue is put back rather than dropped: a parked item is an edit whose
// sender was told it was delivered and which the store's state vector does not
// show, so a dropped one would come back only when its sender next connects,
// and taking the drain back already keeps the drain's scans from refusing the
// update. The drain writes into neither the queue it found nor that queue's
// slice and map (drainPending replaces the queue), and its retry of the
// pending deletes writes into a copy of them (ownPendingDs), so they are kept
// by reference, with their count and moved clients (parkedDeletesAt);
// it resolves pending moves in place, so those are copied. It does change the
// parked items it integrates, and the take-back gives each back what it
// changed: rollBackTo unlinks it and undoes the drain's deletion of it, a
// parked item the drain integrated, trimmed or split gets back the fields the
// drain found it with (keepParked), and parkAgain clears the neighbours and
// the move the drain gave it. On a document that discards refused drains
// (SetDiscardRefusedDrain) the take-back parks the queue again without what
// the fill released, and drops the pending deletes below the clocks that
// reaches (discardReleased).
//
// A drain can land what an unbounded apply parked, a move or a subdocument
// that no bounded apply takes from its own update (refuseOnBoundedDoc), and
// the take-back gives back what landing either changed outside the lists. A
// target the drain's moves won is held again by the move that held it as the
// drain began (drainMoved), which is not always the one that held it as the
// transaction began: what the transaction did before the drain stands. The
// transaction's records of the subdocuments added, removed and loaded go back
// to the drain's start (drainSubdocs), so its commit registers, evicts and
// reports none the drain touched, and a parked holder's subdocument, which
// keepParked keeps, is attached to nothing again (Doc.unlinkSubdoc), so the
// drain that lands it later attaches the same document once. Both run before
// the queue is parked again or discarded, so a discarded move holds no target
// and a discarded holder's subdocument is neither registered nor attached.
func drainParked(txn *Transaction, drain func()) {
	j := txn.applyJournal()
	if j == nil {
		drain()
		return
	}
	s := txn.doc.store
	point := pointNow(txn, s.StateVector())
	point.inserted = j.inserted.point()
	pending, pendingDs, pendingMoves := s.pending, parkedDeletesOf(s), pendingMovesOf(s)
	moved, subdocs := movedAt(txn), subdocsAt(txn)
	// A drain lands only what the queue and the pending deletes hold, so one
	// that finds both empty has nothing for the apply check to judge.
	queued := pending.heldStructs() > 0 || len(s.pendingDs.clients) > 0
	// The structs a drain takes out of the queue are listed in the park
	// record (#340's transactionParked.left, and gone); a drain taken back
	// parks them again, so the lists go back to their lengths as the drain
	// began.
	leftLen, goneLen := 0, 0
	if s.parked != nil {
		leftLen, goneLen = len(s.parked.left), len(s.parked.gone)
	}
	j.drain, j.at = &point, &point
	// What the report counts of the encoded state reads the queue the drain
	// takes apart, and goes back with the drain (applyTally.takeBackDrain).
	counted := j.tally.beginDrain(pending)
	if j.drainOwnAllowance {
		txn.boundedApply.scanFrom = txn.scanned
	}
	scannedBefore := txn.scanned
	defer func() {
		r := recover()
		j.at = &j.start
		defer j.tally.endDrain()
		if j.speculation != nil && (r == nil || !txn.doc.scanBounded()) {
			// The final rollback needs the drain's changes when it
			// succeeds, or when an unbounded apply reports its panic.
			j.keepDrainChanges(&point)
			if r != nil {
				panic(r)
			}
			return
		}
		if r == nil {
			j.parkedAs = nil
			return
		}
		j.rollBackTo(txn, &point)
		j.drain = nil
		j.tally.takeBackDrain(counted, s)
		moved.restore(txn)
		subdocs.restore(txn)
		for item, as := range j.parkedAs {
			*item = as
			if cd, ok := item.Content.(*ContentDoc); ok && cd.Doc != nil {
				cd.Doc.unlinkSubdoc(item)
			}
		}
		j.parkedAs = nil
		if s.parked != nil {
			clear(s.parked.left[leftLen:])
			s.parked.left = s.parked.left[:leftLen]
			clear(s.parked.gone[goneLen:])
			s.parked.gone = s.parked.gone[:goneLen]
		}
		if txn.outcome != nil {
			txn.outcome.Drained = false // the drain taken back landed nothing
		}
		pendingMoves.restore(s)
		if txn.doc.discardRefusedDrain {
			cause := txn.boundedApply.drainRefused
			if cause == nil {
				cause = recoveredApplyErr(r)
			}
			// Only the live commit updates the parked-origin records. The
			// speculative journal still holds the queue and deletes from
			// before this apply, including what this discard removes.
			discardReleased(txn, pending, pendingDs, txn.scanned-scannedBefore, cause)
			return
		}
		s.pending = parkAgain(s, pending)
		pendingDs.restore(s)
		// The failure stays the drain's, the split budget's included: the
		// drain is taken back, the backlog is parked again whole, and the
		// update that filled the gap stands.
		//
		// Refusing that update instead would punish the one sender who can
		// do nothing about it. The content whose splits passed the budget
		// is somebody else's, already in this room's queue; the sender
		// cannot see that backlog, cannot drop it, and has no smaller
		// update it could have sent, since carrying the gap-filling clock
		// at all is what starts the drain. Nor would it pass: the drain is
		// taken back, the backlog stays, and the next writer to carry that
		// clock is refused identically, for ever - a peer can park content
		// whose drain splits a long run many times and close that gap to
		// everyone. The update that does this in practice is a whole-state
		// handoff, which is what a reconnecting browser sends, and
		// 1.55.1-sami.6 was cut for refusing exactly that by another route
		// (an allowed-roots list refusing a handoff that writes nothing).
		//
		// What the budget is for is still served: the drain added nothing,
		// so the document gains only what the update itself carried, and an
		// owner sees the backlog standing still in Doc.PendingStats. A
		// caller that wants the hard failure makes it from its own side on
		// that reading, where it has a close code and a message of its own;
		// a library that failed the writer here would leave a consumer with
		// "invalid update" for ever and no way to reach the cause.
	}()
	drain()
	checkDrain(txn, j, &point, queued)
}

// drainMoved is, for each target the transaction's moves won before a drain
// began (Transaction.movedBefore), the move that held it then. It is nil when
// the transaction had moved nothing, as nearly every apply has not.
type drainMoved map[*Item]*Item

func movedAt(txn *Transaction) drainMoved {
	if len(txn.movedBefore) == 0 {
		return nil
	}
	at := make(drainMoved, len(txn.movedBefore))
	for target := range txn.movedBefore {
		at[target] = target.MovedBy
	}
	return at
}

// restore gives each target the transaction's moves won back the move that
// held it as the drain began. A target the drain alone won had not changed
// in the transaction before the drain, so the move that held it as the
// transaction began is that one too, and the target leaves movedBefore. A
// target won earlier in the transaction keeps what that earlier work won (the
// supply resolving a pending move, a delete of a winning move, a guarded
// landing before its drain), which stands with the update. The target renders
// where it did again, so its parent's search markers are cleared.
func (m drainMoved) restore(txn *Transaction) {
	for target, before := range txn.movedBefore {
		if mover, held := m[target]; held {
			target.MovedBy = mover
		} else {
			target.MovedBy = before
			delete(txn.movedBefore, target)
		}
		if target.Parent != nil {
			target.Parent.clearMarkers()
		}
	}
}

// drainSubdocs is the transaction's records of the subdocuments it added,
// removed and loaded (Transaction.subdocsAdded) as a drain began, each nil
// when the transaction had none, as nearly every apply has not.
type drainSubdocs struct{ added, removed, loaded map[*Doc]struct{} }

func subdocsAt(txn *Transaction) drainSubdocs {
	return drainSubdocs{maps.Clone(txn.subdocsAdded), maps.Clone(txn.subdocsRemoved), maps.Clone(txn.subdocsLoaded)}
}

// restore puts the records back, so the commit neither registers nor reports
// a subdocument the drain attached, nor evicts one whose holder the drain
// deleted, which rollBackTo gave its holder back (Doc.reattachSubdoc).
func (s drainSubdocs) restore(txn *Transaction) {
	txn.subdocsAdded, txn.subdocsRemoved, txn.subdocsLoaded = s.added, s.removed, s.loaded
}

// keepQueueFor records, before a park merges arrivals into the queue the
// apply found (pendingUpdate.apply), what that merge changes in place, so a
// rollback gives it back: the queue's slots, which the merge empties and
// compacts in the slice the journal holds by reference, so the journal takes
// its own copy of them once; and each queued struct the merge cuts or grows,
// its content copied. It does nothing for a queue the apply made itself (a
// drain's), or for a plan that changes no queued struct.
func (j *applyJournal) keepQueueFor(p *pendingUpdate, pl mergePlan) {
	if p != j.pending {
		return
	}
	for i, q := range pl.held {
		k := pl.keepHeld[i]
		if k == (mergeKeep{start: q.ID.Clock, end: q.ID.Clock + q.Content.Len()}) {
			continue
		}
		if !j.pendingItemsOwn {
			j.pendingItems, j.pendingItemsOwn = slices.Clone(j.pendingItems), true
		}
		if !k.kept() {
			continue
		}
		if _, kept := j.queuedAs[q.Item]; kept {
			continue
		}
		if j.queuedAs == nil {
			j.queuedAs = make(map[*Item]Item)
		}
		as := *q.Item
		as.Content = q.Content.Copy()
		j.queuedAs[q.Item] = as
	}
}

// parkAgain is found, the pending queue as a drain found it, for after the
// drain was taken back: the same items in the same order, without the
// neighbours and move the drain gave them, waiting on each client found waits
// on at the later of the clock found holds for it and the store's next clock.
//
// The clocks are raised so that a drain the apply's allowance could not hold
// is not paid again by every later apply. A drain tries the queue's items only
// while the store's next clock for a client the queue waits on has passed the
// clock held for it. Taken back, a drain leaves the store at the clocks it
// began at, which have passed found's - the update that filled the gap passed
// them - so found's clocks would let every later apply try the items again and
// pay again for a drain that integrates nothing. Raised, the items are tried
// again only by an apply that brings one of the queue's clients past the clock
// the store held for it at the take-back, the rule every drain runs under.
// Such an apply pays for the drain from what its own allowance leaves under a
// budget, or from the drain's own under a bound, so no apply scans past its
// limit; and it completes the drain when that allowance holds it, or when the
// apply carries the parked items itself, as their sender does when it
// connects again: the apply integrates them under its own allowance and the
// drain skips each as already integrated (tryIntegrate).
func parkAgain(s *StructStore, found *pendingUpdate) *pendingUpdate {
	if found == nil {
		return nil
	}
	items := found.heldItems()
	// A later park may empty or compact slots in place. The speculative
	// journal must be able to restore found with its original slots.
	if found.dead == 0 {
		items = slices.Clone(items)
	}
	for _, item := range items {
		item.Left, item.Right, item.MovedBy = nil, nil, nil
	}
	missing := make(StateVector, len(found.missing))
	for client, clock := range found.missing {
		missing[client] = max(clock, s.NextClock(client))
	}
	return &pendingUpdate{items: items, missing: missing, bytes: itemsBytes(items)}
}

// keepParked records item, a parked item, as the drain found it, its content
// copied, so a drain taken back can give it back (drainParked). tryIntegrate
// calls it before it resolves, trims or integrates the item, and so before any
// split of it, which leaves the item's first part in it. It does nothing
// outside a drain or for an item it recorded already.
//
// A subdocument's holder keeps its own content: a copy of it is a different
// document (ContentDoc.Copy), which the drain that later lands the holder
// would attach in place of the one the sender embedded. Nothing changes that
// content: a holder is one clock long, so tryIntegrate never trims it and a
// split never cuts it.
func (j *applyJournal) keepParked(item *Item) {
	if j.drain == nil || j.at != j.drain {
		return
	}
	if _, kept := j.parkedAs[item]; kept {
		return
	}
	if j.parkedAs == nil {
		j.parkedAs = make(map[*Item]Item)
	}
	as := *item
	if _, holder := item.Content.(*ContentDoc); !holder {
		as.Content = item.Content.Copy()
	}
	j.parkedAs[item] = as
}

// inDrain is whether the apply is running its drain of the pending queue, the
// phase whose structs are not the update's: they are what earlier updates
// parked, and a drain that fails is taken back on its own while the update
// stands (drainParked). A nil journal is no apply at all and no drain.
func (j *applyJournal) inDrain() bool {
	return j != nil && j.drain != nil && j.at == j.drain
}

// drained is whether item is a struct the running drain added to the store: a
// parked item it integrated, or a part split from one. A struct the store held
// before the drain keeps a split the drain made (see the top of this file).
func (j *applyJournal) drained(item *Item) bool {
	return j.inDrain() && item.ID.Clock >= j.drain.sv.Clock(item.ID.Client)
}

// tookMapKey records that a new item is about to replace the value of key in
// parent, the first time since the current point that key changes.
func (j *applyJournal) tookMapKey(parent *abstractType, key string) {
	slot := mapSlot{parent, key}
	if j.at.mapPrev == nil {
		j.at.mapPrev = make(map[mapSlot]*Item)
	}
	if _, seen := j.at.mapPrev[slot]; !seen {
		j.at.mapPrev[slot] = parent.itemMap[key]
	}
}

// tookFormatting records parent's formatting flags as they stand, the first
// time since the current point that the apply changes them: a ContentFormat
// it integrates (Item.integrate) or deletes (Item.delete) raises them, and
// nothing lowers them again, so a refused formatting update would otherwise
// leave a plain text on the formatting-aware path for the rest of the
// document's life.
func (j *applyJournal) tookFormatting(parent *abstractType) {
	if j.at.fmtPrev == nil {
		j.at.fmtPrev = make(map[*abstractType]fmtFlags)
	}
	if _, seen := j.at.fmtPrev[parent]; !seen {
		j.at.fmtPrev[parent] = fmtFlags{parent.hasFormatting, parent.cleanFormatting, parent.fmtGen}
	}
}

// noteFormatting records parent's formatting flags with txn's apply, where
// the apply is about to change them (tookFormatting). It does nothing
// outside an apply that can be rolled back.
func noteFormatting(txn *Transaction, parent *abstractType) {
	if j := txn.applyJournal(); j != nil {
		j.tookFormatting(parent)
	}
}

// rollBack leaves txn's document as it was when the journal began, and makes
// the transaction commit as one that changed nothing. It runs under the
// document lock, before the transaction commits.
func (j *applyJournal) rollBack(txn *Transaction) {
	if j.drain != nil {
		// The drain's own map keys and formatting flags go back first, to
		// what they were when the drain began, which is what the start's
		// record then takes back further.
		j.restoreMapKeys(j.drain, map[*abstractType]struct{}{})
		j.drain.mapPrev = nil
		j.restoreFormatting(j.drain)
		j.drain.fmtPrev = nil
	}
	j.rollBackTo(txn, &j.start)

	s := txn.doc.store
	for target, mover := range txn.movedBefore {
		target.MovedBy = mover
		if target.Parent != nil {
			target.Parent.clearMarkers()
		}
	}
	for item, before := range j.parkedAs {
		*item = before
	}
	if j.pending != nil {
		// What the apply appended past the length kept is dropped, and its
		// slots cleared so the backing array holds none of the refused items.
		clear(j.pendingItems[len(j.pendingItems):cap(j.pendingItems)])
		j.pending.items, j.pending.dead, j.pending.bytes = j.pendingItems, j.pendingDead, j.pendingBytes
		for item, as := range j.queuedAs {
			*item = as
		}
		j.pending.missing = j.missing
		j.pending.ready = j.pendingReady
		// The apply's parks added their clocks to the queue's cover in place
		// (addCover), and it holds none of them now. The report's cover keeps
		// them, covering more than the queue holds (parkedCover).
		j.pending.cover = nil
		if j.tally.stateOn {
			j.pending.stateExact = false
		}
		j.pending.tail, j.pending.tailValid = j.pendingTail, j.pendingTailValid
		j.pending.tailClient = j.pendingTailClient
	}
	s.pending = j.pending
	txn.doc.guarded = j.guarded
	txn.boundedApply.guardedNew = nil
	j.pendingDs.restore(s)
	j.pendingMoves.restore(s)

	txn.subdocsAdded, txn.subdocsRemoved, txn.subdocsLoaded = nil, nil, nil
	txn.rearbitrate, txn.movedBefore = nil, nil
	txn.boundedApply.rolledBack = true
}

// rollBackTo returns txn's document to point: what was added, deleted and
// named since it is taken out, and the transaction's record of what changed is
// what it was there.
func (j *applyJournal) rollBackTo(txn *Transaction, point *applyPoint) {
	d := txn.doc
	s := d.store
	touched := make(map[*abstractType]struct{})

	// The struct integrate linked and did not get to append.
	if x := j.integrating; x != nil {
		if x.Parent != nil && x.ID.Clock >= point.sv.Clock(x.ID.Client) {
			unlinkItem(x, touched)
		}
		j.integrating = nil
	}

	// Every struct added since point: unlinked, and dropped from the store.
	clients := len(s.clients)
	for client, items := range s.clients {
		start := point.sv.Clock(client)
		cut := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock >= start })
		for _, x := range items[cut:] {
			if x.Parent != nil {
				unlinkItem(x, touched)
			}
			// An item the pending queue gets back is parked again as it was
			// taken: not deleted, its neighbours to be found on integration.
			if j.speculation == nil && x.Parent != nil && x.Deleted &&
				!point.deleted.IsDeleted(x.ID) && txn.deleteSet.IsDeleted(x.ID) {
				x.Deleted = false
			}
		}
		clear(items[cut:])
		if cut == 0 {
			delete(s.clients, client)
		} else {
			s.clients[client] = shrunkStructs(items[:cut])
		}
	}
	s.clients = fittedMap(s.clients, clients-len(s.clients))

	j.restoreMapKeys(point, touched)

	// Items held at point that were deleted since come back.
	for client, ranges := range txn.deleteSet.clients {
		start := point.sv.Clock(client)
		items := s.clients[client]
		for _, r := range ranges {
			end := min(r.Clock+r.Len, start)
			if r.Clock >= end {
				continue
			}
			i := sort.Search(len(items), func(i int) bool {
				it := items[i]
				return it.ID.Clock+it.Content.Len() > r.Clock
			})
			for ; i < len(items) && items[i].ID.Clock < end; i++ {
				x := items[i]
				if !x.Deleted || point.deleted.IsDeleted(x.ID) {
					continue
				}
				x.Deleted = false
				// A deleted item carrying a subdocument detached it
				// (Item.delete); alive again, it holds it again, or the
				// subdocument would stay attached to nothing while the
				// document still shows it (Doc.reattachSubdoc).
				if cd, ok := x.Content.(*ContentDoc); ok && cd.Doc != nil && j.speculation == nil {
					cd.Doc.reattachSubdoc(x, d)
				}
				if x.Parent != nil {
					if x.countsInLength() {
						x.Parent.length += nativeContentLen(x.Content)
					}
					touched[x.Parent] = struct{}{}
				}
			}
		}
	}

	// A final rollback of a speculation gives each split item its content back
	// itself (restoreSplits).
	if x := txn.extras; x != nil && (j.speculation == nil || point != &j.start) {
		x.bisected.takeBack(s, &j.tally, point.bisected, touched)
	}

	// Root types named since point.
	roots := len(d.share)
	for name := range d.share {
		if _, held := point.roots[name]; !held {
			delete(d.share, name)
		}
	}
	d.share = fittedMap(d.share, roots-len(d.share))

	j.restoreFormatting(point)

	// A refused drain leaves transient splits for the normal merge pass,
	// just as in a live apply. Keep their undo records for the final rollback.
	if j.speculation != nil && point == &j.start {
		j.speculation.restoreSplits(s, touched)
	}
	for parent := range touched {
		parent.clearMarkers()
		parent.invalidateFirstLiveCache()
		if j.speculation != nil {
			clear(parent.markers[:cap(parent.markers)])
			parent.attrCache = attrsAfterCache{}
			parent.insertHint = 0
		}
	}

	merge := txn.mergeStructs[:0]
	for _, half := range txn.mergeStructs {
		if half.ID.Clock < point.sv.Clock(half.ID.Client) {
			merge = append(merge, half)
		}
	}
	txn.mergeStructs = merge
	txn.changed = point.changed
	clear(txn.newItems[point.newItems:])
	txn.newItems = txn.newItems[:point.newItems]
	txn.deleteSet = point.deleted
	j.inserted.truncate(point.inserted)
	txn.facts().forget(point.recorded)
	if x := txn.extras; x != nil {
		clear(x.deleteSteps[point.steps:])
		x.deleteSteps = x.deleteSteps[:point.steps]
		clear(x.cut[point.cut:])
		x.cut = x.cut[:point.cut]
	}
}

// restoreMapKeys gives each map key a new item took since point its value
// there back.
func (j *applyJournal) restoreMapKeys(point *applyPoint, touched map[*abstractType]struct{}) {
	gone := make(map[*abstractType]int)
	for slot, prev := range point.mapPrev {
		if prev == nil {
			delete(slot.parent.itemMap, slot.key)
			gone[slot.parent]++
		} else {
			slot.parent.itemMap[slot.key] = prev
		}
		touched[slot.parent] = struct{}{}
	}
	for parent, keys := range gone {
		if parent.itemMap = fittedMap(parent.itemMap, keys); len(parent.itemMap) == 0 {
			parent.itemMap = nil
		}
	}
}

// restoreFormatting gives each type whose formatting flags the apply raised
// since point the flags it had there (tookFormatting).
func (j *applyJournal) restoreFormatting(point *applyPoint) {
	for t, as := range point.fmtPrev {
		t.hasFormatting, t.cleanFormatting, t.fmtGen = as.has, as.clean, as.gen
		if j.speculation != nil {
			t.attrCache = attrsAfterCache{}
		}
	}
}

// unlinkItem takes x out of its parent's list, with what it added to the
// parent's length, and records the parent as touched.
func unlinkItem(x *Item, touched map[*abstractType]struct{}) {
	p := x.Parent
	if x.Left != nil {
		x.Left.Right = x.Right
	} else if p.start == x {
		p.start = x.Right
	}
	if x.Right != nil {
		x.Right.Left = x.Left
	}
	if !x.Deleted && x.countsInLength() {
		p.length -= nativeContentLen(x.Content)
	}
	x.Left, x.Right = nil, nil
	touched[p] = struct{}{}
}

// copyDeleteSet copies ds as it is, ranges and order included (cloneDeleteSet
// also sorts and compacts it).
func copyDeleteSet(ds DeleteSet) DeleteSet {
	out := DeleteSet{clients: make(map[ClientID][]DeleteRange, len(ds.clients))}
	for c, ranges := range ds.clients {
		out.clients[c] = append([]DeleteRange(nil), ranges...)
	}
	if ds.order != nil {
		out.order = append([]ClientID{}, ds.order...)
	}
	return out
}

// errUnboundableContent refuses, on a document with a scan bound, a remote
// update carrying a subdocument or a move, whose integration reaches outside
// the document's lists where a rollback cannot follow (applyJournal).
var errUnboundableContent = fmt.Errorf("%w: a document with a scan bound takes no subdocument or move from a remote update", ErrInvalidUpdate)

// refuseOnBoundedDoc is errUnboundableContent for content a remote update
// decoded into doc carries, when doc is bounded; nil otherwise.
func refuseOnBoundedDoc(doc *Doc, content Content) error {
	if !doc.scanBounded() {
		return nil
	}
	switch content.(type) {
	case *ContentDoc, *ContentMove:
		return errUnboundableContent
	}
	return nil
}

// ContentKind names one kind of content a struct can carry, which is what
// WithRefusedContent's set is made of. Its values are the content tags of
// the Yjs wire format, which the format fixes, so a set an owner writes down
// keeps its meaning across releases.
type ContentKind uint8

// The content kinds a struct of a remote update can carry. A subdocument and
// a move are among them for completeness; a bounded document already refuses
// both from a remote update (refuseOnBoundedDoc).
const (
	ContentKindDeleted = ContentKind(wireDeleted)
	ContentKindJSON    = ContentKind(wireJSON)
	ContentKindBinary  = ContentKind(wireBinary)
	ContentKindString  = ContentKind(wireString)
	ContentKindEmbed   = ContentKind(wireEmbed)
	ContentKindFormat  = ContentKind(wireFormat)
	ContentKindType    = ContentKind(wireType)
	ContentKindAny     = ContentKind(wireAny)
	ContentKindDoc     = ContentKind(wireDoc)
	ContentKindMove    = ContentKind(wireMove)
)

// ErrContentNotAllowed is why a document with a set of refused content kinds
// (WithRefusedContent) refuses a remote update carrying one of them. It
// wraps ErrInvalidUpdate, and the apply returns it inside a
// RefusedUpdateError: like every remote update a bounded document refuses,
// the update leaves the document as it was.
var ErrContentNotAllowed = fmt.Errorf("%w: it carries a kind of content the document does not allow", ErrInvalidUpdate)

// contentKindOf is the kind c is, and false for content no remote update can
// carry (a skip struct's, say), which no set can name.
func contentKindOf(c Content) (ContentKind, bool) {
	switch c.(type) {
	case *ContentDeleted:
		return ContentKindDeleted, true
	case *ContentJSON:
		return ContentKindJSON, true
	case *ContentBinary:
		return ContentKindBinary, true
	case *ContentString:
		return ContentKindString, true
	case *ContentEmbed:
		return ContentKindEmbed, true
	case *ContentFormat:
		return ContentKindFormat, true
	case *ContentType:
		return ContentKindType, true
	case *ContentAny:
		return ContentKindAny, true
	case *ContentDoc:
		return ContentKindDoc, true
	case *ContentMove:
		return ContentKindMove, true
	}
	return 0, false
}

// refuseContentKind is ErrContentNotAllowed for content a remote apply on
// doc has just decoded, when the apply's set of refused kinds names its kind;
// nil otherwise, which includes every decode outside an apply and every apply
// whose set is empty (WithRefusedContent).
//
// It runs where the decode has read the struct and before the struct
// integrates (decodeItem), the earliest point at which the kind is known: a
// refusal there costs the apply nothing it has not already spent, and no
// struct of a refused kind is ever linked into a list. The set is short -
// an owner names the kinds its schema has no node for - so the lookup is a
// walk over it rather than a map the apply would have to build.
func refuseContentKind(doc *Doc, content Content) error {
	t := doc.tally()
	if t == nil || len(t.refusedContent) == 0 {
		return nil
	}
	kind, known := contentKindOf(content)
	if !known || !slices.Contains(t.refusedContent, kind) {
		return nil
	}
	return ErrContentNotAllowed
}

// ErrApplyBudget is why a document with an apply budget (WithApplyBudget)
// refuses a remote update that decodes or integrates more than the apply's
// budget allows. It wraps ErrInvalidUpdate, and the apply returns it inside a
// RefusedUpdateError reporting what the refused apply reached: like every
// remote update a bounded document refuses, the update leaves the document as
// it was.
var ErrApplyBudget = fmt.Errorf("%w: it decodes or adds more than the document allows", ErrInvalidUpdate)

// ErrRootNotAllowed is why a document with an allowed-roots list
// (WithAllowedRoots) refuses a remote update naming a root outside it. It
// wraps ErrInvalidUpdate, and the apply returns it inside a
// RefusedUpdateError whose Root is the name the update named.
var ErrRootNotAllowed = fmt.Errorf("%w: it names a root the document does not allow", ErrInvalidUpdate)

// applyTally is what one remote apply has decoded and added, and the
// allowance it may do so within: the budget WithApplyBudget answered for the
// apply's origin, the roots WithAllowedRoots allowed it and the content
// kinds WithRefusedContent keeps out of it, each read once as the apply
// began (beginRemoteApply).
//
// The counts are what RefusedUpdateError reports for a refused apply, since
// no observer reports a rolled-back transaction, and a document with any
// bound keeps them whether or not a budget bounds them: the counting is an
// add and a compare where the apply was already decoding or linking a struct.
//
// Every method tolerates a nil receiver, which is an apply with no tally -
// one on a document with no bound, or a decode with no apply at all, such as
// the merge decoders' - so that the decoders count without a guard around
// each value.
type applyTally struct {
	// budget is what the apply may decode and add, noApplyBudget when the
	// document has no budget callback: a field of the budget below zero is no
	// limit, and zero allows nothing (WithApplyBudget).
	budget ApplyBudget
	// roots is what the update may name, or nil or empty for every root.
	// allowedTypes are those of roots the document holds, resolved as the
	// apply began, and the ones it names during the apply that the list
	// allows; rootOf memoises the root above each type an item is parented
	// to, and one walk fills it for every type the walk passed
	// (checkItemRoot).
	roots        []string
	allowedTypes map[*abstractType]bool
	rootOf       map[*abstractType]*abstractType
	// refusedContent is the kinds of content the update may not carry, or
	// nil or empty for every kind (WithRefusedContent).
	refusedContent []ContentKind
	// decoded, structs, bytes and split are the counts of WithApplyBudget;
	// root is the root a refused apply reached that roots does not allow,
	// empty when the refused item hangs under no root of the document.
	decoded, structs, bytes, split int
	root                           string
	// stateOn is whether the apply counts what it adds to the encoded state,
	// which only a document that reports reads (ApplyReport.StateBytes), and
	// state is that count as the apply has made it, but for the delete set,
	// which is read where the apply ends (deleteSetGrowth). stateClients is
	// the clients the store holds a struct of, read on first need and -1
	// before (sectionGrowth); arrivedDeleted is the structs the apply appended
	// deleted, which no delete records (noteStateAppend). drainKept and
	// drainKeptBy are what the running drain's splits of structs the store
	// held before it added, and how many of them each client's are, which a
	// take-back leaves in place (takeBackDrain).
	//
	// held is the most structs the pending queue has held during the apply,
	// which bounds the counts the queue adds to (sectionCountGrowth); fresh is
	// whether it held none as the apply began, and parked, the structs the
	// apply then parked of each client, and parkedSections, the clients among
	// them the state had no section of, make each park's count exact
	// (noteStatePark). drainQueue is the queue the running drain takes apart,
	// which the report reads in its place (applyTally.queue), and
	// parkedDeletes is the clients the apply parked delete ranges of.
	// parkedOut is whether the document keeps its parked content out of its
	// state (SetParkedOutOfState), so the count reads no queue and counts no
	// park, and a struct a drain lands counts as an append.
	stateOn        bool
	state          int
	stateClients   int
	arrivedDeleted DeleteSet
	drainKept      int
	drainKeptBy    map[ClientID]int
	held           int
	fresh          bool
	parked         map[ClientID]freshPark
	parkedSections int
	drainQueue     *pendingUpdate
	drainMoved     map[ClientID]int
	parkedDeletes  []ClientID
	parkedOut      bool
}

// noApplyBudget is the budget of an apply on a document with no budget
// callback: no limit in any measure, so the counts are kept and reported and
// nothing is refused for them (WithApplyBudget).
var noApplyBudget = ApplyBudget{Decoded: -1, Structs: -1, Bytes: -1, Split: -1}

// tally is the running tally of the remote apply on d, or nil when no apply
// is running on it, when d bounds nothing, or when d itself is nil, which a
// decode outside an apply passes (decodeContent).
func (d *Doc) tally() *applyTally {
	if d == nil {
		return nil
	}
	return d.applying
}

// decode counts n values the apply decoded, and refuses it once they pass the
// budget, by the panic the apply recovers as ErrApplyBudget
// (recoveredApplyErr), since the count is checked inside the decode loop,
// where the allocation it bounds happens: a check after the decode would run
// once the memory was already taken.
func (t *applyTally) decode(n int) {
	if t == nil {
		return
	}
	t.decoded += n
	if t.budget.Decoded >= 0 && t.decoded > t.budget.Decoded {
		panic(applyBudgetExceeded{})
	}
}

// value counts v, one decoded lib0 Any or JSON value, and everything inside
// it: the value itself, each element of an array and each entry of a map, at
// any depth, so a frame whose values nest deeply is counted by what it holds
// rather than by the one value it holds it in. The recursion is bounded by
// the depth the decoders accept (anycodec.MaxDepth).
//
// It walks a value the decode has already built, so it is used only where
// the declared length that sized that value was charged first
// (decodeContent); a lib0 Any is counted off the frame instead, before
// anything is allocated for it (countAnyRun).
func (t *applyTally) value(v any) {
	if t == nil {
		return
	}
	t.decode(1)
	t.nested(v)
}

// nested counts what v holds and not v itself, for a value whose own slot was
// charged with the declared length of the list it arrived in.
func (t *applyTally) nested(v any) {
	switch v := v.(type) {
	case []any:
		for _, e := range v {
			t.value(e)
		}
	case map[string]any:
		for _, e := range v {
			t.value(e)
		}
	}
}

// nestedAll counts what each of vals holds, the values of one content whose
// own slots the declared length already charged.
func (t *applyTally) nestedAll(vals []any) {
	if t == nil {
		return
	}
	for _, v := range vals {
		t.nested(v)
	}
}

// integrated counts item, a struct of the update the apply has just added to
// the store or just parked, with the bytes it costs the document to hold.
//
// Those bytes are the content's (contentBytes) and a map key the content
// cannot answer for: an item under a key carries that key, the document keeps
// the string for as long as the entry lives, and its length is the sender's
// to choose, so an update of one struct under a key of a megabyte costs a
// megabyte the content does not show
// (TestUnit_ApplyBudget_BytesCountsAMapKeyButNotADeletedRange).
//
// A deleted item is not charged its span. Its content is a length and no
// bytes, and what the document keeps for it is a range record: a pair of
// integers whatever span it names. The struct that carries it is bounded like
// any other - one decoded value against Decoded, one struct against Structs -
// and the splits its edges make against Split; the span itself is no cost.
// Charging it read a 2^40-clock delete of a client the document never saw -
// fifteen bytes on the wire, deleting nothing - as a terabyte of content, and
// contradicted noteDeleted, where the rule that a delete adds nothing lives.
func (t *applyTally) integrated(item *Item) {
	if t == nil {
		return
	}
	t.structs++
	t.bytes += structBytes(item)
}

// structBytes is the bytes a struct is charged as content: its content
// (contentBytes) and the map key it carries, which the document keeps for as
// long as the entry lives.
func structBytes(item *Item) int {
	n := contentBytes(item.Content)
	if item.ParentSub != nil {
		n += len(*item.ParentSub)
	}
	return n
}

// itemsBytes is the bytes items hold as ApplyBudget.Bytes counts them
// (structBytes), an emptied slot (nil) counting nothing
// (PendingStats.ContentBytes).
func itemsBytes(items []*Item) int {
	n := 0
	for _, item := range items {
		if item != nil {
			n += structBytes(item)
		}
	}
	return n
}

// integratedErr is ErrApplyBudget when the apply integrated more structs or
// more bytes than its budget allows, and nil otherwise. The split count is
// not read here: the apply makes most of its splits after this runs, so
// Split is read where a split is made (countSplit).
func (t *applyTally) integratedErr() error {
	if t == nil {
		return nil
	}
	if t.budget.Structs >= 0 && t.structs > t.budget.Structs {
		return ErrApplyBudget
	}
	if t.budget.Bytes >= 0 && t.bytes > t.budget.Bytes {
		return ErrApplyBudget
	}
	return nil
}

// refuseOverBudget is ErrApplyBudget when txn's apply has integrated more
// structs or more bytes than its budget allows, and nil otherwise. The
// applies call it where their struct phase ends, before the delete set is
// decoded and before the pending queue drains (applyV1Txn, applyV2Txn).
//
// The struct and byte counts are final there: every struct the update
// carries has integrated or parked (noteIntegrated, notePark), and the
// delete set adds none of its own. Reading them there and nowhere later is
// what keeps a whole class of damage out of a refusal: a refusal after the
// drain cannot give back what the drain changed in the parked items it
// integrated - a parked "BC" it trimmed to "C" stays trimmed - so this node
// would keep a document every peer disagrees with. That is not reachable
// through ErrApplyBudget when the budget is read before the drain
// (TestUnit_ApplyBudget_ARefusalAfterTheDrainKeepsWhatTheDocumentHeld). The
// split count is the one measure read later, where each split is made and so
// before the drain too (countSplit).
func refuseOverBudget(txn *Transaction) error {
	j := txn.applyJournal()
	if j == nil {
		return nil
	}
	err := j.tally.integratedErr()
	if err == nil {
		txn.frame.uncharge(txn)
	}
	return err
}

// checkLandingRoots refuses the apply when item is about to join the list of a
// parent, or to wait with one (notePark), under a root the document's
// allowed-roots list does not name (checkItemRoot), or under one the list of the
// apply that parked it did not name (checkParkedRoot). Both hold for a struct
// that the drain of the pending queue adds too, since what a list keeps out of a
// root must stay out of it however it arrives.
//
// Item.integrate asks before it links the item: a drain drops the item that is
// refused and goes on (tryIntegrateOrDrop), so nothing would take a linked one
// out of its parent's list again.
func checkLandingRoots(txn *Transaction, item *Item) {
	checkParkedRoot(txn, item)
	if t := txn.doc.tally(); t != nil {
		t.checkItemRoot(txn.doc, item.Parent)
	}
}

// noteIntegrated records item with txn's apply, where the apply adds a struct
// of its update to the store (Item.integrate, integrateGroup, appendTrimmed):
// it counts the struct and its bytes against the budget, and records its client
// for the apply check (touch).
//
// It also shows the struct to the apply check (EachInserted) and keeps it for
// the commit note (EachCommittedInsert). A GC struct has no parent and is in
// neither.
//
// A struct the drain of the pending queue adds is not the update's and is not
// counted: refusing the update for what an earlier update parked would let
// one sender have every later update that fills its gap refused
// (drainParked).
//
// The asymmetry with notePark is the point of both: the update that brings
// content is charged for it where it arrives, whether the content integrates
// at once or waits in the queue for a gap its sender will fill, and the
// sender of the gap filler is charged nothing for what another update
// parked. What the gap filler IS charged for is the splits its drain makes,
// which are structs the document gains at that moment and which nothing
// charged at park (countSplit).
func noteIntegrated(txn *Transaction, item *Item) {
	t, j := txn.doc.tally(), txn.applyJournal()
	checked, facts := t != nil && j != nil && j.check != nil, txn.facts()
	if item.Parent != nil && checked {
		j.inserted.add(item, contentHeader(item.Content))
		facts.read(j.inserted)
		if landing := replayingGuarded(txn); landing != nil && item.Parent.item != nil {
			landing.parents[item.ID] = item.Parent.item.ID
		}
	} else if item.Parent != nil {
		facts.noteInserted(item)
	}
	if t == nil {
		return
	}
	if !j.inDrain() {
		t.integrated(item)
	}
	j.touch(item.ID.Client)
}

// touch records client, whose struct the apply is about to add to the store or
// park (noteIntegrated), for the apply check and for the relay of a frame: every
// struct that the update or its drain adds enters the store through
// noteIntegrated, so the clients recorded are every client whose clock they can
// have moved (Transaction.changesDocAmong, Transaction.touchedClients). A run of one client's structs is recorded
// once. It records nothing on a document with no check, or with no journal.
func (j *applyJournal) touch(client ClientID) {
	if j == nil || j.check == nil {
		return
	}
	if n := len(j.touched); n > 0 && j.touched[n-1] == client {
		return
	}
	if j.touched == nil {
		j.touched = j.touchedBuf[:0]
	}
	j.touched = append(j.touched, client)
}

// notePark records item with txn's apply, where the apply puts a struct of
// its update in the pending queue instead of the store
// (parkWithinUpdatePending), as noteIntegrated records one it integrated:
// the item is charged against the struct and byte budget, refused when it
// hangs under a root the document's allowed-roots list does not name, and made
// to carry that list, which authorises it when the drain finally integrates it
// (checkParkedRoot). The root it hangs under now does not settle that: another
// sender's struct can take its first clocks, and then what is left of it lands
// where that one does, whatever parent it named.
//
// A parked struct is the update's whatever becomes of it. The document holds
// it in memory from the moment it parks, returns it in its encoded state and
// integrates it as soon as the gap is filled, so an update charged nothing
// for what it parks could grow the document without limit under any budget,
// and a root the list keeps a sender out of could be written into by parking
// behind a clock the sender never sends. The counting is the update's alone:
// the drain that later integrates the item adds nothing to the struct or
// byte count (noteIntegrated), so the apply that fills the gap pays nothing
// for it (TestUnit_ApplyBudget_CountsTheStructsAnUpdateParks).
func notePark(txn *Transaction, item *Item) {
	checkLandingRoots(txn, item)
	if tally := txn.doc.tally(); tally != nil {
		if j := txn.applyJournal(); !j.inDrain() {
			tally.integrated(item)
			j.touch(item.ID.Client)
		}
	}
	if !txn.doc.guardsApply(txn) {
		// A guarded struct is in no encoded state (SetGuardedParking), so
		// only an ordinary park grows the report's StateBytes.
		noteStatePark(txn, item)
	}
	if len(item.parkedRoots) > 0 {
		// A guarded landing re-parking an item preserves the original parking
		// sender's root restrictions rather than replacing them with its own.
		return
	}
	if t := txn.doc.tally(); t != nil && len(t.roots) > 0 {
		item.parkedRoots = t.roots
	}
}

// checkParkedRoot refuses the apply, by the panic it recovers as
// ErrRootNotAllowed (recoveredApplyErr), when item is a parked struct whose
// parking apply allowed a list of roots (notePark) and the root it now
// resolves to is outside that list.
//
// It is what keeps a parked write inside the permissions of the sender that
// parked it. A struct whose container has not arrived has no parent to read
// a root off, so the check at park time can say nothing about it; without
// this one it would be judged, when the drain integrates it, against the
// list of whatever apply happened to supply the container. A sender allowed
// only "public" could then park a child of a private container it may not
// touch and wait for a trusted peer to bring that container: the drain would
// authorise the forged write against the trusted peer's list and store it.
// Both lists must hold: the parking one here, and the draining one in
// checkItemRoot
// (TestUnit_AllowedRoots_AParkedWriteKeepsItsOwnSendersPermissions).
//
// A drain this refuses drops the one item it refused and goes on
// (tryIntegrateOrDrop): the item is nobody else's to answer for, and
// refusing the apply that filled the gap would punish the wrong sender.
func checkParkedRoot(txn *Transaction, item *Item) {
	if len(item.parkedRoots) == 0 || item.Parent == nil {
		return
	}
	d := txn.doc
	name, isRoot := rootName(d, rootAbove(d.tally(), item.Parent))
	if isRoot && slices.Contains(item.parkedRoots, name) {
		return
	}
	if t := d.tally(); t != nil {
		t.root = name
	}
	if landing := replayingGuarded(txn); landing != nil {
		landing.refuseRoot(item.ID)
		return
	}
	panic(rootNotAllowed{})
}

// noteDeleted refuses txn's apply when it deletes an item under a root the
// document's allowed-roots list does not name (Item.delete). Deleting is not
// counted against the budget - it adds nothing to the document but the splits
// the range's edges make, which countSplit counts and Split bounds - and it
// is bounded by the delete ranges the apply decoded (countDecodedRanges).
func noteDeleted(txn *Transaction, item *Item) {
	if t := txn.doc.tally(); t != nil {
		t.checkItemRoot(txn.doc, item.Parent)
	}
}

// checkItemRoot refuses the apply, by the panic it recovers as
// ErrRootNotAllowed (recoveredApplyErr), when parent - the type an item the
// apply integrates or deletes hangs under - is under a root the apply's list
// does not name.
//
// The list is a containment rule over the whole update, not a rule about the
// names the update writes on the wire: an item written beside items the
// document already holds carries an origin and names no root at all, and a
// delete range names nothing either, so a check only where the decode
// resolves a name (refuseRootOnBoundedDoc) would let a sender overwrite and
// delete inside a root it may not touch. That check stays: it refuses earlier
// and names the root exactly.
//
// The walk up the parents is memoised per type, and one walk answers a whole
// chain: it climbs only to the first ancestor the apply has already answered
// and records the root it reached for every type it passed, so an update of
// n items nested n deep costs one walk rather than one for each item. A type
// whose parents do not reach a root the document holds - the content of a
// container the GC collected, say - is refused too: the owner cannot have
// allowed what is under no root of theirs.
func (t *applyTally) checkItemRoot(d *Doc, parent *abstractType) {
	// A GC struct hangs under no type at all: it is a placeholder for clocks
	// whose content is gone, and it adds nothing to any root.
	if len(t.roots) == 0 || parent == nil {
		return
	}
	root := rootAbove(t, parent)
	if t.allowedTypes[root] {
		return
	}
	name, isRoot := rootName(d, root)
	if root.item == nil && isRoot && slices.Contains(t.roots, name) {
		// A root the document did not hold when the apply began, which this
		// apply named and the name check let through.
		t.allowedTypes[root] = true
		return
	}
	t.root = name
	panic(rootNotAllowed{})
}

// rootAbove is the topmost type above parent: parent itself when it is a
// root, and otherwise the type the chain of containers ends at. With a
// tally it memoises the answer per type and one walk answers a whole chain -
// it climbs only to the first ancestor already answered and records the root
// for every type it passed, so an update of n items nested n deep costs one
// walk rather than one for each item. t may be nil, which is a plain walk.
func rootAbove(t *applyTally, parent *abstractType) *abstractType {
	if t == nil {
		root := parent
		for root.item != nil && root.item.Parent != nil {
			root = root.item.Parent
		}
		return root
	}
	if root, known := t.rootOf[parent]; known {
		return root
	}
	var chain []*abstractType
	root := parent
	for {
		if above, seen := t.rootOf[root]; seen {
			root = above
			break
		}
		chain = append(chain, root)
		if root.item == nil || root.item.Parent == nil {
			break
		}
		root = root.item.Parent
	}
	if t.rootOf == nil {
		t.rootOf = make(map[*abstractType]*abstractType, len(chain))
	}
	for _, passed := range chain {
		t.rootOf[passed] = root
	}
	return root
}

// rootName is the name d holds root under, and false for a type that is no
// root of d. A root carries its own name once it has been named, and the
// reverse lookup covers one that has not; the empty name is a name like any
// other, which is why the lookup says whether it found one rather than
// answering "" for both. It runs only where an apply is refused or a root the
// apply itself named is reached.
func rootName(d *Doc, root *abstractType) (string, bool) {
	if root.name != "" {
		return root.name, true
	}
	for name, shared := range d.share {
		if shared.baseType() == root {
			return name, true
		}
	}
	return "", false
}

// countSplit counts the struct a split added, where the apply splits an item
// (splitItem), and refuses once the splits pass the budget, by the panic the
// apply recovers as ErrApplyBudget (recoveredApplyErr). What the refusal
// falls on depends on where the split was made: a split of the update's own
// refuses the whole apply, and a split the drain of the pending queue made
// refuses the drain alone (drainParked).
//
// The budget is read here, and not where the struct and byte budgets are
// read (refuseOverBudget), because that point is before the delete set and
// every split of a delete-only update is made after it: a check there would
// never fire for the update the Split budget exists for (ApplyBudget.Split).
// Reading it at the split is also where the cost is taken, as the decode
// count is read inside the decode loop (applyTally.decode), so an update of
// a hundred thousand delete ranges is refused at the split that passes the
// budget and not once it has made them all.
//
// A split the drain of the pending queue makes is counted, where a struct
// the drain integrates is not (noteIntegrated), and the asymmetry is the
// point of both. A parked struct's own structs and bytes were charged to
// the sender that brought them, at the moment it parked, so charging them
// again to the apply that fills the gap would charge one edit twice and let
// one sender have every later update refused. A split half is nobody's
// before the drain makes it: it is a struct the document gains at that
// moment, from items the document already held, and without this charge
// Structs + Split stops bounding what an apply adds - twelve parked
// one-character inserts landing in one run cost the document twelve split
// halves that no count saw
// (TestUnit_ApplyBudget_ADrainsSplitsAreChargedToTheApplyThatLandsThem).
//
// A refusal raised from inside the delete set is taken back whole, as the
// allowed-roots rule's refusal from the same place is
// (TestUnit_AllowedRoots_ARefusalKeepsADeletedSubdocumentAttached): the
// rollback puts back what the ranges deleted, and the splits themselves cost
// the document nothing, since the commit merges each back once the items
// between the halves are gone. A refusal raised inside the drain is taken
// back there and goes no further: the drain gives back what it changed in
// the items it integrated, parks them again whole, and the update that
// filled the gap stands, because the content whose splits passed the budget
// is not that update's and its sender can do nothing about it (drainParked).
// Both are pinned by
// TestUnit_ApplyBudget_ARefusedSplitInADrainParksTheItemBackWhole, which
// runs the two cases side by side.
func countSplit(txn *Transaction) {
	t := txn.doc.tally()
	if t == nil {
		return
	}
	t.split++
	if t.budget.Split >= 0 && t.split > t.budget.Split {
		panic(applyBudgetExceeded{})
	}
}

// bytesOfASplit is how many bytes that a cut writes anew count as one split, and
// structsOfASplit how many structs that it moves in its client's list.
const (
	bytesOfASplit   = 128
	structsOfASplit = 512
)

// wroteAnew counts what a cut inside a surrogate pair wrote (ApplyBudget.Split). It
// refuses nothing, since the cut is made. The next one is refused if this passed the
// budget (countSplit).
func (t *applyTally) wroteAnew(bytes int) {
	if t != nil {
		t.split += bytes / bytesOfASplit
	}
}

// movedAside counts the structs that a split moved to put its right half into the
// client's list, and refuses nothing, as wroteAnew does.
func (t *applyTally) movedAside(structs int) {
	if t != nil {
		t.split += structs / structsOfASplit
	}
}

// countDecodedRanges counts n, the delete ranges the apply read, each a value
// it decoded, and so refuses an update that carries more of them than its
// budget allows before one of them deletes or splits anything.
//
// n is the ranges the decode read off the frame, not the ranges the set it
// returned holds: the decode sorts each client's ranges and merges the ones
// that touch, so a frame of a hundred thousand ranges that compact to one
// would otherwise be counted as one. The decode counts them in its first
// pass, before it allocates a list for any of them (decodeDeleteSet).
//
// What the count bounds is the work the ranges make the document do before
// the split budget can see it: each range can split a struct the document
// holds, and a split adds a struct Structs does not count and Split does
// (countSplit).
func countDecodedRanges(txn *Transaction, n int) {
	txn.doc.tally().decode(n)
}

// refuseRootOnBoundedDoc is ErrRootNotAllowed for name, a root type a remote
// apply's decode is about to resolve on doc, when doc's allowed roots do not
// list it and doc does not hold it already; nil otherwise, which includes
// every decode outside an apply and every apply whose list is empty
// (WithAllowedRoots). It records the name, so the refusal reports which root
// the update named (RefusedUpdateError.Root).
//
// A root doc already holds is left to the containment rule (checkItemRoot),
// which refuses the update at the first item it integrates or deletes under
// that root. The division is what the two checks are each for: this one says
// a sender may not create a root the owner did not allow, and containment
// says a sender may not add to or delete under one. Between them every
// forged write is still refused, while an update that names a held root and
// writes nothing under it is not: a peer handing back the whole state of a
// document names every root the document holds, since the decode resolves
// each struct's root as it reads it, before the integrate discovers the
// struct is one the document already has and skips it.
func refuseRootOnBoundedDoc(doc *Doc, name string) error {
	t := doc.tally()
	if t == nil || len(t.roots) == 0 || slices.Contains(t.roots, name) {
		return nil
	}
	if _, held := doc.share[name]; held {
		return nil
	}
	t.root = name
	return ErrRootNotAllowed
}

// noteRootName charges len(name) against the apply's byte budget where a
// remote apply's decode is about to resolve a root the document does not
// hold yet, and so create and keep it (decodeItem's getOrCreateType). It
// does nothing for a root the document already holds, so one update naming
// the same root in struct after struct is charged once, and nothing outside
// an apply.
//
// A root name is a string the sender chose and the document keeps for as
// long as it holds the root, exactly as a map key is (applyTally.integrated)
// and exactly as an XML element's node name is (typeNameBytes). It used to
// be the one such string outside Bytes, so Bytes: 1 admitted and retained a
// root named with a megabyte while a map key of that size was refused
// (TestUnit_ApplyBudget_BytesCountsARootNameTheUpdateCreates). An
// allowed-roots list keeps that name out too, when the owner sets one, but a
// budget alone has to bound it.
func noteRootName(doc *Doc, name string) {
	t := doc.tally()
	if t == nil {
		return
	}
	if _, held := doc.share[name]; held {
		return
	}
	t.bytes += len(name)
}

// anyScalarBytes is what a decoded lib0 Any scalar - a number, a boolean,
// null, or the slot an element of an array or an entry of a map takes - is
// counted as: the two words of an interface value, which is what it costs the
// document to hold it.
const anyScalarBytes = 16

// contentBytes is the bytes of content a struct carries: its text, its binary
// and the values it decoded, not the item around them, whose cost the Structs
// count bounds. A deleted range carries none here - it is a length, and the
// tally charges that length where it charges the item
// (applyTally.integrated), which is also where the map key an item carries
// is charged, since neither is part of the content. A type carries
// only the name an XML element or hook keeps - it is otherwise an empty
// container the structs under it fill, each counted as it integrates - and
// that name is as long as its sender made it. A subdocument and a move carry
// none either: a bounded document takes neither from a remote update
// (refuseOnBoundedDoc).
func contentBytes(c Content) int {
	switch c := c.(type) {
	case *ContentString:
		return len(c.Str)
	case *ContentBinary:
		return len(c.Data)
	case *ContentAny:
		return valsBytes(c.Vals)
	case *ContentJSON:
		return valsBytes(c.Vals)
	case *ContentEmbed:
		return anyBytes(c.Val)
	case *ContentFormat:
		return len(c.Key) + anyBytes(c.Val)
	case *ContentType:
		return typeNameBytes(c.Type)
	}
	return 0
}

// typeNameBytes is the bytes of the name a type carries of its own: the node
// name of an XML element and the name of an XML hook, both of them written on
// the wire by their sender and kept by the document for as long as it holds
// the type. Every other type carries no name.
func typeNameBytes(t *abstractType) int {
	if t == nil {
		return 0
	}
	switch owner := t.owner.(type) {
	case *YXmlElement:
		return len(owner.NodeName)
	case *yxmlHook:
		return len(owner.hookName)
	}
	return 0
}

// valsBytes is the bytes of the values one content holds.
func valsBytes(vals []any) int {
	n := 0
	for _, v := range vals {
		n += anyBytes(v)
	}
	return n
}

// anyBytes is the bytes a decoded value holds: text and binary as they are, a
// scalar as the words it takes, and a container as the sum of its parts with
// a slot for each. It measures what the value costs the document to hold, not
// what it took on the wire, which the frame's own length bounds.
func anyBytes(v any) int {
	switch v := v.(type) {
	case string:
		return len(v)
	case []byte:
		return len(v)
	case []any:
		n := 0
		for _, e := range v {
			n += anyScalarBytes + anyBytes(e)
		}
		return n
	case map[string]any:
		n := 0
		for k, e := range v {
			n += anyScalarBytes + len(k) + anyBytes(e)
		}
		return n
	}
	return anyScalarBytes
}
