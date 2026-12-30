package crdt

import (
	"cmp"
	"slices"
	"sort"
)

// DeleteOwner names a message whose deletions can wait for what they delete.
// ID is the caller's, and the library only hands it back. Ranges is the clocks
// the message deletes, by client and in any order. It may name clocks that no
// deletion waits for.
type DeleteOwner struct {
	ID     any
	Ranges map[ClientID][]ClockRange
}

// DeleteStep is the deletions of one owner that a transaction applied together
// (Doc.SetDeleteOwners). It is the reader's own copy.
type DeleteStep struct {
	// Owner is the DeleteOwner's ID, nil for deletions that no owner listed.
	Owner any
	// Ranges is the clocks of the step, by client and in order. Their deletion
	// waits no longer, for this owner or any other. Some can have been deleted
	// before the step.
	Ranges map[ClientID][]ClockRange
	// Index is how many steps the transaction had kept before this one.
	Index int
	// Facts is what the last callback of the step returned: nil in before,
	// before's in after, and after's in the commit note.
	Facts any
}

// SetDeleteOwners makes deletions that waited for their targets apply one owner
// at a time, so that a caller can measure what each owner's deletions change.
//
// Where such deletions are ready, owners is asked who owns them, in the order
// to apply them in. For each owner that lists a ready clock the library calls
// before, deletes exactly those clocks and calls after. A clock that two owners
// list is the first one's. An owner can have several steps in a transaction, as
// a drain integrates more of what its deletions wait for. The ready deletions
// that no owner lists come last. They are a step too, with a nil Owner, but only
// where an owner has had one in the transaction.
//
// This covers every drain of parked deletions. It also covers what an update
// that the document neither bounds nor checks (SetJudgedOrigins) deletes itself,
// such as a stored state that holds a target beside its deletion. What a bounded
// or checked update deletes itself is its own message's, and its apply check is
// shown it whole. Doc.Speculate makes no steps.
//
// The callbacks decide nothing: the same clocks are deleted at the same point of
// the same transaction whatever they do. They run under the document's write
// lock and must not call the document. Each view is read-only and expires when
// its callback returns; ApplyView.EachStepItem reads the step's items. A panic
// in a callback is raised once the transaction has committed and the lock is
// released. A panic in before leaves out after, and one in either leaves the
// step without Facts.
//
// The commit note reads the steps (ApplyView.EachDeleteStep). A refused apply or
// drain keeps none of its own: its deletions wait as they did, and owners is
// asked again when they are next ready.
//
// A nil owners removes the callbacks, and a nil before or after is not called.
// It takes the document's write lock.
func (d *Doc) SetDeleteOwners(owners func(origin any) []DeleteOwner, before, after func(v *ApplyView, step DeleteStep) any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.deleteOwners, d.beforeDeletes, d.afterDeletes = owners, before, after
}

// EachDeleteStep calls visit for each step of the commit, in the order they were
// applied, until visit returns false. It visits nothing outside a commit note,
// and panics once the view's callback has returned.
func (v *ApplyView) EachDeleteStep(visit func(DeleteStep) bool) {
	v.liveDoc()
	txn := v.state.txn.Load()
	if !v.state.noting || txn == nil {
		return
	}
	for _, step := range txn.stepsSoFar() {
		step.Ranges = cloneRanges(step.Ranges)
		if !visit(step) {
			return
		}
	}
}

// EachStepItem calls visit for each item of the step that v's callback is of, in
// no promised order, until visit returns false.
//
// In before it is each live item, or part of one, that the step's clocks name.
// ID and Len are of that part, and Content and Values are nil. What the step
// deletes only because it is inside a deleted type is not visited. In after it is
// each item the step deleted, those included, as EachDeleted shows an apply
// check. Content and Values are then the visit's own copies.
//
// Inserted is whether the same transaction also inserted the item. It visits
// nothing outside those callbacks, and panics once the view's callback has
// returned.
func (v *ApplyView) EachStepItem(visit func(DeletedItem) bool) {
	v.liveDoc()
	run := v.state.step
	if run == nil {
		return
	}
	txn := run.txn
	if run.applied {
		visitDeleted(txn, run.since, txn.beforeState, func(item DeletedItem) bool {
			item.Content, item.Values = ownContent(item.Content, item.Values)
			return visit(item)
		})
		return
	}
	for _, client := range run.group.orderedClients() {
		items, start := txn.doc.store.clients[client], txn.beforeState.Clock(client)
		for _, r := range run.group.clients[client] {
			end := r.Clock + r.Len
			at := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock+items[i].Content.Len() > r.Clock })
			for ; at < len(items) && items[at].ID.Clock < end; at++ {
				item := items[at]
				if item.Deleted {
					continue
				}
				shown := deletedItem(item, item.ID.Clock >= start)
				shown.ID.Clock = max(item.ID.Clock, r.Clock)
				shown.Len = min(item.ID.Clock+shown.Len, end) - shown.ID.Clock
				shown.Content, shown.Values = nil, nil
				if !visit(shown) {
					return
				}
			}
		}
	}
}

// deleteStepRun is a step while its callbacks run.
type deleteStepRun struct {
	txn     *Transaction
	group   DeleteSet
	since   DeleteSet // txn's delete set as the step was applied
	applied bool
}

// applyOwnedDeletes is ds.applyToPartial(txn), in steps where an owner lists
// any of what it applies. It takes ds over.
func (txn *Transaction) applyOwnedDeletes(ds DeleteSet) DeleteSet {
	d := txn.doc
	if d.deleteOwners == nil || txn.isSpeculative() || !ds.anyHeld(d.store) {
		return ds.applyToPartial(txn)
	}
	for _, owner := range txn.askDeleteOwners() {
		txn.deleteStep(owner.ID, ds.takeHeld(owner.Ranges, d.store))
	}
	if len(txn.stepsSoFar()) > 0 {
		every := make(map[ClientID][]ClockRange, len(ds.clients))
		for client, ranges := range ds.clients {
			every[client] = clockRangesOf(ranges)
		}
		txn.deleteStep(nil, ds.takeHeld(every, d.store))
	}
	return ds.applyToPartial(txn)
}

// askDeleteOwners is the owners in a copy, since the callbacks of one owner's
// step could change what the caller holds of the next.
func (txn *Transaction) askDeleteOwners() (owners []DeleteOwner) {
	defer txn.keepStepPanic()
	for _, owner := range txn.doc.deleteOwners(txn.Origin) {
		owners = append(owners, DeleteOwner{ID: owner.ID, Ranges: cloneRanges(owner.Ranges)})
	}
	return owners
}

// keepStepPanic, deferred around a callback, keeps the first panic for
// transactInternal to raise: the deletions and the commit go on.
func (txn *Transaction) keepStepPanic() {
	if r := recover(); r != nil {
		if x := txn.beginExtras(); x.stepPanic == nil {
			x.stepPanic = r
		}
	}
}

func (txn *Transaction) stepsSoFar() []DeleteStep {
	if txn.extras == nil {
		return nil
	}
	return txn.extras.deleteSteps
}

func (txn *Transaction) deleteStep(owner any, group DeleteSet) {
	if len(group.clients) == 0 {
		return
	}
	run := &deleteStepRun{txn: txn, group: group}
	step := DeleteStep{Owner: owner, Ranges: make(map[ClientID][]ClockRange, len(group.clients)), Index: len(txn.stepsSoFar())}
	for client, ranges := range group.clients {
		step.Ranges[client] = clockRangesOf(ranges)
	}
	measured := run.call(txn.doc.beforeDeletes, &step)
	run.since, run.applied = copyDeleteSet(txn.deleteSet), true
	group.applyToPartial(txn)
	if measured {
		run.call(txn.doc.afterDeletes, &step)
	}
	x := txn.beginExtras()
	x.deleteSteps = append(x.deleteSteps, step)
}

// call runs fn, one callback of step, and keeps its result as the step's Facts.
// It reports whether fn returned.
func (run *deleteStepRun) call(fn func(*ApplyView, DeleteStep) any, step *DeleteStep) (returned bool) {
	if fn == nil {
		return true
	}
	view := newApplyView(run.txn.doc, run.txn, false)
	view.state.step = run
	defer view.state.expire()
	defer run.txn.keepStepPanic()
	given := *step
	given.Ranges = cloneRanges(step.Ranges)
	step.Facts = nil
	step.Facts = fn(view, given)
	return true
}

// anyHeld reports whether store holds a clock of ds.
func (ds *DeleteSet) anyHeld(store *StructStore) bool {
	for client, ranges := range ds.clients {
		next := store.NextClock(client)
		if slices.ContainsFunc(ranges, func(r DeleteRange) bool { return r.Len > 0 && r.Clock < next }) {
			return true
		}
	}
	return false
}

// takeHeld takes out of ds the clocks of ranges that store holds. What it
// returns is compacted, and so is what it leaves of each client it took from.
func (ds *DeleteSet) takeHeld(ranges map[ClientID][]ClockRange, store *StructStore) DeleteSet {
	taken := newOrderedDeleteSet()
	for client, wanted := range ranges {
		next := store.NextClock(client)
		if next == 0 || len(ds.clients[client]) == 0 {
			continue
		}
		waiting := mergeRanges(clockRangesOf(ds.clients[client]))
		group := intersectRanges(waiting, []ClockRange{{0, next}})
		group = intersectRanges(group, mergeRanges(clampRanges(wanted)))
		if len(group) == 0 {
			continue
		}
		left := subtractRanges(waiting, group)
		taken.clients[client] = deleteRangesOf(group)
		taken.order = append(taken.order, client)
		if len(left) > 0 {
			ds.clients[client] = deleteRangesOf(left)
		} else {
			delete(ds.clients, client)
		}
	}
	if len(taken.order) > 0 {
		// The order a retry deletes in (retryPendingDs).
		slices.SortFunc(taken.order, func(a, b ClientID) int { return cmp.Compare(b, a) })
		ds.order = slices.DeleteFunc(ds.order, func(client ClientID) bool {
			_, left := ds.clients[client]
			return !left
		})
	}
	return taken
}

// intersectRanges is the clocks both hold. Both are as mergeRanges returns them.
func intersectRanges(a, b []ClockRange) []ClockRange {
	return subtractRanges(a, subtractRanges(a, b))
}

func clockRangesOf(ranges []DeleteRange) []ClockRange {
	out := make([]ClockRange, len(ranges))
	for i, r := range ranges {
		out[i] = ClockRange(r)
	}
	return out
}

func deleteRangesOf(ranges []ClockRange) []DeleteRange {
	out := make([]DeleteRange, len(ranges))
	for i, r := range ranges {
		out[i] = DeleteRange(r)
	}
	return out
}
