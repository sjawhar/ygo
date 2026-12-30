package crdt

import (
	"cmp"
	"maps"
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
		visitDeleted(txn, run.deleted, txn.beforeState, func(item DeletedItem) bool {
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
	deleted DeleteSet // what the step deleted, once applied is set
	applied bool
}

// applyOwnedDeletes is ds.applyToPartial(txn), in steps where an owner lists
// any of what it applies. It takes ds over.
func (txn *Transaction) applyOwnedDeletes(ds DeleteSet) DeleteSet {
	d := txn.doc
	if d.deleteOwners == nil || txn.isSpeculative() || !ds.anyHeld(d.store) {
		return ds.applyToPartial(txn)
	}
	// The groups are cut before any callback runs, since one owner's callback
	// could change what the caller holds of the next.
	owners := txn.askDeleteOwners()
	groups, listed, rest := ds.splitByOwner(owners, d.store)
	if !listed && len(txn.stepsSoFar()) == 0 {
		return ds.applyToPartial(txn)
	}
	for i, owner := range owners {
		txn.deleteStep(owner.ID, groups[i])
	}
	txn.deleteStep(nil, groups[len(owners)])
	return rest.applyToPartial(txn)
}

func (txn *Transaction) askDeleteOwners() (owners []DeleteOwner) {
	defer txn.keepStepPanic()
	return slices.Clone(txn.doc.deleteOwners(txn.Origin))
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
	run.apply()
	if measured {
		run.call(txn.doc.afterDeletes, &step)
	}
	x := txn.beginExtras()
	x.deleteSteps = append(x.deleteSteps, step)
}

// apply deletes the step's clocks. The transaction's delete set can be long, so
// what the step adds to it is gathered apart rather than found by comparison.
func (run *deleteStepRun) apply() {
	txn, before := run.txn, run.txn.deleteSet
	txn.deleteSet = newOrderedDeleteSet()
	defer func() {
		run.deleted, run.applied = txn.deleteSet, true
		txn.deleteSet = before
		for _, client := range run.deleted.order {
			for _, r := range run.deleted.clients[client] {
				txn.deleteSet.add(ID{Client: client, Clock: r.Clock}, r.Len)
			}
		}
	}()
	run.group.applyToPartial(txn)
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

// splitByOwner splits ds into the clocks that store holds, for each of owners the
// ones that it lists first, then those that none lists, and the rest, which store
// does not hold. listed is whether an owner has any. ds is not changed.
func (ds *DeleteSet) splitByOwner(owners []DeleteOwner, store *StructStore) (groups []DeleteSet, listed bool, rest DeleteSet) {
	held := make(map[ClientID][]ClockRange, len(ds.clients))
	rest = DeleteSet{clients: make(map[ClientID][]DeleteRange)}
	for _, client := range ds.orderedClients() {
		ranges := ds.clients[client]
		known := []ClockRange{{0, store.NextClock(client)}}
		waiting := mergeRanges(clockRangesOf(ranges))
		if held[client] = intersectRanges(waiting, known); len(held[client]) > 0 {
			ranges = deleteRangesOf(subtractRanges(waiting, known))
		} else {
			delete(held, client)
		}
		if len(ranges) > 0 {
			rest.clients[client] = ranges
			rest.order = append(rest.order, client)
		}
	}
	lists := make(map[ClientID][]owedAt)
	for i, owner := range owners {
		for client, ranges := range owner.Ranges {
			if len(held[client]) == 0 {
				continue
			}
			for _, r := range ranges {
				if r = clampRange(r); r.Len > 0 {
					lists[client] = append(lists[client], owedAt{r, i})
				}
			}
		}
	}
	groups = make([]DeleteSet, len(owners)+1)
	for i := range groups {
		groups[i] = newDeleteSet()
	}
	give := func(i int, client ClientID, from, to uint64) {
		if from < to {
			groups[i].clients[client] = append(groups[i].clients[client], DeleteRange{from, to - from})
			listed = listed || i < len(owners)
		}
	}
	for client, ranges := range held {
		lists := firstOwners(lists[client])
		for _, r := range ranges {
			for len(lists) > 0 && lists[0].end() <= r.Clock {
				lists = lists[1:]
			}
			at := r.Clock
			for _, o := range lists {
				if o.Clock >= r.end() {
					break
				}
				start, end := max(o.Clock, at), min(o.end(), r.end())
				give(len(owners), client, at, start)
				give(o.part, client, start, end)
				at = end
			}
			give(len(owners), client, at, r.end())
		}
	}
	for i := range groups {
		// The order a retry deletes in (retryPendingDs).
		groups[i].order = slices.SortedFunc(maps.Keys(groups[i].clients), func(a, b ClientID) int { return cmp.Compare(b, a) })
	}
	return groups, listed, rest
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
