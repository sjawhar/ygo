package crdt

import (
	"cmp"
	"context"
	"slices"
	"sort"
	"strings"
)

// Transaction batches a set of insertions and deletions into a single atomic
// operation. Observers fire once per transaction, not once per operation,
// which keeps event handler overhead proportional to transactions not edits.
type Transaction struct {
	doc    *Doc
	Origin any  // user-supplied tag forwarded to update observers
	Local  bool // true when the change originated on this peer; false while applying a remote update
	// observersDropped marks a transaction whose observer events could not be
	// built (buildPhase2 panicked): it commits with no observer phase, so no
	// observer is called for it (commitLocked), and the update logs say so.
	observersDropped bool
	// done is set (under d.mu, just before the commit releases it) once this
	// transaction has committed. The transaction-scoped root accessors check
	// it and fail loudly instead of silently mutating d.share without the
	// lock: the realistic misuses — an OnAfterTransaction observer (which
	// receives the *Transaction after unlock) or code retaining the txn past
	// its callback — run on the same goroutine that committed, so program
	// order guarantees they observe done == true. A transaction smuggled to
	// another goroutine while still live is unaffected (that is already
	// undefined for every txn method); for one used cross-goroutine after
	// commit the check is best-effort. It sits beside Local and
	// observersDropped so the three share a word.
	done        bool
	deleteSet   DeleteSet
	beforeState StateVector
	afterState  StateVector
	// changed tracks which types were modified, and what about each. Add
	// entries only through addChanged, which records the order too.
	changed map[*abstractType]changedType
	// newItems collects ContentString items integrated during this transaction.
	// Used by squashRuns to merge adjacent same-client runs after observers fire.
	newItems []*Item
	// mergeStructs collects right-halves produced by splitItem during this
	// transaction. tryMergeWithLefts walks the slice at commit and re-merges
	// each entry with its left neighbour when the split turned out to be
	// transient (no item was inserted between them). Mirrors Yjs JS's
	// `_mergeStructs` and powers gap #78 H2.
	mergeStructs []*Item
	// scanned counts the items the conflict scans of this transaction's
	// integrates have passed (IntegrateScanned), for every transaction of
	// every document, so it is a field of its own: a bounded apply's limit is
	// checked against it (boundedApplyState.scanLimit, scanFrom).
	scanned int
	// boundedApply holds a bounded remote apply's scan and rollback state, so
	// other transactions do not carry it.
	boundedApply *boundedApplyState
	// rearbitrate queues, per parent, move targets whose winning ContentMove
	// was tombstoned; rearbitrateMoves resolves them in one pass at commit.
	rearbitrate map[*abstractType]map[*Item]struct{}
	// movedBefore holds each move target's MovedBy as it was before this
	// transaction first changed it, so YArray deltas can diff the old render.
	movedBefore map[*Item]*Item
	// subdocsAdded/subdocsRemoved/subdocsLoaded track subdocument lifecycle
	// changes made during this transaction (#63). Populated by Item.integrate
	// and Item.delete when the item's Content is a *ContentDoc. Reconciled
	// into Doc.subdocs and turned into a SubdocsEvent by buildPhase2 at commit.
	// An add followed by a delete of the same doc within the same transaction
	// cancels out (removed from subdocsAdded/subdocsLoaded, never added to
	// subdocsRemoved) so no event fires for a net no-op.
	subdocsAdded   map[*Doc]struct{}
	subdocsRemoved map[*Doc]struct{}
	subdocsLoaded  map[*Doc]struct{}
	// ctx is the context associated with this transaction. Set to
	// context.Background() by Transact and to the caller's ctx by
	// TransactContext. Exposed via the Ctx() method so fn can poll for
	// cancellation.
	ctx context.Context
	// cleanup is a remote transaction's format cleanup decision, which
	// afterRemoteObservers reads once the observers have fired;
	// cleanupAfterTypeObservers defers it until the type observers
	// (typeObserved: there are some) have run, where Yjs makes it.
	// cleanupSkipped holds the changed types that take no part in it: those
	// deleted at commit, and texts whose own observers panicked.
	cleanup        cleanupDecision
	typeObserved   bool
	cleanupSkipped map[*abstractType]struct{}
	// landed, when set, receives ApplyUpdateV1Landed's update of what this
	// failed apply integrated, encoded after the GC as OnUpdate's update is.
	landed *[]byte
	// frame is the frame that this transaction applies a part of
	// (Doc.SetStagedReplay).
	frame *stagedFrame
	// outcome, when set, is ApplyUpdateV1Outcome's report of this
	// transaction, one of several where the document replays in stages
	// (stagedFrame.outcome): the commit writes its own update to Integrated,
	// the slice OnUpdate observers are handed, when it changed the document
	// (collectAndEncodeLocked), and the drain of the pending queue sets
	// Drained when it lands anything (noteDrained).
	outcome *ApplyOutcome
	// deletedFormats holds, per client and sorted, the clocks of the format
	// markers this remote transaction deleted, recorded for the format
	// cleanup before the GC.
	deletedFormats map[ClientID][]uint64
	// refused marks a remote apply that failed before integrating, so the
	// commit fires nothing.
	refused bool
	// apply is a remote apply's switches (ApplyOption): ApplyUpdateV1With's,
	// or a Doc.Speculate prior's.
	apply applyOptions
	// extras is nil until the transaction has any (beginExtras), so that the
	// others do not carry them.
	extras *transactionExtras
}

// transactionExtras is what a transaction keeps for a callback of the document
// or for a rollback, where it has any. It is not one apply's, since a landing and
// its drain are two in one transaction, and the later can delete what the earlier
// split.
type transactionExtras struct {
	facts    commitFacts
	bisected bisectedText
	// cut holds the parent of each text item in which a split cut a character
	// in two, and outlives the commit, for ChangedTypes. An item names its right
	// neighbour by a clock, which can be the second half of a character in
	// another type. That type's text changes, and no item was integrated into
	// it, so Yjs `transaction.changed` does not have it and changed has it only
	// where something else put it there.
	cut []*abstractType
	// guardedRefusals is what a landing dropped, for the note that runs before
	// the unlock (Doc.SetGuardedRefusalNote).
	guardedRefusals []guardedRefusal
	// deleteSteps is the owners' steps that stand (Doc.SetDeleteOwners), and
	// stepPanic the first panic of their callbacks, for the commit to raise.
	deleteSteps []DeleteStep
	stepPanic   any
}

// newTransactionExtras is nil unless d keeps commit facts, the one of them that
// a transaction has from its start.
func (d *Doc) newTransactionExtras() *transactionExtras {
	if !d.keepCommitFacts || d.commitNote == nil {
		return nil
	}
	return &transactionExtras{facts: commitFacts{kept: true}}
}

// beginExtras returns txn's extras, made on first use.
func (txn *Transaction) beginExtras() *transactionExtras {
	if txn.extras == nil {
		txn.extras = &transactionExtras{}
	}
	return txn.extras
}

// transactionParked is what one transaction parked, which a failed apply's
// landed update carries (encodeTxnV1Locked); each document keeps one, since
// its transactions run one at a time.
type transactionParked struct {
	items   []*Item     // the first run is a view of the pending queue
	deletes []DeleteSet // sharing ranges that nothing changes
	// grown holds parked structs extended by a merge, separately from
	// arrivals so that the commit does not change their recorded origins.
	grown      []*Item
	newDeletes bool // whether any newly parked delete clocks remain at commit
	// fresh is, on a document that discards refused drains, the part of each
	// set in deletes that the pending deletes did not hold already, which the
	// record of who parked each range keeps (recordParkedOrigins).
	fresh []DeleteSet
	// left is what a drain took out of the queue after the park, so the
	// structs still parked are found without a pass over the queue; a merge
	// runs before the transaction's one park and cannot take them.
	left []*Item
	// gone is, on a document that discards refused drains, every parked
	// struct the transaction took out of the queue for good: dropped by a
	// merge, landed by a drain, or discarded by a refused drain's take-back.
	// The record of who parked each struct forgets them at the commit
	// (recordParkedOrigins), so it holds no struct the queue does not. A
	// drain taken back gives back what it listed, and an apply rolled back
	// never reaches the commit's record.
	gone []*Item
}

// noteGone lists item, a parked struct the transaction took out of the queue
// for good, on a document that records who parked each struct.
func (t *Transaction) noteGone(item *Item) {
	if t.doc.discardRefusedDrain {
		p := t.parkRecord()
		p.gone = append(p.gone, item)
	}
}

// parkRecord allocates the document's record only when a transaction parks,
// or takes a parked struct out of the queue for good (noteGone).
func (t *Transaction) parkRecord() *transactionParked {
	s := t.doc.store
	if s.parked == nil {
		s.parked = &transactionParked{}
	}
	return s.parked
}

// noteParked keeps the first appended run as a queue view to avoid copying it.
func (t *Transaction) noteParked(run []*Item) {
	p := t.parkRecord()
	if p.items == nil {
		p.items = run
		return
	}
	p.items = append(p.items, run...)
}

// noteParkedDeletes records ds before it is merged into the pending deletes.
// When discardRefusedDrain is on, fresh is the part no earlier apply parked.
func (t *Transaction) noteParkedDeletes(ds, fresh DeleteSet) {
	p := t.parkRecord()
	p.deletes = append(p.deletes, ds)
	if len(fresh.clients) > 0 {
		p.fresh = append(p.fresh, fresh)
	}
	if !p.newDeletes && t.doc.commitNote != nil {
		if t.doc.discardRefusedDrain {
			p.newDeletes = len(fresh.clients) > 0
		} else {
			p.newDeletes = ds.extends(t.doc.store.pendingDs)
		}
	}
}

// keepRemainingParks removes arrivals a drain took out of the queue. When a
// refused drain discards content, clip the recorded delete ranges as well.
func (t *Transaction) keepRemainingParks() {
	s := t.doc.store
	p := s.parked
	if p == nil {
		return
	}
	discarded := t.boundedApply != nil && t.boundedApply.drainTakenBack
	if (len(p.items) > 0 || len(p.grown) > 0) && (len(p.left) > 0 || discarded && len(p.gone) > 0) {
		gone := make(map[*Item]struct{}, len(p.left)+len(p.gone))
		for _, item := range p.left {
			gone[item] = struct{}{}
		}
		if discarded {
			for _, item := range p.gone {
				gone[item] = struct{}{}
			}
		}
		// The first parked run can alias the queue. Only copy when a park
		// from this transaction was removed; never compact the queue here.
		kept := func(items []*Item) []*Item {
			var out []*Item
			for i, item := range items {
				if _, removed := gone[item]; removed {
					if out == nil {
						out = make([]*Item, 0, len(items)-1)
						out = append(out, items[:i]...)
					}
				} else if out != nil {
					out = append(out, item)
				}
			}
			if out == nil {
				return items
			}
			return out
		}
		p.items, p.grown, p.left = kept(p.items), kept(p.grown), nil
	}
	if !discarded {
		return
	}
	for i, ds := range p.deletes {
		p.deletes[i] = heldPart(ds, s.pendingDs)
	}
	fresh := p.fresh[:0]
	for _, ds := range p.fresh {
		if remaining := heldPart(ds, s.pendingDs); len(remaining.clients) > 0 {
			fresh = append(fresh, remaining)
		}
	}
	clear(p.fresh[len(fresh):])
	p.fresh = fresh
	p.newDeletes = t.doc.commitNote != nil && len(fresh) > 0
}

// changesDoc reports whether t deleted something or added structs, the
// condition under which Yjs emits a transaction's update. It reads the
// store, so it holds inside the transaction as well as at commit.
func (t *Transaction) changesDoc() bool {
	if len(t.deleteSet.clients) > 0 {
		return true
	}
	for client := range t.doc.store.clients {
		if t.doc.store.NextClock(client) != t.beforeState.Clock(client) {
			return true
		}
	}
	return false
}

// changesDocAmong is changesDoc for a transaction that knows the clients it
// can have added structs for: it reads only their clocks, so it costs what
// the transaction touched and not the store's client count. clients may name
// a client twice, or one whose structs only parked; it must name every client
// the transaction added a struct for, or the answer is changesDoc's no longer.
func (t *Transaction) changesDocAmong(clients []ClientID) bool {
	if len(t.deleteSet.clients) > 0 {
		return true
	}
	for _, client := range clients {
		if t.doc.store.NextClock(client) != t.beforeState.Clock(client) {
			return true
		}
	}
	return false
}

// touchedClients is every client that t can have added a struct of, for a
// transaction that applies a part of a frame and kept that list. It can name one
// twice, or one whose structs only wait.
func (t *Transaction) touchedClients() (clients []ClientID, known bool) {
	if t.frame == nil || t.frame.now == nil {
		return nil, false
	}
	return t.frame.touched.clients, t.frame.touched.known
}

// Ctx returns the context associated with this transaction. Transactions
// started via Transact return context.Background(); transactions started
// via TransactContext return the caller's ctx. fn can poll Ctx().Err()
// or <-Ctx().Done() to detect cancellation and return early.
//
// Returning early from fn commits whatever mutations have been made so
// far — there is no rollback. Callers needing atomicity should recover
// and reconcile via sync or recreate the doc from persistence.
func (t *Transaction) Ctx() context.Context {
	return t.ctx
}

// IntegrateScanned is the number of items the conflict scans of the
// transaction's integrates passed (Item.integrate), the drain of the pending
// queue included, also when a bounded document took the drain back, with those
// that ApplyView.MarksBefore passed in the apply check: what
// WithMaxIntegrateScan and WithIntegrateScanBudget bound for a remote update,
// counted for every transaction of every document, bounded or not. Read from
// an OnAfterTransaction observer, which runs after the document's lock is
// released and before ApplyUpdate returns, it is the scan work an applied
// remote update cost: under a budget at most what the budget gave the apply,
// and under a bound at most the bound for the update and the bound again for
// its drain. A remote update a bounded document refuses commits no
// transaction an observer sees; RefusedUpdateError.Scanned reports its scans.
func (t *Transaction) IntegrateScanned() int {
	return t.scanned
}

// ChangedTypes returns the shared types the transaction changed: every type an
// item was integrated into or deleted from, as that item's direct parent, and
// every type whose text lost a character, since an item of the transaction names
// the middle of that character as its neighbour. Each type is there once, in no
// particular order. A change under a nested type names that
// type, not the root above it; walk Parent from an entry to find the
// containers it sits in.
//
// It is not the key set of Yjs `transaction.changed`, which leaves out every
// type the transaction created and every type whose own item is deleted.
// ChangedTypes names those too: a type the transaction created, whose own
// content integrates into it; a type it deleted, whose content the delete
// cascades into; a text in which an item of another type cut a character, for
// which no observer fires either; and a type deleted before the transaction that a concurrent
// remote change still writes into, while the GC has not collected it (once it
// has, the write integrates as a GC struct, as in Yjs). A caller that wants only live types that
// existed before the transaction filters these entries out: a type whose own
// item is deleted no longer appears among its Parent's children or values.
//
// It never names an internal placeholder, a root nobody has opened by name
// (Doc.GetXmlFragment, Doc.GetMap, …): a change to it is left out, and once
// the root is opened, later transactions name the type its Get* returned. A
// Yjs YXmlHook is named as the value YXmlFragment.Children lists for it.
//
// ChangedTypes does not take the document lock. OnAfterTransaction observers
// run after the transaction released the lock, and reading ChangedTypes there
// is safe: it reads only the committed transaction. Walking Parent from an
// entry there, or anywhere outside a Transact callback, races any other
// goroutine writing the document; it is safe inside a Transact callback, or in
// an observer of a document no other goroutine writes (for example a copy one
// goroutine applies updates to). Each call returns a new slice.
func (t *Transaction) ChangedTypes() []SharedType {
	types := make([]SharedType, 0, len(t.changed))
	name := func(at *abstractType) {
		switch at.owner.(type) {
		case nil, *rawType:
			return
		}
		types = append(types, at.owner)
	}
	for at := range t.changed {
		name(at)
	}
	if t.extras == nil || len(t.extras.cut) == 0 {
		return types
	}
	named := make(map[*abstractType]struct{})
	for _, at := range t.extras.cut {
		_, changed := t.changed[at]
		if _, again := named[at]; changed || again {
			continue
		}
		named[at] = struct{}{}
		name(at)
	}
	return types
}

// Transaction-scoped root accessors (issue #138).
//
// The Doc-level GetText/GetMap/GetArray/GetXmlFragment take the document
// lock, which Transact already holds for the whole callback — calling them
// inside fn self-deadlocks a non-reentrant lock. These methods resolve (and
// create-on-miss) the same root types WITHOUT re-locking, reusing the lock
// the transaction holds — so the natural in-transaction call simply works,
// mirroring yrs, where root handles are resolved through the transaction.
//
// They are valid ONLY inside the Transact callback that received this
// Transaction (the same lifetime rule as passing txn to Insert/Set/Delete).
// After the transaction commits — in an observer, or via a retained txn —
// they PANIC instead of mutating d.share without the lock.

// assertLive panics when the transaction has already committed. See the
// Transaction.done field for why this is deterministic for the realistic
// (same-goroutine) misuses.
func (t *Transaction) assertLive(method string) {
	if t.done {
		panic("crdt: Transaction." + method + " used after commit (inside an observer or " +
			"retained past the Transact callback) — resolve root types via doc." + method +
			" there (issue #138)")
	}
}

// GetText returns the named root YText, creating it if it does not exist.
// It panics if that name already belongs to a different root type. Safe to
// call inside the Transact callback; see the section comment above.
func (t *Transaction) GetText(name string) *YText {
	checkUTF8("Transaction.GetText", "name", name)
	t.assertLive("GetText")
	t.keepSpeculativeRoot(name)
	return t.doc.getTextLocked(name)
}

// GetMap returns the named root YMap, creating it if it does not exist.
// It panics if that name already belongs to a different root type. Safe to
// call inside the Transact callback; see the section comment above.
func (t *Transaction) GetMap(name string) *YMap {
	checkUTF8("Transaction.GetMap", "name", name)
	t.assertLive("GetMap")
	t.keepSpeculativeRoot(name)
	return t.doc.getMapLocked(name)
}

// GetArray returns the named root YArray, creating it if it does not exist.
// It panics if that name already belongs to a different root type. Safe to
// call inside the Transact callback; see the section comment above.
func (t *Transaction) GetArray(name string) *YArray {
	checkUTF8("Transaction.GetArray", "name", name)
	t.assertLive("GetArray")
	t.keepSpeculativeRoot(name)
	return t.doc.getArrayLocked(name)
}

// GetXmlFragment returns the named root YXmlFragment, creating it if it does
// not exist. It panics if that name already belongs to a different root type.
// Safe to call inside the Transact callback; see the section comment above.
func (t *Transaction) GetXmlFragment(name string) *YXmlFragment {
	checkUTF8("Transaction.GetXmlFragment", "name", name)
	t.assertLive("GetXmlFragment")
	t.keepSpeculativeRoot(name)
	return t.doc.getXmlFragmentLocked(name)
}

// squashRuns merges adjacent ContentString items that were both created in this
// transaction and form a contiguous clock run from the same client.
//
// Safety: only items with ID.Clock >= beforeState.Clock(client) are eligible,
// ensuring pre-existing items (which snapshot clock boundaries reference) are
// never modified.
//
// A merged item is encoded as one struct carrying the left item's Origin and
// OriginRight, so two items are merged only when that struct still places
// every character where it was: the right item's Origin is the last character
// of the run and both items share an OriginRight. These are Yjs's
// Item.mergeWith conditions. Merging items with different right origins makes
// every later encoding move the right item's characters on decode, and makes
// a later insert whose origin is inside the run split it with the wrong
// right origin.
//
// squashRuns runs for remote applies too, so a peer's per-keystroke history
// loads as one item per run, as Yjs's transaction cleanup does.
//
// Performance: uses a two-pointer (run) approach with strings.Builder so that
// string concatenation is O(total_run_length) rather than O(n²), and tracks
// the expected next-clock without calling left.Content.Len() on the growing
// merged string. Store compaction is a single O(n) filter pass per client.
func squashRuns(txn *Transaction) {
	if len(txn.newItems) == 0 {
		return
	}

	// Group new ContentString items by client.
	byClient := make(map[ClientID][]*Item, 4)
	for _, item := range txn.newItems {
		if !item.Deleted {
			byClient[item.ID.Client] = append(byClient[item.ID.Client], item)
		}
	}

	store := txn.doc.store
	// A report's encoded state loses each squashed struct's header and
	// length prefix, the text moving into the run (stateDue).
	state := txn.stateDue()

	// removedByClient collects items squashed into their left neighbour.
	// Items are appended in clock order (squashRuns processes them that way),
	// so the compaction pass can use a two-pointer merge instead of a hash
	// lookup — avoiding 182k map-insert operations on the hot decode path.
	var removedByClient map[ClientID][]*Item

	for client, items := range byClient {
		if len(items) < 2 {
			continue
		}
		sort.Slice(items, func(i, j int) bool {
			return items[i].ID.Clock < items[j].ID.Clock
		})
		beforeClock := txn.beforeState.Clock(client)

		i := 0
		for i < len(items) {
			left := items[i]

			// Skip ineligible run starts.
			if left.Deleted || left.ID.Clock < beforeClock {
				i++
				continue
			}

			// Walk j forward to find all items that can be squashed into left.
			// expectedClock tracks the clock boundary at the right edge of the
			// current merged item, updated with each absorbed right item's
			// original Len() — avoiding a call to left.Content.Len() (which is
			// O(string length) and would make the loop O(n²)).
			expectedClock := left.ID.Clock + left.Content.Len()
			var sb strings.Builder
			leftText := left.Content.(*ContentString).Str
			sb.WriteString(leftText)
			// taken is what the squash takes off a report's encoded state:
			// each absorbed struct's header and length prefix.
			taken := 0

			j := i + 1
			for j < len(items) {
				right := items[j]
				if right.Deleted || right.ID.Clock < beforeClock {
					break
				}
				if expectedClock != right.ID.Clock {
					break
				}
				if left.Right != right {
					break
				}
				// right must continue the run: inserted directly after the
				// run's last character, toward the same right origin.
				if right.Origin == nil || right.Origin.Client != client || right.Origin.Clock != expectedClock-1 {
					break
				}
				if !originIDEquals(left.OriginRight, right.OriginRight) {
					break
				}
				// right is directly adjacent and clock-contiguous: absorb it.
				rightLen := right.Content.Len() // O(1) for single-char items
				expectedClock = right.ID.Clock + rightLen

				// Rewire linked list: splice right out.
				left.Right = right.Right
				if right.Right != nil {
					right.Right.Left = left
				}

				// Collect right's string into the builder.
				rightText := right.Content.(*ContentString).Str
				sb.WriteString(rightText)
				if state != nil {
					taken += headerLen(right, 0) + uvarLen(uint64(len(rightText)))
				}

				// Schedule for store removal (appended in clock order).
				if removedByClient == nil {
					removedByClient = make(map[ClientID][]*Item, 1)
				}
				removedByClient[client] = append(removedByClient[client], right)

				j++
			}

			if j > i+1 {
				// At least one item was absorbed: commit the merged string and
				// invalidate the position cache once for the whole run.
				cs := left.Content.(*ContentString)
				cs.Str = sb.String()
				cs.utf16Len = utf16Len(cs.Str)
				if state != nil {
					// Not where the run shares clocks with a struct the queue
					// holds, whose merge into the state may keep that one
					// instead (overlapSlack).
					if _, _, overlaps, _ := commitShare(store, client, left.ID.Clock, expectedClock); !overlaps {
						*state += uvarLen(uint64(len(cs.Str))) - uvarLen(uint64(len(leftText))) - taken
					}
				}
				// A run squash absorbs the right items into left and splices them
				// out of the linked list; a marker still pointing at an absorbed
				// (now off-list) item would walk from a dangling node. Rendered
				// positions are unchanged, but relocating each marker is Task 5's
				// mergeWith concern — here we clear all markers (always safe).
				if left.Parent != nil {
					left.Parent.clearMarkers()
				}
				// Compact items slice: skip over all absorbed entries.
				items = append(items[:i+1], items[j:]...)
			}
			i++
		}
	}

	// Single O(n) compaction pass per client using a two-pointer merge.
	// removed is already in clock order (squashRuns processes items that way),
	// matching the clock-sorted order of storeItems — no hash lookup needed.
	for client, removed := range removedByClient {
		storeItems := store.clients[client]
		var queued, held int
		known := true
		if state != nil {
			queued, known, _, held = commitShare(store, client, 0, 0)
		}
		n, ri := 0, 0
		for _, item := range storeItems {
			if ri < len(removed) && item == removed[ri] {
				ri++ // skip this squashed item
			} else {
				storeItems[n] = item
				n++
			}
		}
		// Zero out the tail to release GC references.
		for k := n; k < len(storeItems); k++ {
			storeItems[k] = nil
		}
		if state != nil {
			*state += sectionCountGrowth(uint64(len(storeItems)), queued, known, n-len(storeItems), held)
		}
		store.clients[client] = shrunkStructs(storeItems[:n])
	}
}

// changedType is one entry of a transaction's changed map: the map keys the
// transaction changed in that type, and the type's place in the order the
// transaction first changed each of its types, which is the order Yjs fires
// their observers in. An entry is never removed, so the orders of one
// transaction's entries are 0 to len(changed)-1, which buildPhase2 uses as
// indices.
type changedType struct {
	keys  *changedKeys
	order int
}

// changedKeys keeps small XML attribute/child sets out of maps without growing
// every entry of Transaction.changed. n distinguishes the empty set from {""}.
// A spill holds the entire set so an event can expose it without another copy.
type changedKeys struct {
	inline [4]string
	n      int
	spill  map[string]struct{}
}

// Child and text changes share this immutable singleton until another key is added.
var childOnlyChangedKeys = changedKeys{n: 1}

// keySet materializes small sets only when an observer event needs them.
func (c changedType) keySet() map[string]struct{} {
	if c.keys == nil {
		return nil
	}
	if c.keys.spill != nil {
		return c.keys.spill
	}
	keys := make(map[string]struct{}, c.keys.n)
	for _, key := range c.keys.inline[:c.keys.n] {
		keys[key] = struct{}{}
	}
	return keys
}

// addChanged records that a type was modified, optionally under a specific key.
// It is the only writer of changed, which keeps the orders dense.
func (txn *Transaction) addChanged(t *abstractType, key string) {
	c, ok := txn.changed[t]
	if !ok {
		keys := &childOnlyChangedKeys
		if key != "" {
			keys = &changedKeys{inline: [4]string{key}, n: 1}
		}
		txn.changed[t] = changedType{keys: keys, order: len(txn.changed)}
		return
	}
	keys := c.keys
	if keys.spill != nil {
		keys.spill[key] = struct{}{}
		return
	}
	for _, existing := range keys.inline[:keys.n] {
		if existing == key {
			return
		}
	}
	if keys.n < len(keys.inline) {
		if keys == &childOnlyChangedKeys {
			owned := *keys
			keys = &owned
			c.keys = keys
			txn.changed[t] = c
		}
		keys.inline[keys.n] = key
		keys.n++
		return
	}
	keys.spill = make(map[string]struct{}, keys.n+1)
	for _, existing := range keys.inline {
		keys.spill[existing] = struct{}{}
	}
	keys.spill[key] = struct{}{}
}

// addSubdocAdded records that d was newly embedded (integrated) during this
// transaction (#63).
func (t *Transaction) addSubdocAdded(d *Doc) {
	if t.subdocsAdded == nil {
		t.subdocsAdded = map[*Doc]struct{}{}
	}
	t.subdocsAdded[d] = struct{}{}
}

// addSubdocLoaded records that d should be reported as loaded in this
// transaction's SubdocsEvent (#63).
func (t *Transaction) addSubdocLoaded(d *Doc) {
	if t.subdocsLoaded == nil {
		t.subdocsLoaded = map[*Doc]struct{}{}
	}
	t.subdocsLoaded[d] = struct{}{}
}

// addSubdocRemoved records that d was detached (deleted) during this
// transaction (#63).
func (t *Transaction) addSubdocRemoved(d *Doc) {
	if t.subdocsRemoved == nil {
		t.subdocsRemoved = map[*Doc]struct{}{}
	}
	t.subdocsRemoved[d] = struct{}{}
}

// tryMergeWithLefts walks every right-half produced by splitItem during this
// transaction and re-merges it with its left neighbour when the split turned
// out to be unnecessary (#78 H2). A split is unnecessary when, by the time the
// transaction commits, no item has been inserted between the two halves and
// no other invariant (move arbitration, parent, ParentSub, deleted state,
// origin pointers) blocks reunification.
//
// Re-merging shortens the linked list, which compounds with squashRuns (new
// runs) and gcTxnDeleteSet (deleted runs after auto-GC) to keep documents from
// fragmenting over long edit sessions. Mirrors Yjs JS's `tryToMergeWithLeft`.
//
// Caller must hold doc.mu.
func tryMergeWithLefts(txn *Transaction) {
	if len(txn.mergeStructs) == 0 {
		return
	}
	// In client and clock order each half merges into the run left of it, so a
	// run split n times is copied once rather than n times.
	slices.SortFunc(txn.mergeStructs, func(a, b *Item) int {
		if c := cmp.Compare(a.ID.Client, b.ID.Client); c != 0 {
			return c
		}
		return cmp.Compare(a.ID.Clock, b.ID.Clock)
	})
	merging := mergeRuns{store: txn.doc.store, state: txn.stateDue()}
	for _, item := range txn.mergeStructs {
		tryMergeWithLeft(item, &merging)
	}
	merging.finish()
}

// mergeRuns is the state of tryMergeWithLefts's merges, which take the halves
// in client and clock order.
type mergeRuns struct {
	store *StructStore

	// text is the run the last string merge extended, and joined its text from
	// the run's second merge on, written back when another run starts.
	text   *ContentString
	joined strings.Builder

	// items is client's store slice while merged halves leave it: items[:kept]
	// is compacted and items[next:] not yet reached.
	client     ClientID
	items      []*Item
	kept, next int

	// state is the StateBytes of the report the commit makes, which each
	// merge takes the merged half's header and length prefix off, or nil
	// (stateDue).
	state *int
}

// textLen is the bytes of left's text as its merges have left it, which
// appendString holds in joined from a run's second merge on.
func (m *mergeRuns) textLen(left *ContentString) int {
	if left == m.text && m.joined.Len() > 0 {
		return m.joined.Len()
	}
	return len(left.Str)
}

// appendString adds right's text to left's run without copying the whole run
// at every merge.
func (m *mergeRuns) appendString(left, right *ContentString) {
	switch {
	case left != m.text:
		m.flushText()
		m.text = left
		left.Str += right.Str
	case m.joined.Len() == 0:
		m.joined.Grow(len(left.Str) + len(right.Str))
		m.joined.WriteString(left.Str)
		m.joined.WriteString(right.Str)
	default:
		m.joined.WriteString(right.Str)
	}
	left.utf16Len += right.utf16Len
}

// flushText writes the joined text back to its run.
func (m *mergeRuns) flushText() {
	if m.joined.Len() > 0 {
		m.text.Str = m.joined.String()
		m.joined.Reset()
	}
}

// remove takes item, merged into its left neighbour, out of its client's store
// slice, moving each item that stays at most once, as a single removal did,
// and reports whether the slice held it.
func (m *mergeRuns) remove(item *Item) bool {
	if m.items != nil && item.ID.Client == m.client {
		// Later halves come in clock order, so this scan passes only items the
		// compaction moves anyway.
		for i := m.next; i < len(m.items) && m.items[i].ID.Clock <= item.ID.Clock; i++ {
			if m.items[i] == item {
				m.kept += copy(m.items[m.kept:], m.items[m.next:i])
				m.next = i + 1
				return true
			}
		}
		return false
	}
	m.flushItems()
	items := m.store.clients[item.ID.Client]
	i, ok := indexOfItem(items, item)
	if ok {
		m.client, m.items, m.kept, m.next = item.ID.Client, items, i, i+1
	}
	return ok
}

// flushItems closes the gap the merged halves left in the current client's
// store slice.
func (m *mergeRuns) flushItems() {
	if m.items == nil {
		return
	}
	var queued, held int
	known := true
	if m.state != nil {
		queued, known, _, held = commitShare(m.store, m.client, 0, 0)
	}
	n := m.kept + copy(m.items[m.kept:], m.items[m.next:])
	clear(m.items[n:])
	if m.state != nil {
		*m.state += sectionCountGrowth(uint64(len(m.items)), queued, known, n-len(m.items), held)
	}
	m.store.clients[m.client] = shrunkStructs(m.items[:n])
	m.items = nil
}

// finish writes back the last run's text and the last client's store slice.
func (m *mergeRuns) finish() {
	m.flushText()
	m.flushItems()
}

// indexOfItem finds item in items, a store slice in clock order.
func indexOfItem(items []*Item, item *Item) (int, bool) {
	i, found := slices.BinarySearchFunc(items, item.ID.Clock, func(it *Item, clock uint64) int {
		return cmp.Compare(it.ID.Clock, clock)
	})
	return i, found && items[i] == item
}

// tryMergeWithLeft attempts to absorb item into item.Left. Returns true when
// the merge succeeded. Conditions, all required:
//   - both items share the same client, parent, ParentSub, MovedBy, and Deleted state
//   - left.Right == item (still directly adjacent in the linked list)
//   - clocks are contiguous: left.ID.Clock + left.Content.Len() == item.ID.Clock
//   - item.Origin points to the last clock of left (Yjs origin invariant)
//   - both items share an OriginRight (Yjs right-origin invariant)
//   - content types match and support merging (ContentString, ContentAny,
//     ContentJSON, ContentDeleted)
//
// On success: left's content is extended in place, the linked list is spliced
// past item, and item is removed from the store.
func tryMergeWithLeft(item *Item, merging *mergeRuns) bool {
	left := item.Left
	if left == nil {
		return false
	}
	if left.ID.Client != item.ID.Client {
		return false
	}
	if left.Right != item {
		return false
	}
	if left.ID.Clock+left.Content.Len() != item.ID.Clock {
		return false
	}
	if left.Deleted != item.Deleted {
		return false
	}
	if !parentSubEqual(left.ParentSub, item.ParentSub) {
		return false
	}
	if left.Parent != item.Parent {
		return false
	}
	if left.MovedBy != item.MovedBy {
		return false
	}
	// A merge would drop the right half's redone link (Yjs mergeWith parity).
	if left.redone != nil || item.redone != nil {
		return false
	}
	// item.Origin must reference the last clock of left for the split to be
	// reversible. (splitItem always sets Origin this way; foreign updates may
	// set Origin differently, in which case we leave the items split.)
	if item.Origin == nil {
		return false
	}
	expectedLast := left.ID.Clock + left.Content.Len() - 1
	if item.Origin.Client != left.ID.Client || item.Origin.Clock != expectedLast {
		return false
	}
	// The merged item keeps left's OriginRight. splitItem copies it to the
	// right half, so a split being reversed always matches; the check keeps
	// this merge to Yjs's Item.mergeWith conditions.
	if !originIDEquals(left.OriginRight, item.OriginRight) {
		return false
	}

	// Content-type match + in-place extension. grown is what the merge does
	// to the length prefixes the encoded state writes: one for the run in
	// place of one for each struct, the content itself moving.
	var grown int
	switch lc := left.Content.(type) {
	case *ContentString:
		rc, ok := item.Content.(*ContentString)
		if !ok {
			return false
		}
		grown = mergedLenGrowth(uint64(merging.textLen(lc)), uint64(len(rc.Str)))
		merging.appendString(lc, rc)
	case *ContentAny:
		rc, ok := item.Content.(*ContentAny)
		if !ok {
			return false
		}
		grown = mergedLenGrowth(uint64(len(lc.Vals)), uint64(len(rc.Vals)))
		lc.Vals = append(lc.Vals, rc.Vals...)
	case *ContentJSON:
		rc, ok := item.Content.(*ContentJSON)
		if !ok {
			return false
		}
		grown = mergedLenGrowth(uint64(len(lc.Vals)), uint64(len(rc.Vals)))
		lc.Vals = append(lc.Vals, rc.Vals...)
	case *ContentDeleted:
		rc, ok := item.Content.(*ContentDeleted)
		if !ok {
			return false
		}
		grown = mergedLenGrowth(lc.length, rc.length)
		lc.length += rc.length
	default:
		// ContentEmbed, ContentType, ContentFormat, ContentBinary, ContentDoc,
		// and ContentMove are single-value or not splittable — never appear
		// in mergeStructs in mergeable form.
		return false
	}

	// Splice item out of the linked list; a key entry moves to the merged item.
	if item.ParentSub != nil && item.Parent != nil && item.Parent.itemMap[*item.ParentSub] == item {
		item.Parent.itemMap[*item.ParentSub] = left
	}
	left.Right = item.Right
	if item.Right != nil {
		item.Right.Left = left
	}
	// item is absorbed into left and removed from the list. A marker still
	// pointing at item would be left dangling; rendered positions don't change,
	// but marker relocation on merge is Task 5's mergeWith concern, so clear all
	// markers here (always safe).
	if left.Parent != nil {
		left.Parent.clearMarkers()
	}

	// Remove item from its client's store slice. The report's encoded state
	// loses its header with its length prefix; a half the slice did not hold
	// was never in the state, which gains the content the run took in. Where
	// the run shares clocks with a struct the queue holds, whose merge into the
	// state may keep that one instead, nothing is taken off and what a cut
	// there can add is counted (overlapSlack).
	removed := merging.remove(item)
	if merging.state != nil {
		grown -= headerLen(item, 0)
		if !removed {
			grown += structLen(item, 0, true)
		}
		end := item.ID.Clock + item.Content.Len()
		if _, _, overlaps, _ := commitShare(merging.store, item.ID.Client, left.ID.Clock, end); overlaps {
			grown = max(grown, 0) + overlapSlack(item.ID.Client, end)
		}
		*merging.state += grown
	}
	return true
}

// scanMark is a conflict scan's mark on an item it passed: which scan of the
// transaction, and at which step of it (Item.integrate).
type scanMark struct{ scan, step uint32 }

// boundedApplyState is the scan and rollback state of one remote apply on a
// document with a scan bound.
type boundedApplyState struct {
	// scanLimit is the most a phase of the apply may add to the
	// transaction's scanned count, set as the apply begins
	// (beginRemoteApply), and 0 for no limit; scanFrom is scanned as the
	// phase began: the whole apply is one phase under a budget, and under a
	// bound the drain of the pending queue is a phase with an allowance of
	// its own (drainParked).
	scanLimit, scanFrom int
	scanMarks           map[*Item]scanMark
	scanSerial          uint32
	journal             *applyJournal
	rolledBack          bool
	// Guarded parking already keeps this optional state; local transactions
	// need no slice header for it.
	guardedNew []*Item
	// report is what the apply decoded and added, kept at the end of an
	// apply that will commit, and reportDue is whether the commit has a
	// report to make of it: the totals it also carries are read at the end
	// of the transaction, after the merges that decide them
	// (noteApplyReport, reportApply).
	report    ApplyReport
	reportDue bool
	// integrated is the apply's ApplyBudget.Integrated, kept at the end of
	// an apply that will commit (endRemoteApply) and called by the commit
	// once it has released the lock, before the observers (runIntegrated).
	integrated func()
	// heldMessages is the ApplyBudget.HeldMessages of an apply that failed.
	heldMessages func() []GuardedMessage
	// drainRefused is the apply's error when the document's apply check
	// refused what the drain landed and the drain was taken back while the
	// update stands, and checkPanic is what the check panicked with, raised
	// to the caller once the transaction has committed (checkDrain,
	// runCheck).
	drainRefused error
	checkPanic   any
	// drainTakenBack is whether a drain taken back on a document that
	// discards refused drains discarded what its fill released
	// (discardReleased), and the rest are what it discarded, what its scans
	// passed and the origins that parked what it discarded, which the apply
	// returns as a DrainDiscardedError (endRemoteApply).
	drainTakenBack                    bool
	discardedStructs, discardedRanges int
	drainScanned                      int
	discardedSenders                  []any
}

// beginBoundedApply returns txn's bounded apply state, made on first use.
func (txn *Transaction) beginBoundedApply() *boundedApplyState {
	if txn.boundedApply == nil {
		txn.boundedApply = &boundedApplyState{}
	}
	return txn.boundedApply
}

// applyJournal returns the journal of txn's bounded apply, or nil.
func (txn *Transaction) applyJournal() *applyJournal {
	if txn.boundedApply == nil {
		return nil
	}
	return txn.boundedApply.journal
}

func (txn *Transaction) newlyGuarded() []*Item {
	if txn.boundedApply == nil {
		return nil
	}
	return txn.boundedApply.guardedNew
}

// scanMarkMap returns the bounded apply's scan marks, made on first use.
func (state *boundedApplyState) scanMarkMap() map[*Item]scanMark {
	if state.scanMarks == nil {
		state.scanMarks = make(map[*Item]scanMark)
	}
	return state.scanMarks
}
