package crdt

// WithDeleteFilter sets a filter of each remote V1 update's delete set. Once
// a remote apply has integrated its update's structs, and before it applies
// the update's delete set, the document calls fn under the write lock with
// the apply's origin, a view of the document as the structs left it, and the
// update's delete set as decoded, each client's ranges sorted and merged. fn
// returns the IDs to drop; nil, an empty set and IDs outside deletes drop
// nothing. The apply applies the rest of each range and parks none of a
// dropped clock, and ApplyUpdateV1Outcome reports the drop
// (ApplyOutcome.Rewritten).
//
// A dropped clock stays alive only if no deletion the apply keeps reaches
// it: deleting a type deletes everything under it, so a filter that keeps an
// item whole drops the deletions of the item's ancestors as well as those
// of its subtree (ApplyView.ItemID, ApplyView.SubtreeIDs). The update's
// sender still holds the deletions dropped, and a provider that relays the
// update as its sender sent it relays them too: in provider/websocket
// Server.RelayIntegratedOnly relays the commit, which holds none of them,
// instead - to the other peers, and to the sender as well when the apply's
// drain of the pending queue landed something - and
// Server.RelayRewrittenApplies, set with it, sends the commit to the sender
// too whenever the filter dropped a range of an apply that stood.
//
// fn is not called for an update that deletes nothing, nor for
// ApplyUpdateV2, and it runs for every remote V1 apply, bounded or not, so
// it selects by origin which applies to narrow. It owns deletes. It must not
// write to the document or call a method that takes the document's lock. A
// panic in fn fails the apply, which a journal takes back whole and an
// unbounded apply leaves with the structs it integrated, and reaches the
// caller once the transaction has committed, as a panic in the apply check
// does. Setting a filter does not make a document bounded.
func WithDeleteFilter(fn func(origin any, view *ApplyView, deletes *IDSet) *IDSet) DocOption {
	return func(d *Doc) { d.deleteFilter = fn }
}

// SetDeleteFilter sets the filter of WithDeleteFilter on a document already
// made, or with nil removes it. It takes the document lock, so it waits for
// an apply in flight, and the next apply reads the filter it sets.
func (d *Doc) SetDeleteFilter(fn func(origin any, view *ApplyView, deletes *IDSet) *IDSet) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.deleteFilter = fn
}

// filterDeletes hands the document's delete filter ds, the delete set txn's
// remote apply decoded, and returns ds without the clocks the filter drops,
// which ApplyUpdateV1Outcome's report keeps (ApplyOutcome.Rewritten).
func filterDeletes(txn *Transaction, ds DeleteSet) (kept DeleteSet, err error) {
	d := txn.doc
	view := newApplyView(d, txn, false)
	var drop *IDSet
	func() {
		defer view.state.expire()
		defer func() {
			if r := recover(); r != nil {
				txn.beginBoundedApply().checkPanic = r
				err = errApplyCallbackPanicked
			}
		}()
		drop = d.deleteFilter(txn.Origin, view, idSetOfDeletes(ds))
	}()
	if err != nil || drop == nil {
		return ds, err
	}
	kept, dropped := withoutIDs(ds, drop)
	if len(dropped.clients) > 0 && txn.outcome != nil {
		txn.outcome.Rewritten = true
		txn.outcome.dropped = dropped
	}
	return kept, nil
}

// withoutIDs splits ds into what drop leaves of it, in ds's client order,
// and the clocks drop takes out. A client drop names nothing of keeps its
// ranges as they are, and so does a range of no clocks.
func withoutIDs(ds DeleteSet, drop *IDSet) (kept, dropped DeleteSet) {
	kept = DeleteSet{clients: make(map[ClientID][]DeleteRange, len(ds.clients)), order: make([]ClientID, 0, len(ds.clients))}
	dropped = newDeleteSet()
	for _, client := range ds.orderedClients() {
		ranges := ds.clients[client]
		cut := drop.Ranges(client)
		if len(cut) == 0 {
			kept.clients[client] = ranges
			kept.order = append(kept.order, client)
			continue
		}
		var left []DeleteRange
		for _, r := range ranges {
			from, end := r.Clock, r.Clock+r.Len
			if r.Len == 0 {
				left = append(left, r)
				continue
			}
			for _, c := range cut {
				if c.Clock+c.Len <= from || c.Clock >= end {
					continue
				}
				if c.Clock > from {
					left = append(left, DeleteRange{Clock: from, Len: c.Clock - from})
				}
				to := min(end, c.Clock+c.Len)
				dropped.add(ID{Client: client, Clock: max(from, c.Clock)}, to-max(from, c.Clock))
				if from = to; from >= end {
					break
				}
			}
			if from < end {
				left = append(left, DeleteRange{Clock: from, Len: end - from})
			}
		}
		if len(left) > 0 {
			kept.clients[client] = left
			kept.order = append(kept.order, client)
		}
	}
	return kept, dropped
}

// covers is whether ds's ranges of client cover every clock in [from, to).
func (ds DeleteSet) covers(client ClientID, from, to uint64) bool {
	for from < to {
		next := from
		for _, r := range ds.clients[client] {
			if r.Clock <= from && from < r.Clock+r.Len {
				next = r.Clock + r.Len
				break
			}
		}
		if next == from {
			return false
		}
		from = next
	}
	return true
}

// idSetOfDeletes is ds as an IDSet, which sorts and merges each client's
// ranges.
func idSetOfDeletes(ds DeleteSet) *IDSet {
	out := NewIDSet()
	for client, ranges := range ds.clients {
		for _, r := range ranges {
			out.Add(client, r.Clock, r.Len)
		}
	}
	return out
}

// DeleteSet is what the view's transaction has deleted so far: in the apply
// check and in a delete filter, what the apply has deleted by then, cascades
// included; in an apply repair, also what the drain deleted; in a commit
// note, every deletion of the commit, the repair's included. A clock a
// delete filter dropped is not in it. It is nil in Doc.View, which is not
// tied to a transaction.
func (v *ApplyView) DeleteSet() *IDSet {
	v.liveDoc()
	txn := v.state.txn.Load()
	if txn == nil {
		return nil
	}
	return idSetOfDeletes(txn.deleteSet)
}

// ItemID is the ID of the item that holds t, a type nested in another type
// or in a map, and false for a root type, which no item holds.
func (v *ApplyView) ItemID(t SharedType) (ID, bool) {
	at := t.baseType()
	v.reads(at)
	if at.item == nil {
		return ID{}, false
	}
	return at.item.ID, true
}

// TypeByID is the shared type the item with ID id holds, as ChangedTypes
// names it, and false when the document's store holds no such item, or it
// holds content other than a type, or a type collected to a tombstone. A
// type deleted and not yet collected is returned: Deleted says whether it is.
func (v *ApplyView) TypeByID(id ID) (SharedType, bool) {
	item := v.liveDoc().store.Find(id)
	if item == nil {
		return nil, false
	}
	content, ok := item.Content.(*ContentType)
	if !ok || content.Type == nil {
		return nil, false
	}
	switch owner := content.Type.owner.(type) {
	case nil, *rawType:
		return nil, false
	default:
		return owner, true
	}
}

// SubtreeIDs is the IDs of the item that holds t, when one does, and of every
// item under t: its children, its attributes or map entries with their
// earlier values, the text of each, and the same under every type among
// them, deleted items included. Intersected with a delete filter's deletes,
// it is what a frame deletes of t's subtree.
func (v *ApplyView) SubtreeIDs(t SharedType) *IDSet {
	at := t.baseType()
	v.reads(at)
	out := NewIDSet()
	if at.item != nil {
		out.Add(at.item.ID.Client, at.item.ID.Clock, at.item.Content.Len())
	}
	// A type's keyed items share one list with its children, a key's
	// earlier values included (Item.integrate), so the list holds them all.
	pending := []*abstractType{at}
	for len(pending) > 0 {
		parent := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		for item := parent.start; item != nil; item = item.Right {
			out.Add(item.ID.Client, item.ID.Clock, item.Content.Len())
			if content, ok := item.Content.(*ContentType); ok && content.Type != nil {
				pending = append(pending, content.Type)
			}
		}
	}
	return out
}

// DeletedChildren is the IDs of t's children deleted before the view's
// transaction began, in document order: the items of t's sequence - an
// array's values, a text's characters, embeds and format marks, an XML
// fragment's or element's nodes - that are deleted, one ID for each clock,
// so a run of deleted characters names each character. The entries of a
// map and an element's attributes, with their earlier values, are not
// children and are not named. A child the GC collected (WithGC) is named
// while t is alive, as the GC keeps a collected child's IDs in t's
// sequence; under a type the GC collected there is no sequence left, and
// nothing is named.
//
// In the view of a remote apply - a delete filter, the apply check, the
// apply repair, a commit note - no child the apply's transaction integrated
// is named, also not one that arrived deleted, as from a sender whose GC
// collected it, or that was inserted into a type already deleted; nor is a
// child the transaction deleted, which DeleteSet names. Doc.View, tied to no
// transaction, names every deleted child.
func (v *ApplyView) DeletedChildren(t SharedType) []ID {
	at := t.baseType()
	v.reads(at)
	txn := v.state.txn.Load()
	var out []ID
	for item := at.start; item != nil; item = item.Right {
		if !item.Deleted || item.ParentSub != nil {
			continue
		}
		// The transaction's delete set holds every child it deleted, also
		// one it integrated deleted or into a deleted type.
		for clock, end := item.ID.Clock, item.ID.Clock+item.Content.Len(); clock < end; clock++ {
			if id := (ID{Client: item.ID.Client, Clock: clock}); txn == nil || !txn.deleteSet.IsDeleted(id) {
				out = append(out, id)
			}
		}
	}
	return out
}
