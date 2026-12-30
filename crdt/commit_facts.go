package crdt

import "bytes"

// SetCommitFacts makes each later commit keep what it inserted and deleted for
// its commit note (WithCommitNote), which reads them with
// ApplyView.EachCommittedInsert and ApplyView.EachCommittedDelete. It is off by
// default, and without a commit note it does nothing.
//
// It covers every transaction: local writes, remote applies whether or not the
// document judges them, guarded landings, the drains each of them runs, and
// format cleanups. The facts belong to that one transaction and are dropped
// when its note returns or panics. A refused apply or drain leaves none.
//
// A commit then pays for each item it inserted or deleted and a search for each
// range it deleted, and not for the size of the document. It takes the
// document's write lock.
func (d *Doc) SetCommitFacts(on bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.keepCommitFacts = on
}

// CommittedInsert is one item a commit integrated, as InsertedItem describes
// it. It covers the Len clocks from ID on. Parent is the type it was inserted
// under, nil for a root that no handle was opened for.
//
// Content and Values are the visit's own copies, which the callback may keep
// and change. A shared type or a subdocument is not copied: Type, Parent, and
// the type or document that Content holds are the document's own.
type CommittedInsert struct {
	InsertedItem
	Len    uint64
	Parent SharedType
}

// EachCommittedInsert calls visit for each item the commit integrated, in
// integration order, until visit returns false. Each clock is visited once,
// with the content as it was integrated, also where the same commit has since
// split, deleted or collected the item, or the writer has changed the value it
// inserted. Of an item the document already held the start of, only the rest is
// visited.
//
// Items that only parked are not visited. Nor is a GC struct, which has no
// parent and no content.
//
// It visits nothing outside a commit note, or where the document does not keep
// commit facts (Doc.SetCommitFacts). It panics once the view's callback has
// returned.
func (v *ApplyView) EachCommittedInsert(visit func(CommittedInsert) bool) {
	facts := v.commitFacts()
	if facts == nil {
		return
	}
	for _, kept := range facts.inserted {
		shown := CommittedInsert{InsertedItem: kept.InsertedItem, Len: kept.length, Parent: v.liveDoc().openedType(kept.parent)}
		shown.Content, shown.Values = ownContent(shown.Content, shown.Values)
		if !visit(shown) {
			return
		}
	}
}

// EachCommittedDelete calls visit for each item the commit deleted, in no
// promised order, until visit returns false. It shows what EachDeleted shows an
// apply check, for the whole commit: each clock once, in the commit that
// deleted it, with the content the document held as the transaction's function
// returned. Inserted is whether the same commit also inserted the item.
//
// A deletion that arrived before its target is shown by the commit that applies
// it, and never by one whose drain was refused. Content that arrived deleted is
// not shown.
//
// Content and Values are the visit's own copies, as CommittedInsert has them.
// It visits nothing outside a commit note, or where the document does not keep
// commit facts (Doc.SetCommitFacts). It panics once the view's callback has
// returned.
func (v *ApplyView) EachCommittedDelete(visit func(DeletedItem) bool) {
	facts := v.commitFacts()
	if facts == nil {
		return
	}
	for _, shown := range facts.deleted {
		shown.Content, shown.Values = ownContent(shown.Content, shown.Values)
		if !visit(shown) {
			return
		}
	}
}

// commitFacts is the facts of the commit v's note is of, or nil for any other
// view.
func (v *ApplyView) commitFacts() *commitFacts {
	v.liveDoc()
	txn := v.state.txn.Load()
	if !v.state.noting || txn == nil {
		return nil
	}
	return txn.facts()
}

// commitFacts is what one transaction inserted and deleted. A nil one, which
// every transaction has unless SetCommitFacts is on, keeps nothing.
type commitFacts struct {
	inserted     []insertedFact
	deleted      []DeletedItem
	deletesTaken bool
	// kept is false where a transaction has extras for something else only.
	kept bool
}

type insertedFact struct {
	InsertedItem
	length uint64
	parent *abstractType
}

func (txn *Transaction) facts() *commitFacts {
	if txn.extras == nil || !txn.extras.facts.kept {
		return nil
	}
	return &txn.extras.facts
}

func (f *commitFacts) noteInserted(item *Item, inserted InsertedItem) {
	if f != nil {
		// A local writer still holds the lists and maps it inserted, and can
		// change them before the commit.
		inserted.Content, inserted.Values = ownContent(inserted.Content, inserted.Values)
		f.inserted = append(f.inserted, insertedFact{inserted, item.Content.Len(), item.Parent})
	}
}

// insertions is the length forget takes f back to.
func (f *commitFacts) insertions() int {
	if f == nil {
		return 0
	}
	return len(f.inserted)
}

func (f *commitFacts) forget(kept int) {
	if f != nil {
		clear(f.inserted[kept:])
		f.inserted = f.inserted[:kept]
	}
}

// takeDeletes reads txn's deletions off the store before the commit merges the
// halves of split items and collects deleted content. A rollback has already
// taken its own out of the delete set by then.
func (f *commitFacts) takeDeletes(txn *Transaction) {
	if f == nil || f.deletesTaken {
		return
	}
	f.deletesTaken = true
	visitDeleted(txn, txn.deleteSet, txn.beforeState, func(item DeletedItem) bool {
		item.Content = contentHeader(item.Content)
		f.deleted = append(f.deleted, item)
		return true
	})
}

// openedType is the shared type a handle was opened for at t, or nil. A root
// opened after t was named has replaced t (upgradeRawType).
func (d *Doc) openedType(t *abstractType) SharedType {
	raw, unopened := t.owner.(*rawType)
	if !unopened {
		return t.owner
	}
	if t.item == nil {
		if root, held := d.share[raw.name]; held {
			if _, unopened := root.(*rawType); !unopened {
				return root
			}
		}
	}
	return nil
}

// ownContent copies the parts of an item's content and values that a caller
// could change.
func ownContent(content any, values []any) (any, []any) {
	if len(values) > 0 {
		values = copyVals(values)
		return values[len(values)-1], values
	}
	switch c := content.(type) {
	case *ContentString, *ContentDeleted, *ContentBinary:
		return c.(Content).Copy(), values
	case *ContentAny:
		return &ContentAny{copyVals(c.Vals)}, values
	case *ContentJSON:
		return &ContentJSON{copyVals(c.Vals)}, values
	case *ContentEmbed:
		return &ContentEmbed{copyVal(c.Val)}, values
	case *ContentFormat:
		return &ContentFormat{Key: c.Key, Val: copyVal(c.Val)}, values
	case *ContentMove:
		own := *c
		if c.Target != nil {
			target := *c.Target
			own.Target = &target
		}
		return &own, values
	case *ContentType:
		// Its Copy, and ContentDoc's, would make a new type.
		return &ContentType{c.Type}, values
	case *ContentDoc:
		return &ContentDoc{c.Doc}, values
	}
	return content, values
}

func copyVals(vals []any) []any {
	own := make([]any, len(vals))
	for i, v := range vals {
		own[i] = copyVal(v)
	}
	return own
}

// copyVal copies v, whose mutable parts are the lists, maps and bytes that a
// lib0 Any or JSON value can hold.
func copyVal(v any) any {
	switch v := v.(type) {
	case []any:
		return copyVals(v)
	case map[string]any:
		own := make(map[string]any, len(v))
		for key, member := range v {
			own[key] = copyVal(member)
		}
		return own
	case []byte:
		return bytes.Clone(v)
	}
	return v
}
