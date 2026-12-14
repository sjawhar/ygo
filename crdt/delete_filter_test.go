package crdt

import (
	"bytes"
	"reflect"
	"testing"
)

// Tests for SetDeleteFilter, which drops ranges of a remote update's delete
// set before the apply applies it, and for the ApplyView reads that name what
// an apply deleted and lead from an item ID to its subtree.

// filterFixture is a room's state, made by writers 1 ("abc" in text "t") and
// 2 ("xyz" in text "u"), and a page's update that deletes "b", "y" and "q",
// a character writer 3 wrote and the room has not received, so its deletion
// parks there.
func filterFixture(t *testing.T) (base, deletion []byte) {
	t.Helper()
	a := New(WithClientID(1), WithGC(false))
	at := a.GetText("t")
	a.Transact(func(tx *Transaction) { at.Insert(tx, 0, "abc", nil) })
	b := New(WithClientID(2), WithGC(false))
	bu := b.GetText("u")
	b.Transact(func(tx *Transaction) { bu.Insert(tx, 0, "xyz", nil) })
	c := New(WithClientID(3), WithGC(false))
	cv := c.GetText("v")
	c.Transact(func(tx *Transaction) { cv.Insert(tx, 0, "q", nil) })
	base, err := MergeUpdatesV1(EncodeStateAsUpdateV1(a, nil), EncodeStateAsUpdateV1(b, nil))
	if err != nil {
		t.Fatal(err)
	}
	withC, err := MergeUpdatesV1(base, EncodeStateAsUpdateV1(c, nil))
	if err != nil {
		t.Fatal(err)
	}
	deletion = pageEdit(t, withC, func(tx *Transaction) {
		tx.GetText("t").Delete(tx, 1, 1)
		tx.GetText("u").Delete(tx, 1, 1)
		tx.GetText("v").Delete(tx, 0, 1)
	})
	return base, deletion
}

// texts is what d's texts "t" and "u" read.
func texts(d *Doc) [2]string {
	return [2]string{d.GetText("t").ToString(), d.GetText("u").ToString()}
}

// idSetOf is s as a map of each client's ranges.
func idSetOf(s *IDSet) map[ClientID][]IDRange {
	if s == nil {
		return nil
	}
	out := make(map[ClientID][]IDRange)
	for _, c := range s.Clients() {
		out[c] = s.Ranges(c)
	}
	return out
}

// dropClients is a filter that drops the ranges of the clients named.
func dropClients(clients ...ClientID) func(any, *ApplyView, *IDSet) *IDSet {
	return func(_ any, _ *ApplyView, deletes *IDSet) *IDSet {
		drop := NewIDSet()
		for _, c := range clients {
			for _, r := range deletes.Ranges(c) {
				drop.Add(c, r.Clock, r.Len)
			}
		}
		return drop
	}
}

// The filter is handed the apply's origin and the update's delete set as
// decoded, and is not called for an update that deletes nothing.
func TestUnit_DeleteFilter_SeesTheUpdatesDecodedDeleteSet(t *testing.T) {
	base, deletion := filterFixture(t)
	var origins []any
	var seen []map[ClientID][]IDRange
	room := New(WithGC(false), WithDeleteFilter(func(o any, _ *ApplyView, deletes *IDSet) *IDSet {
		origins = append(origins, o)
		seen = append(seen, idSetOf(deletes))
		return nil
	}))
	judgedApply(t, room, base, "load")
	judgedApply(t, room, deletion, "page")
	want := map[ClientID][]IDRange{1: {{Clock: 1, Len: 1}}, 2: {{Clock: 1, Len: 1}}, 3: {{Clock: 0, Len: 1}}}
	if !reflect.DeepEqual(origins, []any{"page"}) || !reflect.DeepEqual(seen, []map[ClientID][]IDRange{want}) {
		t.Fatalf("the filter saw origins %v and delete sets %v, want one call from the page with %v", origins, seen, want)
	}
	if got := texts(room); got != [2]string{"ac", "xz"} || room.PendingStats().DeleteRanges != 1 {
		t.Fatalf("the room reads %v with %d parked ranges", got, room.PendingStats().DeleteRanges)
	}
}

// A range the filter drops is neither applied nor parked, and is in neither
// the commit's update nor what the apply check, the commit note and the
// outcome report; the ranges it keeps apply. ApplyView.DeleteSet is what the
// apply deleted. An apply the check refuses after a drop is not reported
// rewritten.
func TestUnit_DeleteFilter_ADroppedRangeIsNeitherAppliedNorParked(t *testing.T) {
	base, deletion := filterFixture(t)
	room := New(WithGC(false), WithDeleteFilter(dropClients(1, 3)))
	judgedApply(t, room, base, "load")
	var checked map[ClientID][]IDRange
	room.SetApplyCheck(func(_ any, v *ApplyView) error {
		checked = idSetOf(v.DeleteSet())
		return nil
	})
	room.SetCommitNote(func(_ *Transaction, v *ApplyView) any { return idSetOf(v.DeleteSet()) })
	var observed []byte
	room.OnUpdate(func(u []byte, _ any) { observed = u })
	log := room.OpenUpdateLog()
	defer log.Close()

	out, err := ApplyUpdateV1Outcome(room, deletion, "page")
	if err != nil {
		t.Fatal(err)
	}
	if got := texts(room); got != [2]string{"abc", "xz"} || room.PendingStats().DeleteRanges != 0 {
		t.Fatalf("the room reads %v with %d parked ranges, want only the kept range applied", got, room.PendingStats().DeleteRanges)
	}
	applied := map[ClientID][]IDRange{2: {{Clock: 1, Len: 1}}}
	_, rows := log.Drain()
	if !reflect.DeepEqual(checked, applied) || len(rows) != 1 || !reflect.DeepEqual(rows[0].Note, applied) || rows[0].Parked != nil {
		t.Fatalf("the check read %v and the log %+v, want %v deleted and nothing parked", checked, rows, applied)
	}
	if !out.Rewritten || out.Parked || !bytes.Equal(out.Integrated, observed) {
		t.Fatalf("the outcome is %+v, want rewritten, nothing parked and the commit's update", out)
	}
	replica := docOf(t, base)
	judgedApply(t, replica, observed, nil)
	if got := texts(replica); got != [2]string{"abc", "xz"} || replica.PendingStats().DeleteRanges != 0 {
		t.Fatalf("the commit's update leaves a replica reading %v with %d parked ranges", got, replica.PendingStats().DeleteRanges)
	}

	refusing := New(WithGC(false), WithDeleteFilter(dropClients(1, 3)))
	judgedApply(t, refusing, base, "load")
	refusing.SetApplyCheck(refuseEverything)
	out, err = ApplyUpdateV1Outcome(refusing, deletion, "page")
	requireCheckRefused(t, err, errCheckRefused)
	if out.Rewritten {
		t.Fatalf("a refused apply reports %+v", out)
	}
}

// A panic in the filter fails the apply before its delete set applies, and
// reaches the apply's caller once the transaction has committed: the
// document holds none of the update's deletions, judged or not, and takes
// the next apply.
func TestUnit_DeleteFilter_APanicIsRaisedOnceTheApplyCommits(t *testing.T) {
	base, deletion := filterFixture(t)
	for name, judged := range map[string]bool{"judged": true, "unbounded": false} {
		t.Run(name, func(t *testing.T) {
			room := New(WithGC(false), WithDeleteFilter(func(any, *ApplyView, *IDSet) *IDSet {
				panic("the test's filter panics")
			}))
			judgedApply(t, room, base, "load")
			if judged {
				room.SetApplyCheck(passEverything)
			}
			raised := func() (r any) {
				defer func() { r = recover() }()
				_ = ApplyUpdateV1(room, deletion, "page")
				return nil
			}()
			if raised != "the test's filter panics" {
				t.Fatalf("the apply raised %v", raised)
			}
			if got := texts(room); got != [2]string{"abc", "xyz"} || room.PendingStats().DeleteRanges != 0 {
				t.Fatalf("the room reads %v with %d parked ranges, want no deletion", got, room.PendingStats().DeleteRanges)
			}
			room.SetDeleteFilter(nil)
			judgedApply(t, room, deletion, "page")
			if got := texts(room); got != [2]string{"ac", "xz"} {
				t.Fatalf("the next apply left %v", got)
			}
		})
	}
}

// A filter that drops nothing - none, an empty set, or ranges the update does
// not delete - leaves the commit, the document and the outcome byte for byte
// as a document without a filter has them.
func TestUnit_DeleteFilter_DroppingNothingChangesNothing(t *testing.T) {
	base, deletion := filterFixture(t)
	outside := NewIDSet()
	outside.Add(1, 0, 1)
	outside.Add(9, 0, 5)
	apply := func(t *testing.T, opts ...DocOption) (update, state []byte, out ApplyOutcome) {
		t.Helper()
		d := New(append([]DocOption{WithClientID(7), WithGC(false)}, opts...)...)
		judgedApply(t, d, base, "load")
		d.OnUpdate(func(u []byte, _ any) { update = u })
		out, err := ApplyUpdateV1Outcome(d, deletion, "page")
		if err != nil {
			t.Fatal(err)
		}
		return update, EncodeStateAsUpdateV1(d, nil), out
	}
	wantUpdate, wantState, wantOut := apply(t)
	for name, drop := range map[string]*IDSet{"nil": nil, "empty": NewIDSet(), "outside the delete set": outside} {
		t.Run(name, func(t *testing.T) {
			update, state, out := apply(t, WithDeleteFilter(func(any, *ApplyView, *IDSet) *IDSet { return drop }))
			if !bytes.Equal(update, wantUpdate) || !bytes.Equal(state, wantState) || !reflect.DeepEqual(out, wantOut) || out.Rewritten {
				t.Fatalf("the filtered apply differs: outcome %+v, want %+v", out, wantOut)
			}
		})
	}
}

// A filter that drops only an origin's ranges leaves every other origin's
// apply whole.
func TestUnit_DeleteFilter_ADropForOneOriginLeavesAnotherOriginsApplyWhole(t *testing.T) {
	base, deletion := filterFixture(t)
	pagesOnly := func(o any, _ *ApplyView, deletes *IDSet) *IDSet {
		if o == "page" {
			return deletes
		}
		return nil
	}
	for origin, want := range map[string][2]string{"page": {"abc", "xyz"}, "catch-up": {"ac", "xz"}} {
		room := New(WithGC(false), WithDeleteFilter(pagesOnly))
		judgedApply(t, room, base, "load")
		judgedApply(t, room, deletion, origin)
		if got := texts(room); got != want {
			t.Fatalf("an apply from %q left %v, want %v", origin, got, want)
		}
	}
}

// From an item ID a filter finds the element the item holds, and the IDs of
// every item under it: its children, its attributes and their text. Dropping
// those IDs from a page's deletion of the element keeps the element whole,
// its attribute included.
func TestUnit_DeleteFilter_ADroppedSubtreeKeepsTheItemWhole(t *testing.T) {
	base := listItemBase(t)
	writer := docOf(t, base)
	itemID := firstListItem(t, writer).item.ID
	deletion := pageEdit(t, base, func(tx *Transaction) {
		tx.GetXmlFragment(repairRoot).Delete(tx, 0, 1)
	})
	var found, rooted, text bool
	room := New(WithGC(false), WithDeleteFilter(func(_ any, v *ApplyView, deletes *IDSet) *IDSet {
		typ, ok := v.TypeByID(itemID)
		if !ok {
			return nil
		}
		id, ok := v.ItemID(typ)
		found = ok && id == itemID && typ.(*YXmlElement).NodeName == "listItem"
		_, rooted = v.ItemID(typ.Parent())
		_, text = v.TypeByID(ID{Client: 1, Clock: 4})
		return IntersectIDSets(deletes, v.SubtreeIDs(typ))
	}))
	room.GetXmlFragment(repairRoot)
	judgedApply(t, room, base, "load")
	out, err := ApplyUpdateV1Outcome(room, deletion, "page")
	if err != nil {
		t.Fatal(err)
	}
	if !found || rooted || text {
		t.Fatalf("TypeByID and ItemID found the item: %t, an ID for the root: %t, a type for a text item: %t", found, rooted, text)
	}
	item := firstListItem(t, room)
	if checked, _ := item.GetAttribute("checked"); checked != "true" || item.ToXML() != firstListItem(t, writer).ToXML() || !out.Rewritten || out.Integrated != nil {
		t.Fatalf("the room holds %s, want %s, and the outcome %+v", item.ToXML(), firstListItem(t, writer).ToXML(), out)
	}
}

// DeletedChildren names the children of a type's sequence deleted before
// the view's transaction began, one ID a clock, in document order: a
// fragment's deleted element, a list item's deleted paragraphs, also once
// the GC has collected them, and each character of a deleted run of text
// with the format marks its deletion took out; not a keyed attribute's
// earlier value. A type the GC collected names nothing. In a remote apply's
// delete filter and repair a child the apply integrated is not named - one
// that arrived deleted from a sender whose GC collected it, or that was
// inserted into a type already deleted - nor one the apply deleted; Doc.View,
// tied to no transaction, names them once the apply has committed.
func TestUnit_ApplyView_DeletedChildren_NamesTheChildrenDeletedBeforeTheApply(t *testing.T) {
	w := New(WithClientID(1), WithGC(false))
	frag := w.GetXmlFragment(repairRoot)
	text := w.GetText("t")
	heading, item := NewYXmlElement("heading"), NewYXmlElement("listItem")
	paragraphs := []*YXmlElement{NewYXmlElement("paragraph"), NewYXmlElement("paragraph"), NewYXmlElement("paragraph")}
	w.Transact(func(tx *Transaction) {
		frag.InsertElement(tx, 0, heading)
		frag.InsertElement(tx, 1, item)
		item.SetAttribute(tx, "checked", "false")
		for i, child := range append(paragraphs, NewYXmlElement("bulletList")) {
			item.InsertElement(tx, i, child)
		}
		paragraphs[0].InsertText(tx, 0, NewYXmlText())
		text.Insert(tx, 0, "ab", nil)
		text.Insert(tx, 2, "c", Attributes{"bold": true})
	})
	early := EncodeStateAsUpdateV1(w, nil)
	headingID, itemID := heading.item.ID, item.item.ID
	p0, p1, p2 := paragraphs[0].item.ID, paragraphs[1].item.ID, paragraphs[2].item.ID
	pText := paragraphs[0].Children()[0].(*YXmlText).item.ID
	var textIDs []ID
	var kinds []string
	for it := text.start; it != nil; it = it.Right {
		kinds = append(kinds, reflect.TypeOf(it.Content).String())
		for clock := it.ID.Clock; clock < it.ID.Clock+it.Content.Len(); clock++ {
			textIDs = append(textIDs, ID{Client: 1, Clock: clock})
		}
	}
	if want := []string{"*crdt.ContentString", "*crdt.ContentFormat", "*crdt.ContentString", "*crdt.ContentFormat"}; !reflect.DeepEqual(kinds, want) || len(textIDs) != 5 {
		t.Fatalf("the text holds %v over %d clocks, want %v over 5", kinds, len(textIDs), want)
	}
	w.Transact(func(tx *Transaction) {
		item.SetAttribute(tx, "checked", "true")
		item.Delete(tx, 0, 2)
		frag.Delete(tx, 0, 1)
		text.Delete(tx, 0, 3)
	})
	base := EncodeStateAsUpdateV1(w, nil)

	page := New(WithClientID(2), WithGC(true))
	judgedApply(t, page, early, nil)
	sv := page.StateVector()
	var arrivedDeleted, intoDeleted ID
	page.Transact(func(tx *Transaction) {
		pageItem := tx.GetXmlFragment(repairRoot).Children()[1].(*YXmlElement)
		x := NewYXmlElement("paragraph")
		pageItem.InsertElement(tx, 3, x)
		arrivedDeleted = x.item.ID
		pageItem.Delete(tx, 3, 1)
		pageItem.Delete(tx, 2, 1)
		hardBreak := NewYXmlElement("hardBreak")
		pageItem.Children()[0].(*YXmlElement).InsertElement(tx, 1, hardBreak)
		intoDeleted = hardBreak.item.ID
	})
	frame := EncodeStateAsUpdateV1(page, sv)

	children := func(v *ApplyView, id ID) []ID {
		typ, ok := v.TypeByID(id)
		if !ok {
			return nil
		}
		return v.DeletedChildren(typ)
	}
	for _, gc := range []bool{false, true} {
		var inFilter, inRepair [2][]ID
		read := func(v *ApplyView) [2][]ID { return [2][]ID{children(v, itemID), children(v, p0)} }
		room := New(WithClientID(9), WithGC(gc),
			WithDeleteFilter(func(origin any, v *ApplyView, _ *IDSet) *IDSet {
				if origin == "page" {
					inFilter = read(v)
				}
				return nil
			}),
			WithApplyRepair(func(txn *Transaction, v *ApplyView) error {
				if txn.Origin == "page" {
					inRepair = read(v)
				}
				return nil
			}))
		judgedApply(t, room, early, "load")
		var firstParagraph SharedType
		room.View(func(v *ApplyView) { firstParagraph, _ = v.TypeByID(p0) })
		judgedApply(t, room, base, "load")
		if _, collected := room.store.Find(p0).Content.(*ContentDeleted); collected != gc {
			t.Fatalf("gc=%t: the first paragraph is collected: %t", gc, collected)
		}
		var underCollected []ID
		if !gc {
			underCollected = []ID{pText}
		}
		roomFrag, roomText := room.GetXmlFragment(repairRoot), room.GetText("t")
		var loaded [4][]ID
		room.View(func(v *ApplyView) {
			loaded = [4][]ID{v.DeletedChildren(roomFrag), v.DeletedChildren(roomText), children(v, itemID), v.DeletedChildren(firstParagraph)}
		})
		if want := [4][]ID{{headingID}, textIDs, {p0, p1}, underCollected}; !reflect.DeepEqual(loaded, want) {
			t.Fatalf("gc=%t: the fragment, text, list item and first paragraph name %v, want %v", gc, loaded, want)
		}

		judgedApply(t, room, frame, "page")
		if want := [2][]ID{{p0, p1}, underCollected}; !reflect.DeepEqual(inFilter, want) || !reflect.DeepEqual(inRepair, want) {
			t.Fatalf("gc=%t: the filter is told %v and the repair %v, want %v: nothing the apply brought or deleted", gc, inFilter, inRepair, want)
		}
		var after [2][]ID
		room.View(func(v *ApplyView) { after = [2][]ID{children(v, itemID), v.DeletedChildren(firstParagraph)} })
		wantAfter := [2][]ID{{p0, p1, p2, arrivedDeleted}, nil}
		if !gc {
			wantAfter[1] = []ID{pText, intoDeleted}
		}
		if !reflect.DeepEqual(after, wantAfter) {
			t.Fatalf("gc=%t: once the apply has committed the list item and first paragraph name %v, want %v", gc, after, wantAfter)
		}
	}
}
