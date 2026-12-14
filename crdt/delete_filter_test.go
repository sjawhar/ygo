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

// DeletedChildren names the deleted children of a type's sequence, one ID a
// clock: the paragraphs a writer deleted, also once the GC has collected
// them, each character of a deleted run of text, and not a keyed
// attribute's earlier value. In a delete filter a child the update deletes
// is not deleted yet, so it is not named; once the apply has committed it
// is.
func TestUnit_ApplyView_DeletedChildren_NamesATypesDeletedChildren(t *testing.T) {
	w := New(WithClientID(1), WithGC(false))
	frag := w.GetXmlFragment(repairRoot)
	text := w.GetText("t")
	item := NewYXmlElement("listItem")
	w.Transact(func(tx *Transaction) {
		frag.InsertElement(tx, 0, item)
		item.SetAttribute(tx, "checked", "false")
		for i, name := range []string{"paragraph", "paragraph", "paragraph", "bulletList"} {
			item.InsertElement(tx, i, NewYXmlElement(name))
		}
		text.Insert(tx, 0, "abc", nil)
	})
	itemID, textID := item.item.ID, text.start.ID
	var children []ID
	for _, child := range item.Children() {
		children = append(children, child.(*YXmlElement).item.ID)
	}
	w.Transact(func(tx *Transaction) {
		item.SetAttribute(tx, "checked", "true")
		item.Delete(tx, 0, 2)
		text.Delete(tx, 0, 2)
	})
	base := EncodeStateAsUpdateV1(w, nil)
	deletion := pageEdit(t, base, func(tx *Transaction) {
		tx.GetXmlFragment(repairRoot).Children()[0].(*YXmlElement).Delete(tx, 0, 1)
	})
	deletedChildren := func(v *ApplyView) []ID {
		typ, ok := v.TypeByID(itemID)
		if !ok {
			t.Fatal("the view finds no list item")
		}
		return v.DeletedChildren(typ)
	}
	wantText := []ID{textID, {Client: 1, Clock: textID.Clock + 1}}
	for _, gc := range []bool{false, true} {
		var inFilter []ID
		room := New(WithClientID(9), WithGC(gc), WithDeleteFilter(func(_ any, v *ApplyView, _ *IDSet) *IDSet {
			inFilter = deletedChildren(v)
			return nil
		}))
		judgedApply(t, room, base, "load")
		if _, collected := room.store.Find(children[0]).Content.(*ContentDeleted); collected != gc {
			t.Fatalf("gc=%t: the first paragraph is collected: %t", gc, collected)
		}
		var loaded, deletedText []ID
		roomText := room.GetText("t")
		room.View(func(v *ApplyView) {
			loaded, deletedText = deletedChildren(v), v.DeletedChildren(roomText)
		})
		if !reflect.DeepEqual(loaded, children[:2]) || !reflect.DeepEqual(deletedText, wantText) {
			t.Fatalf("gc=%t: the deleted children are %v of the list item and %v of the text, want the two paragraphs %v and the characters %v",
				gc, loaded, deletedText, children[:2], wantText)
		}
		judgedApply(t, room, deletion, "page")
		var after []ID
		room.View(func(v *ApplyView) { after = deletedChildren(v) })
		if !reflect.DeepEqual(inFilter, children[:2]) || !reflect.DeepEqual(after, children[:3]) {
			t.Fatalf("gc=%t: the filter is told %v and the view after the apply %v, want %v and %v", gc, inFilter, after, children[:2], children[:3])
		}
	}
}
