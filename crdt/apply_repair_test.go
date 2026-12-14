package crdt

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

// Tests for SetApplyRepair: a repair that writes in a remote apply's own
// transaction, after the apply's drain and check, and commits with it.

const repairRoot = "doc"

var errRepairFailed = errors.New("the test's repair fails")

// listItemBase is the update of a writer (client 1) whose fragment holds one
// list item: a paragraph reading "p", then a nested list.
func listItemBase(t *testing.T) []byte {
	t.Helper()
	w := New(WithClientID(1), WithGC(false))
	frag := w.GetXmlFragment(repairRoot)
	w.Transact(func(tx *Transaction) {
		item := NewYXmlElement("listItem")
		frag.InsertElement(tx, 0, item)
		item.SetAttribute(tx, "checked", "true")
		p := NewYXmlElement("paragraph")
		item.InsertElement(tx, 0, p)
		text := NewYXmlText()
		p.InsertText(tx, 0, text)
		text.Insert(tx, 0, "p", nil)
		item.InsertElement(tx, 1, NewYXmlElement("bulletList"))
	})
	return EncodeStateAsUpdateV1(w, nil)
}

// docOf is a document holding updates.
func docOf(t *testing.T, updates ...[]byte) *Doc {
	t.Helper()
	d := New(WithGC(false))
	for _, u := range updates {
		judgedApply(t, d, u, nil)
	}
	return d
}

// pageEdit is the update a page (client 2) holding base makes with edit,
// which reads the page's roots through tx.
func pageEdit(t *testing.T, base []byte, edit func(tx *Transaction)) []byte {
	t.Helper()
	page := New(WithClientID(2), WithGC(false))
	judgedApply(t, page, base, nil)
	sv := page.StateVector()
	page.Transact(edit)
	return EncodeStateAsUpdateV1(page, sv)
}

// paragraphDeletion is a page's update deleting the list item's paragraph,
// which leaves the nested list the item's first child.
func paragraphDeletion(t *testing.T, base []byte) []byte {
	t.Helper()
	return pageEdit(t, base, func(tx *Transaction) {
		tx.GetXmlFragment(repairRoot).Children()[0].(*YXmlElement).Delete(tx, 0, 1)
	})
}

func firstListItem(t *testing.T, d *Doc) *YXmlElement {
	t.Helper()
	children := d.GetXmlFragment(repairRoot).Children()
	if len(children) == 0 {
		t.Fatal("the fragment holds no list item")
	}
	item, ok := children[0].(*YXmlElement)
	if !ok || item.NodeName != "listItem" {
		t.Fatalf("the fragment's first child is %T", children[0])
	}
	return item
}

// listItemShape is the node name of each child of d's list item, and the ID
// of the item that holds each child.
func listItemShape(t *testing.T, d *Doc) (names []string, ids []ID) {
	t.Helper()
	for _, child := range firstListItem(t, d).Children() {
		el, ok := child.(*YXmlElement)
		if !ok {
			t.Fatalf("a list item child is %T", child)
		}
		names = append(names, el.NodeName)
		ids = append(ids, el.item.ID)
	}
	return names, ids
}

// leadingParagraph is a repair that inserts an empty paragraph at the start
// of each list item the apply changed whose first child is not a paragraph,
// counting its calls.
func leadingParagraph(calls *int) func(*Transaction, *ApplyView) error {
	return func(txn *Transaction, view *ApplyView) error {
		*calls++
		for _, changed := range view.ChangedTypes() {
			item, ok := changed.(*YXmlElement)
			if !ok || item.NodeName != "listItem" || view.Deleted(item) {
				continue
			}
			if children := view.XMLChildren(item); len(children) > 0 {
				if first, ok := children[0].(*YXmlElement); ok && first.NodeName == "paragraph" {
					continue
				}
			}
			item.InsertElement(txn, 0, NewYXmlElement("paragraph"))
		}
		return nil
	}
}

// failingRepair is leadingParagraph that returns errRepairFailed once it has
// written.
func failingRepair(txn *Transaction, view *ApplyView) error {
	if err := leadingParagraph(new(int))(txn, view); err != nil {
		return err
	}
	return errRepairFailed
}

var repairedShape = []string{"paragraph", "bulletList"}

// requireRepaired requires d's list item to read as repaired: a paragraph
// written by another client than the writer's, then the nested list, which
// keeps the item ID it was written with.
func requireRepaired(t *testing.T, label string, d *Doc, nested ID) {
	t.Helper()
	names, ids := listItemShape(t, d)
	if !reflect.DeepEqual(names, repairedShape) {
		t.Fatalf("%s: the list item holds %v, want %v", label, names, repairedShape)
	}
	if ids[0].Client == 1 || ids[1] != nested {
		t.Fatalf("%s: the list item's children are %v, want a new paragraph and the nested list %v", label, ids, nested)
	}
}

// Every remote apply's commit carries what the repair wrote in it: the
// update the OnUpdate observers are handed, the row of the open update log,
// ApplyOutcome.Integrated, and what the commit note reads. A copy of the
// document before the apply that applies the commit's update holds the
// repaired item, its nested list under the same item ID.
func TestUnit_ApplyRepair_TheRepairCommitsWithTheApply(t *testing.T) {
	base := listItemBase(t)
	deletion := paragraphDeletion(t, base)
	_, ids := listItemShape(t, docOf(t, base))
	nested := ids[1]
	for _, tc := range []struct {
		name   string
		judged bool
		origin any
		apply  func(d *Doc, u []byte, origin any) (integrated []byte, rewritten bool, err error)
	}{
		{"ApplyUpdateV1 on an unbounded document", false, "page", func(d *Doc, u []byte, o any) ([]byte, bool, error) {
			return nil, false, ApplyUpdateV1(d, u, o)
		}},
		{"ApplyUpdateV1 of an unjudged origin on a judged document", true, "catch-up", func(d *Doc, u []byte, o any) ([]byte, bool, error) {
			return nil, false, ApplyUpdateV1(d, u, o)
		}},
		{"ApplyUpdateV1Held of a judged origin", true, "page", func(d *Doc, u []byte, o any) ([]byte, bool, error) {
			_, _, err := ApplyUpdateV1Held(d, u, o)
			return nil, false, err
		}},
		{"ApplyUpdateV1Outcome of a judged origin", true, "page", func(d *Doc, u []byte, o any) ([]byte, bool, error) {
			out, err := ApplyUpdateV1Outcome(d, u, o)
			return out.Integrated, out.Rewritten, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			var deleted map[ClientID][]IDRange
			repair := leadingParagraph(&calls)
			room := New(WithGC(false), WithApplyRepair(func(txn *Transaction, v *ApplyView) error {
				deleted = idSetOf(v.DeleteSet())
				return repair(txn, v)
			}))
			frag := room.GetXmlFragment(repairRoot)
			if tc.judged {
				room.SetApplyCheck(passEverything)
				room.SetJudgedOrigins(func(o any) bool { return o == "page" })
			}
			judgedApply(t, room, base, "load")
			calls = 0
			room.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
				var names []string
				item := v.XMLChildren(frag)[0].(*YXmlElement)
				for _, child := range v.XMLChildren(item) {
					names = append(names, child.(*YXmlElement).NodeName)
				}
				return names
			})
			var observed []byte
			room.OnUpdate(func(u []byte, o any) {
				if o == tc.origin {
					observed = u
				}
			})
			log := room.OpenUpdateLog()
			defer log.Close()

			client := room.ClientID()
			integrated, rewritten, err := tc.apply(room, deletion, tc.origin)
			if err != nil {
				t.Fatal(err)
			}
			if calls != 1 {
				t.Fatalf("the repair ran %d times, want once", calls)
			}
			// The paragraph (1:2), its text (1:3) and the text's "p" (1:4).
			if want := map[ClientID][]IDRange{1: {{Clock: 2, Len: 3}}}; !reflect.DeepEqual(deleted, want) {
				t.Fatalf("the repair read %v deleted, want %v", deleted, want)
			}
			if room.ClientID() == client {
				t.Fatal("the room kept its client ID after a commit its repair wrote in")
			}
			requireRepaired(t, "the room", room, nested)
			_, rows := log.Drain()
			if len(rows) != 1 || !bytes.Equal(rows[0].Update, observed) {
				t.Fatalf("the log holds %d rows, want one carrying the observed update", len(rows))
			}
			if !reflect.DeepEqual(rows[0].Note, repairedShape) {
				t.Fatalf("the commit note read %v, want %v", rows[0].Note, repairedShape)
			}
			if integrated != nil || rewritten {
				if !bytes.Equal(integrated, observed) || !rewritten {
					t.Fatalf("the outcome's Integrated is not the observed update, or Rewritten is %t", rewritten)
				}
			}
			replica := docOf(t, base)
			judgedApply(t, replica, observed, nil)
			requireRepaired(t, "a replica of the commit", replica, nested)
		})
	}
}

// A guarded landing that lands a list item with no leading paragraph is
// repaired in the landing's own commit, which OnGuardedCommit and the update
// log are handed, and the landing reports it (GuardedLanding.Rewritten).
func TestUnit_ApplyRepair_AGuardedLandingCommitsItsRepair(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	frag := w.GetXmlFragment(repairRoot)
	w.Transact(func(tx *Transaction) { frag.InsertElement(tx, 0, NewYXmlElement("heading")) })
	p := EncodeStateAsUpdateV1(w, nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) {
		item := NewYXmlElement("listItem")
		frag.InsertElement(tx, 0, item)
		item.InsertElement(tx, 0, NewYXmlElement("bulletList"))
	})
	u := EncodeStateAsUpdateV1(w, sv)
	_, ids := listItemShape(t, docOf(t, p, u))
	nested := ids[0]

	calls := 0
	room := newJudgedParkingDoc()
	room.GetXmlFragment(repairRoot)
	room.SetApplyRepair(leadingParagraph(&calls))
	judgedApply(t, room, u, "page")
	if s := room.PendingStats(); s.Guarded != 2 {
		t.Fatalf("the page's list item is not guarded: %+v", s)
	}
	var landed []byte
	var landing *GuardedLanding
	room.OnGuardedCommit(func(update []byte, origin any) { landed, landing = update, origin.(*GuardedLanding) })
	log := room.OpenUpdateLog()
	defer log.Close()

	judgedApply(t, room, p, "load")
	if calls != 2 {
		t.Fatalf("the repair ran %d times, want once for the supply and once for the landing", calls)
	}
	requireRepaired(t, "the room", room, nested)
	if landing == nil || !landing.Rewritten {
		t.Fatalf("the landing %+v does not report the repair's write", landing)
	}
	_, rows := log.Drain()
	if len(rows) != 2 {
		t.Fatalf("the log holds %d rows, want the supply's and the landing's", len(rows))
	}
	if _, ok := rows[1].Origin.(*GuardedLanding); !ok || !bytes.Equal(rows[1].Update, landed) {
		t.Fatalf("the second row's origin is %T, or its update is not the landing's", rows[1].Origin)
	}
	replica := docOf(t, p)
	judgedApply(t, replica, landed, nil)
	requireRepaired(t, "a replica of the landing", replica, nested)
}

// The repair runs only where a remote apply stood and changed the document,
// and once there: not for a local transaction, a refused apply, an apply of
// what the document holds or one that only parks, and its own writes do not
// run it again. An apply it writes nothing in is not reported rewritten.
func TestUnit_ApplyRepair_OnlyARemoteApplyThatChangedTheDocumentRunsIt(t *testing.T) {
	base := listItemBase(t)
	deletion := paragraphDeletion(t, base)

	localCalls := 0
	local := New(WithGC(false), WithApplyRepair(leadingParagraph(&localCalls)))
	judgedApply(t, local, base, "load")
	localCalls = 0
	item := firstListItem(t, local)
	local.Transact(func(tx *Transaction) { item.Delete(tx, 0, 1) })
	if names, _ := listItemShape(t, local); localCalls != 0 || !reflect.DeepEqual(names, []string{"bulletList"}) {
		t.Fatalf("a local transaction ran the repair %d times and left %v", localCalls, names)
	}

	calls := 0
	room := New(WithGC(false), WithApplyRepair(leadingParagraph(&calls)))
	room.SetApplyCheck(func(o any, _ *ApplyView) error {
		if o == "refused" {
			return errCheckRefused
		}
		return nil
	})
	judgedApply(t, room, base, "load")
	calls = 0
	requireCheckRefused(t, ApplyUpdateV1(room, deletion, "refused"), errCheckRefused)
	if names, _ := listItemShape(t, room); calls != 0 || !reflect.DeepEqual(names, repairedShape) {
		t.Fatalf("a refused apply ran the repair %d times and left %v", calls, names)
	}
	if names, ids := listItemShape(t, room); ids[0].Client != 1 {
		t.Fatalf("a refused apply left %v %v", names, ids)
	}

	judgedApply(t, room, deletion, "page")
	if calls != 1 {
		t.Fatalf("the apply that stood ran the repair %d times, want once", calls)
	}
	judgedApply(t, room, deletion, "page")
	z := outcomeWriter{New(WithClientID(3))}
	z.insert(0, "a")
	judgedApply(t, room, z.insert(1, "b"), "page")
	if s := room.PendingStats(); calls != 1 || s.Items != 1 {
		t.Fatalf("an apply of what the room holds or one that parks ran the repair: %d calls, pending %+v", calls, s)
	}

	out, err := ApplyUpdateV1Outcome(room, outcomeWriter{New(WithClientID(4))}.insert(0, "q"), "page")
	if err != nil || calls != 2 || out.Rewritten {
		t.Fatalf("an apply the repair wrote nothing in: calls %d, Rewritten %t, err %v", calls, out.Rewritten, err)
	}
}

// On a judged apply an error of the repair refuses the whole apply as a
// refusal of the apply check does: the repair's writes, the update and what
// its drain of the pending queue landed are taken back, no observer runs and
// no log row is written, and the queue stays parked whole, so the same frame
// lands it once the repair succeeds.
func TestUnit_ApplyRepair_AnErrorRefusesAJudgedApplyWithItsWritesAndItsDrain(t *testing.T) {
	base := listItemBase(t)
	deletion := paragraphDeletion(t, base)
	_, ids := listItemShape(t, docOf(t, base))
	nested := ids[1]
	z := outcomeWriter{New(WithClientID(3))}
	z1 := z.insert(0, "a")
	z2 := z.insert(1, "b")
	frame, err := MergeUpdatesV1(deletion, z1)
	if err != nil {
		t.Fatal(err)
	}

	room := New(WithGC(false))
	judgedApply(t, room, base, "load")
	judgedApply(t, room, z2, "load")
	room.SetApplyCheck(passEverything)
	room.SetJudgedOrigins(func(o any) bool { return o == "page" })
	room.SetApplyRepair(failingRepair)
	fired := firedOn(room)
	before, client := EncodeStateAsUpdateV1(room, nil), room.ClientID()
	log := room.OpenUpdateLog()
	defer log.Close()

	out, err := ApplyUpdateV1Outcome(room, frame, "page")
	var refused *RefusedUpdateError
	if !errors.As(err, &refused) || !errors.Is(err, ErrApplyRepair) || !errors.Is(err, errRepairFailed) {
		t.Fatalf("the apply returned %v, want a RefusedUpdateError wrapping ErrApplyRepair and the repair's error", err)
	}
	if out.Drained || out.Rewritten || out.Integrated != nil {
		t.Fatalf("the refused apply reports %+v, want nothing drained, rewritten or integrated", out)
	}
	if !bytes.Equal(before, EncodeStateAsUpdateV1(room, nil)) || room.ClientID() != client {
		t.Fatal("the refused apply changed the document or its client ID")
	}
	if _, rows := log.Drain(); *fired != 0 || len(rows) != 0 {
		t.Fatalf("the refused apply fired %d observers and logged %d rows", *fired, len(rows))
	}
	if s := room.PendingStats(); s.Items != 1 || room.GetText("t").ToString() != "" {
		t.Fatalf("the queue is %+v and the text reads %q", s, room.GetText("t").ToString())
	}

	room.SetApplyRepair(leadingParagraph(new(int)))
	judgedApply(t, room, frame, "page")
	if got := room.GetText("t").ToString(); got != "ab" {
		t.Fatalf("the frame's drain landed %q, want %q", got, "ab")
	}
	requireRepaired(t, "the room", room, nested)
}

// A repair's error after a drain that set the map key the repair sets too
// leaves the key on the item it held as the apply began, not on the one the
// taken-back drain landed, and the drain that lands it later gives the key
// the value a replica of the same updates reads.
func TestUnit_ApplyRepair_AnErrorAfterADrainRestoresAKeyBothSet(t *testing.T) {
	o := New(WithClientID(4), WithGC(false))
	om := o.GetMap("m")
	o.Transact(func(tx *Transaction) { om.Set(tx, "k", "orig") })
	orig := EncodeStateAsUpdateV1(o, nil)
	z := seeded(t, 3, orig)
	zt, zm := z.GetText("t"), z.GetMap("m")
	sv := z.StateVector()
	z.Transact(func(tx *Transaction) { zt.Insert(tx, 0, "a", nil) })
	z1 := EncodeStateAsUpdateV1(z, sv)
	sv = z.StateVector()
	z.Transact(func(tx *Transaction) { zm.Set(tx, "k", "drained") })
	z2 := EncodeStateAsUpdateV1(z, sv)

	room := New(WithGC(false))
	rm := room.GetMap("m")
	judgedApply(t, room, orig, "load")
	judgedApply(t, room, z2, "load")
	room.SetApplyCheck(passEverything)
	room.SetJudgedOrigins(func(o any) bool { return o == "page" })
	room.SetApplyRepair(func(txn *Transaction, _ *ApplyView) error {
		rm.Set(txn, "k", "repaired")
		return errRepairFailed
	})
	before, held := EncodeStateAsUpdateV1(room, nil), rm.itemMap["k"]
	if err := ApplyUpdateV1(room, z1, "page"); !errors.Is(err, ErrApplyRepair) {
		t.Fatalf("the apply returned %v, want the repair's error", err)
	}
	if rm.itemMap["k"] != held || !bytes.Equal(before, EncodeStateAsUpdateV1(room, nil)) {
		t.Fatalf("after the refusal the key is on %v, want %v, and the document as it was", rm.itemMap["k"].ID, held.ID)
	}

	room.SetApplyRepair(nil)
	judgedApply(t, room, z1, "page")
	want, _ := applyAll(t, orig, z1, z2).GetMap("m").Get("k")
	if v, _ := rm.Get("k"); v != want || rm.itemMap["k"].ID != (ID{Client: 3, Clock: 1}) {
		t.Fatalf("after the retry the key reads %v on %v, want %v on 3:1", v, rm.itemMap["k"].ID, want)
	}
}

// A repair's error after a drain that changed a text's formatting flags,
// which the repair changes too, gives the text the flags it had as the apply
// began, so a plain text does not stay on the formatting path.
func TestUnit_ApplyRepair_AnErrorAfterADrainRestoresFormattingBothChanged(t *testing.T) {
	o := New(WithClientID(4), WithGC(false))
	ot := o.GetText("t")
	o.Transact(func(tx *Transaction) { ot.Insert(tx, 0, "x", nil) })
	plain := EncodeStateAsUpdateV1(o, nil)
	z := seeded(t, 3, plain)
	zt, zu := z.GetText("t"), z.GetText("u")
	sv := z.StateVector()
	z.Transact(func(tx *Transaction) { zu.Insert(tx, 0, "a", nil) })
	z1 := EncodeStateAsUpdateV1(z, sv)
	sv = z.StateVector()
	z.Transact(func(tx *Transaction) { zt.Insert(tx, 0, "b", Attributes{"bold": true}) })
	z2 := EncodeStateAsUpdateV1(z, sv)

	room := New(WithGC(false))
	rt := room.GetText("t")
	judgedApply(t, room, plain, "load")
	judgedApply(t, room, z2, "load")
	room.SetApplyCheck(passEverything)
	room.SetJudgedOrigins(func(o any) bool { return o == "page" })
	room.SetApplyRepair(func(txn *Transaction, _ *ApplyView) error {
		rt.Format(txn, 0, 2, Attributes{"italic": true})
		return errRepairFailed
	})
	flags := fmtFlags{rt.hasFormatting, rt.cleanFormatting, rt.fmtGen}
	before := EncodeStateAsUpdateV1(room, nil)
	if err := ApplyUpdateV1(room, z1, "page"); !errors.Is(err, ErrApplyRepair) {
		t.Fatalf("the apply returned %v, want the repair's error", err)
	}
	if got := (fmtFlags{rt.hasFormatting, rt.cleanFormatting, rt.fmtGen}); got != flags || !bytes.Equal(before, EncodeStateAsUpdateV1(room, nil)) {
		t.Fatalf("after the refusal the text's formatting flags are %+v, want %+v, and the document as it was", got, flags)
	}
}

// A repair's error on an unbounded apply after it deleted a move whose
// target has not arrived takes the deletion back with the move's wait for
// that target, so the move resolves when the target arrives, as on a
// replica that never saw the repair.
func TestUnit_ApplyRepair_AnErrorOnAnUnboundedApplyKeepsAMoveItDeletedWaiting(t *testing.T) {
	base := New(WithClientID(30), WithGC(false))
	ba := base.GetArray("a")
	base.Transact(func(tx *Transaction) { ba.Push(tx, []any{"p"}) })
	ps := EncodeStateAsUpdateV1(base, nil)
	w := seeded(t, 10, ps)
	wa := w.GetArray("a")
	w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"a", "b"}) })
	whole := EncodeStateAsUpdateV1(w, StateVector{30: 1})
	m := seeded(t, 20, ps, whole)
	sv := m.StateVector()
	ma := m.GetArray("a")
	m.Transact(func(tx *Transaction) { ma.Move(tx, 1, 0) })
	move := EncodeStateAsUpdateV1(m, sv)

	room := New(WithGC(false))
	ra := room.GetArray("a")
	judgedApply(t, room, ps, "load")
	judgedApply(t, room, move, "load") // integrated, its target pending
	room.SetApplyRepair(func(txn *Transaction, _ *ApplyView) error {
		room.store.Find(ID{Client: 20, Clock: 0}).delete(txn)
		return errRepairFailed
	})
	if err := ApplyUpdateV1(room, outcomeWriter{New(WithClientID(40))}.insert(0, "q"), "catch-up"); !errors.Is(err, ErrApplyRepair) {
		t.Fatalf("the apply returned %v, want the repair's error", err)
	}
	room.SetApplyRepair(nil)
	judgedApply(t, room, whole, "load")
	want := applyAll(t, ps, move, whole).GetArray("a").ToSlice()
	if got := ra.ToSlice(); !reflect.DeepEqual(got, want) {
		t.Fatalf("once the target arrived the array reads %v, want %v", got, want)
	}
	requireDrainLinksSound(t, room)
}

// A repair's error on the drain a guarded landing runs after it takes back
// that drain alone, as a drain the apply check refuses: the landing and what
// it won stand, among them a move whose target it supplied, and the move the
// drain landed is parked again. The repair runs once for the supply, once
// for the landing and once for the landing's drain.
func TestUnit_ApplyRepair_AnErrorInALandingsDrainTakesBackOnlyThatDrain(t *testing.T) {
	base := New(WithClientID(30), WithGC(false))
	ba := base.GetArray("a")
	base.Transact(func(tx *Transaction) { ba.Push(tx, []any{"p"}) })
	ps := EncodeStateAsUpdateV1(base, nil)
	w := seeded(t, 10, ps)
	wa, wm := w.GetArray("a"), w.GetMap("m")
	w.Transact(func(tx *Transaction) { wm.Set(tx, "z", 1) })
	z := EncodeStateAsUpdateV1(w, StateVector{30: 1})
	w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"a"}) })
	w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"b"}) })
	ab := EncodeStateAsUpdateV1(w, StateVector{30: 1, 10: 1})
	whole := EncodeStateAsUpdateV1(w, StateVector{30: 1})
	mover := func(client ClientID, from, to int) []byte {
		m := seeded(t, client, ps, whole)
		sv := m.StateVector()
		ma := m.GetArray("a")
		m.Transact(func(tx *Transaction) { ma.Move(tx, from, to) })
		return EncodeStateAsUpdateV1(m, sv)
	}
	m1 := mover(20, 1, 0) // a to the front: [a p b]
	m2 := mover(15, 1, 3) // a to the end, and 15 beats 20: [p b a]

	d := trustedDrainDoc(true)
	da := d.GetArray("a")
	judgedApply(t, d, ps, "trusted")
	judgedApply(t, d, m1, "trusted") // integrated, its target pending
	judgedApply(t, d, m2, "trusted") // parked behind b
	judgedApply(t, d, ab, "page")    // guarded behind z
	var drains []bool
	d.SetApplyRepair(func(txn *Transaction, _ *ApplyView) error {
		drains = append(drains, txn.apply.guardedDrain)
		if txn.apply.guardedDrain {
			return errRepairFailed
		}
		return nil
	})
	judgedApply(t, d, z, "supply")
	if !reflect.DeepEqual(drains, []bool{false, false, true}) {
		t.Fatalf("the repair ran as %v, want the supply, the landing and the landing's drain", drains)
	}
	target := d.store.Find(ID{Client: 10, Clock: 1})
	won := d.store.Find(ID{Client: 20, Clock: 0})
	if target == nil || won == nil || target.MovedBy != won {
		t.Fatalf("a is moved by %v, want M1, which the landing made win", target.MovedBy)
	}
	if got := da.ToSlice(); !reflect.DeepEqual(got, []any{"a", "p", "b"}) || da.Len() != 3 {
		t.Fatalf("the array reads %v of length %d, want [a p b] as the landing left it", got, da.Len())
	}
	if s := d.PendingStats(); s.Items != 1 || s.Guarded != 0 {
		t.Fatalf("pending %+v, want M2 parked again", s)
	}
	requireDrainLinksSound(t, d)

	d.SetApplyRepair(nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"c"}) })
	follow := EncodeStateAsUpdateV1(w, sv)
	judgedApply(t, d, follow, "supply")
	want := applyAll(t, ps, whole, m1, m2, follow).GetArray("a").ToSlice()
	if got := da.ToSlice(); !reflect.DeepEqual(got, want) || d.PendingStats().Items != 0 {
		t.Fatalf("after the retry the array reads %v (pending %+v), want %v", got, d.PendingStats(), want)
	}
	requireDrainLinksSound(t, d)
}

// A repair may not write a subdocument or a move, which no rollback short of
// the whole transaction takes back: the write fails the apply with
// ErrApplyRepair, nothing attaches or moves, and the repair's other writes
// are taken back, on an unbounded apply and on a judged one.
func TestUnit_ApplyRepair_ASubdocumentOrAMoveFailsTheApply(t *testing.T) {
	base := listItemBase(t)
	deletion := paragraphDeletion(t, base)
	x := New(WithClientID(7), WithGC(false))
	xa := x.GetArray("a")
	x.Transact(func(tx *Transaction) { xa.Push(tx, []any{"x", "y"}) })
	array := EncodeStateAsUpdateV1(x, nil)
	for _, judged := range []bool{false, true} {
		for name, write := range map[string]func(tx *Transaction, m *YMap, a *YArray){
			"subdocument": func(tx *Transaction, m *YMap, _ *YArray) { m.Set(tx, "doc", New(WithGUID("written"))) },
			"move":        func(tx *Transaction, _ *YMap, a *YArray) { a.Move(tx, 0, 2) },
		} {
			t.Run(fmt.Sprintf("%s/judged=%t", name, judged), func(t *testing.T) {
				room := New(WithGC(false))
				rm, ra := room.GetMap("m"), room.GetArray("a")
				judgedApply(t, room, base, "load")
				judgedApply(t, room, array, "load")
				if judged {
					room.SetApplyCheck(passEverything)
				}
				room.SetApplyRepair(func(txn *Transaction, v *ApplyView) error {
					if err := leadingParagraph(new(int))(txn, v); err != nil {
						return err
					}
					write(txn, rm, ra)
					return nil
				})
				err := ApplyUpdateV1(room, deletion, "page")
				var refused *RefusedUpdateError
				if !errors.Is(err, ErrApplyRepair) || errors.As(err, &refused) != judged {
					t.Fatalf("the apply returned %v, want ErrApplyRepair, refused whole when judged", err)
				}
				want := []string{"bulletList"}
				if judged {
					want = repairedShape
				}
				if names, ids := listItemShape(t, room); !reflect.DeepEqual(names, want) || ids[0].Client != 1 {
					t.Fatalf("the room holds %v %v, want %v without the repair's paragraph", names, ids, want)
				}
				if _, held := rm.Get("doc"); held || len(room.GetSubdocs()) != 0 || !reflect.DeepEqual(ra.ToSlice(), []any{"x", "y"}) {
					t.Fatalf("the repair's write stayed: subdocuments %d, array %v", len(room.GetSubdocs()), ra.ToSlice())
				}
				requireDrainLinksSound(t, room)
			})
		}
	}
}

// A repair's error on a judged apply whose drain landed a subdocument an
// unjudged apply parked takes the subdocument back with the rest: none is
// registered or reported, and the parked holder carries it attached to
// nothing, so the drain that lands it later attaches it once.
func TestUnit_ApplyRepair_AnErrorTakesBackASubdocumentItsDrainAttached(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	wa, wm := w.GetArray("a"), w.GetMap("m")
	w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"a", "b"}) })
	w.Transact(func(tx *Transaction) { wm.Set(tx, "doc", "old") })
	whole := EncodeStateAsUpdateV1(w, nil)
	trusted := seeded(t, 20, whole)
	sv := trusted.StateVector()
	tm := trusted.GetMap("m")
	trusted.Transact(func(tx *Transaction) { tm.Set(tx, "doc", New(WithGUID("child"), WithAutoLoad(true))) })
	holder := EncodeStateAsUpdateV1(trusted, sv)

	d := trustedDrainDoc(false)
	dm := d.GetMap("m")
	judgedApply(t, d, holder, "trusted")
	parked, child := parkedSubdoc(t, d, ID{Client: 20, Clock: 0})
	events := watchSubdocs(d)
	d.SetApplyRepair(func(*Transaction, *ApplyView) error { return errRepairFailed })
	if err := ApplyUpdateV1(d, whole, "page"); !errors.Is(err, ErrApplyRepair) {
		t.Fatalf("the apply returned %v, want the repair's error", err)
	}
	if subs := d.GetSubdocs(); len(subs) != 0 || len(events.added)+len(events.removed)+len(events.loaded) != 0 {
		t.Fatalf("%d subdocuments registered and events %+v, want none", len(subs), events)
	}
	if again, carried := parkedSubdoc(t, d, ID{Client: 20, Clock: 0}); again != parked || carried != child {
		t.Fatal("the parked holder does not carry the subdocument it parked with")
	}
	if child.item != nil || child.parent != nil || child.detached {
		t.Fatalf("the parked subdocument is linked: item %v, parent %v, detached %v", child.item != nil, child.parent != nil, child.detached)
	}
	requireDrainLinksSound(t, d)

	d.SetApplyRepair(nil)
	judgedApply(t, d, whole, "page")
	if v, _ := dm.Get("doc"); v != child {
		t.Fatalf("after the retry the key reads %v, want the parked subdocument", v)
	}
	if subs := d.GetSubdocs(); len(subs) != 1 || subs[0] != child || child.item != parked || child.parent != d || len(events.added) != 1 {
		t.Fatal("after the retry the parked subdocument is not the one registered and attached once")
	}
	requireDrainLinksSound(t, d)
}

// On an unbounded apply, which has no journal to take the update back with,
// an error of the repair takes back the repair's own writes, and the update
// stands and commits as it would without a repair. The apply returns the
// error, and what it left is the update's own.
func TestUnit_ApplyRepair_AnErrorOnAnUnboundedApplyTakesBackOnlyTheRepairsWrites(t *testing.T) {
	base := listItemBase(t)
	deletion := paragraphDeletion(t, base)
	for name, judged := range map[string]bool{"an unbounded document": false, "an unjudged origin": true} {
		t.Run(name, func(t *testing.T) {
			room := New(WithGC(false))
			judgedApply(t, room, base, "load")
			if judged {
				room.SetApplyCheck(passEverything)
				room.SetJudgedOrigins(func(o any) bool { return o == "page" })
			}
			room.SetApplyRepair(failingRepair)
			var observed []byte
			room.OnUpdate(func(u []byte, _ any) { observed = u })

			landed, err := ApplyUpdateV1Landed(room, deletion, "catch-up")
			var refused *RefusedUpdateError
			if !errors.Is(err, ErrApplyRepair) || !errors.Is(err, errRepairFailed) || errors.As(err, &refused) {
				t.Fatalf("the apply returned %v, want ErrApplyRepair with the repair's error and no refusal", err)
			}
			if names, _ := listItemShape(t, room); !reflect.DeepEqual(names, []string{"bulletList"}) {
				t.Fatalf("the room holds %v, want the deletion without the repair's paragraph", names)
			}
			for label, update := range map[string][]byte{"the commit's update": observed, "what the apply left": landed} {
				if update == nil {
					t.Fatalf("%s is empty", label)
				}
				replica := docOf(t, base)
				judgedApply(t, replica, update, nil)
				if names, _ := listItemShape(t, replica); !reflect.DeepEqual(names, []string{"bulletList"}) {
					t.Fatalf("%s carries %v, want the deletion alone", label, names)
				}
			}
		})
	}
}

// A panic in the repair reaches the apply's caller once the transaction has
// committed, as a panic in the apply check does, after the repair's writes
// are taken back, and the judged apply with them.
func TestUnit_ApplyRepair_APanicIsRaisedOnceTheApplyIsTakenBack(t *testing.T) {
	base := listItemBase(t)
	deletion := paragraphDeletion(t, base)
	for name, tc := range map[string]struct {
		judged bool
		want   []string
	}{
		"judged":    {true, repairedShape},
		"unbounded": {false, []string{"bulletList"}},
	} {
		t.Run(name, func(t *testing.T) {
			room := New(WithGC(false))
			judgedApply(t, room, base, "load")
			if tc.judged {
				room.SetApplyCheck(passEverything)
			}
			room.SetApplyRepair(func(txn *Transaction, v *ApplyView) error {
				_ = leadingParagraph(new(int))(txn, v)
				panic("the test's repair panics")
			})
			raised := func() (r any) {
				defer func() { r = recover() }()
				_ = ApplyUpdateV1(room, deletion, "page")
				return nil
			}()
			if raised != "the test's repair panics" {
				t.Fatalf("the apply raised %v", raised)
			}
			names, ids := listItemShape(t, room)
			if !reflect.DeepEqual(names, tc.want) || ids[0].Client != 1 {
				t.Fatalf("the room holds %v %v, want %v as the writer wrote it", names, ids, tc.want)
			}
			room.SetApplyRepair(nil)
			judgedApply(t, room, outcomeWriter{New(WithClientID(4))}.insert(0, "q"), "page")
		})
	}
}
