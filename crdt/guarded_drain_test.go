package crdt

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/reearth/ygo/encoding"
)

// containerAtUpdate is an update of one struct for client 5 at clock: a YText
// container under the named root.
func containerAtUpdate(root string, clock uint64) []byte {
	enc := encoding.NewEncoder()
	enc.WriteVarUint(1) // clients
	enc.WriteVarUint(1) // one struct
	enc.WriteVarUint(5) // client
	enc.WriteVarUint(clock)
	enc.WriteUint8(wireType)
	enc.WriteUint8(1) // parent info: a named root follows
	enc.WriteVarString(root)
	enc.WriteUint8(2) // YText
	enc.WriteVarUint(0)
	return bytes.Clone(enc.Bytes())
}

// childOfUpdate is an update of one string struct for client 2 inside the
// container item of client 5 at clock, named by its ID.
func childOfUpdate(clock uint64, value string) []byte {
	enc := encoding.NewEncoder()
	enc.WriteVarUint(1) // clients
	enc.WriteVarUint(1) // one struct
	enc.WriteVarUint(2) // client
	enc.WriteVarUint(0) // first clock
	enc.WriteUint8(wireString)
	enc.WriteUint8(0)   // parent info: the container's ID follows
	enc.WriteVarUint(5) // the container's client
	enc.WriteVarUint(clock)
	enc.WriteVarString(value)
	enc.WriteVarUint(0) // delete set: no clients
	return bytes.Clone(enc.Bytes())
}

// pagesAndLandings is the selector of an owner that judges its pages: the
// page origin and a landing, and no other origin, so the drain a landing runs
// in its own transaction is unjudged.
func pagesAndLandings(o any) bool {
	_, landing := o.(*GuardedLanding)
	return landing || o == "page"
}

// parkedDeleteUpdates is three updates of client 10: P, U typed after it, and
// the deletion of U.
func parkedDeleteUpdates(t *testing.T) (p, u, del []byte) {
	t.Helper()
	w := New(WithClientID(10), WithGC(false))
	text := w.GetText("t")
	w.Transact(func(tx *Transaction) { text.Insert(tx, 0, "P", nil) })
	p = EncodeStateAsUpdateV1(w, nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Insert(tx, 1, "U", nil) })
	u = EncodeStateAsUpdateV1(w, sv)
	sv = w.StateVector()
	w.Transact(func(tx *Transaction) { text.Delete(tx, 1, 1) })
	return p, u, EncodeStateAsUpdateV1(w, sv)
}

// checkRun is one run of the apply check: whether it judged a landing's
// transaction, and whether it judged the drain.
type checkRun struct{ landing, drained bool }

// recordRuns is a check that appends each of its runs to runs and answers
// the run that judges a drain with drain.
func recordRuns(runs *[]checkRun, drain error) func(any, *ApplyView) error {
	return func(o any, v *ApplyView) error {
		_, landing := o.(*GuardedLanding)
		*runs = append(*runs, checkRun{landing, v.Drained()})
		if v.Drained() {
			return drain
		}
		return nil
	}
}

// A parked deletion of a guarded struct is applied in the commit that lands
// the struct, as the apply that supplies a predecessor drains in its own
// commit: a reader of the document's commits is handed the struct and its
// deletion in one update, and no commit follows the landing.
func TestUnit_GuardedLanding_AParkedDeleteItUnblocksIsAppliedInTheLandingsOwnCommit(t *testing.T) {
	p, u, del := parkedDeleteUpdates(t)
	d := newJudgedParkingDoc()
	d.SetJudgedOrigins(pagesAndLandings)
	judgedApply(t, d, u, "page")
	judgedApply(t, d, del, "page")
	if s := d.PendingStats(); s.Guarded != 1 || s.DeleteRanges != 1 {
		t.Fatalf("before the supply: %+v", s)
	}
	var runs []checkRun
	d.SetApplyCheck(recordRuns(&runs, nil))
	var origins []any
	var updates [][]byte
	d.OnUpdate(func(update []byte, o any) { origins, updates = append(origins, o), append(updates, update) })
	var guarded [][]byte
	d.OnGuardedCommit(func(update []byte, _ any) { guarded = append(guarded, update) })
	log := d.OpenUpdateLog()
	defer log.Close()

	judgedApply(t, d, p, "load")

	if got := d.GetText("t").ToString(); got != "P" {
		t.Fatalf("text %q, want the parked deletion of U applied (pending %+v)", got, d.PendingStats())
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.DeleteRanges != 0 {
		t.Fatalf("pending after the landing: %+v", s)
	}
	if len(origins) != 2 || origins[0] != "load" {
		t.Fatalf("commits of origins %v, want the supply and one landing", origins)
	}
	landing, ok := origins[1].(*GuardedLanding)
	if !ok {
		t.Fatalf("the second commit's origin is %T, want the landing", origins[1])
	}
	_, rows := log.Drain()
	if len(rows) != 2 || len(guarded) != 1 {
		t.Fatalf("%d logged rows and %d guarded commits, want 2 and 1", len(rows), len(guarded))
	}
	for name, got := range map[string][]byte{
		"LoggedUpdate.Update":   rows[1].Update,
		"GuardedLanding.Update": landing.Update,
		"OnGuardedCommit":       guarded[0],
	} {
		if len(got) == 0 || &got[0] != &updates[1][0] {
			t.Fatalf("%s is not the update the landing's OnUpdate observers were handed", name)
		}
	}
	structs, ds, err := decodeStructsV1(New(), updates[1])
	if err != nil {
		t.Fatal(err)
	}
	if len(structs[10]) != 1 || structs[10][0].ID.Clock != 1 || !ds.IsDeleted(ID{Client: 10, Clock: 1}) {
		t.Fatalf("the landing's update holds structs %+v and deletions %v, want U and its deletion", structs[10], ds)
	}
	// A second peer that holds P reaches the document's state from the
	// landing's commit, with no other message.
	peer := New(WithGC(false))
	judgedApply(t, peer, p, nil)
	judgedApply(t, peer, updates[1], nil)
	if got, clock := peer.GetText("t").ToString(), peer.StateVector().Clock(10); got != "P" || clock != 2 {
		t.Fatalf("a second peer reads %q at clock %d, want %q at 2", got, clock, "P")
	}
	if !reflect.DeepEqual(runs, []checkRun{{landing: true}}) {
		t.Fatalf("check runs %+v, want the landing's alone: its drain is unjudged here", runs)
	}
}

// A struct and a move that a trusted origin parked behind a guarded struct
// integrate in the commit that lands it, on the unbounded path a selector
// that leaves the landing's drain unjudged gives them: no check judges them,
// and the move, which a judged apply refuses, is taken.
func TestUnit_GuardedLanding_ATrustedParkedStructAndMoveItUnblocksIntegrateUnjudgedInItsCommit(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	a := w.GetArray("a")
	w.Transact(func(tx *Transaction) { a.Push(tx, []any{"a", "b"}) })
	p := EncodeStateAsUpdateV1(w, nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { a.Push(tx, []any{"c"}) })
	u := EncodeStateAsUpdateV1(w, sv)
	sv = w.StateVector()
	w.Transact(func(tx *Transaction) { a.Move(tx, 0, 3) })
	w.Transact(func(tx *Transaction) { a.Push(tx, []any{"d"}) })
	trusted := EncodeStateAsUpdateV1(w, sv)
	want := w.GetArray("a").ToSlice()

	d := newJudgedParkingDoc()
	d.GetArray("a")
	d.SetJudgedOrigins(pagesAndLandings)
	judgedApply(t, d, u, "page")
	// The move and the struct after it wait on U, which the guarded queue holds.
	judgedApply(t, d, trusted, "load")
	if s := d.PendingStats(); s.Guarded != 1 || s.Items == 0 {
		t.Fatalf("before the supply: %+v", s)
	}
	var runs []checkRun
	d.SetApplyCheck(recordRuns(&runs, errCheckRefused))
	var origins []any
	var updates [][]byte
	d.OnUpdate(func(update []byte, o any) { origins, updates = append(origins, o), append(updates, update) })
	var dropped []ID
	d.OnGuardedRefused(func(ids []ID, _ error) { dropped = append(dropped, ids...) })

	judgedApply(t, d, p, "load")

	if got := d.GetArray("a").ToSlice(); !reflect.DeepEqual(got, want) {
		t.Fatalf("array %v, want %v (pending %+v)", got, want, d.PendingStats())
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.Items != 0 {
		t.Fatalf("pending after the landing: %+v", s)
	}
	if !reflect.DeepEqual(runs, []checkRun{{landing: true}}) || len(dropped) != 0 {
		t.Fatalf("check runs %+v and dropped items %v, want the landing's run alone and nothing dropped", runs, dropped)
	}
	if len(origins) != 2 {
		t.Fatalf("commits of origins %v, want the supply and one landing", origins)
	}
	if _, ok := origins[1].(*GuardedLanding); !ok {
		t.Fatalf("the second commit's origin is %T, want the landing", origins[1])
	}
	peer := New(WithGC(false))
	judgedApply(t, peer, p, nil)
	judgedApply(t, peer, updates[1], nil)
	if got := peer.GetArray("a").ToSlice(); !reflect.DeepEqual(got, want) {
		t.Fatalf("a second peer reads %v from the landing's commit, want %v", got, want)
	}
}

// refusedDrain lands U on a document with no selector, so that the drain the
// landing runs is judged, and answers the check's run on that drain with
// refusal. The drain is taken back and the landing stands: U is in the
// document, its parked deletion still waits, no guarded item is reported
// refused, and the landing is neither rolled back nor tried again.
func refusedDrain(t *testing.T, refusal error) {
	t.Helper()
	p, u, del := parkedDeleteUpdates(t)
	d := New(WithGC(false))
	d.GetText("t")
	d.SetApplyCheck(passEverything)
	d.SetGuardedParking(true)
	judgedApply(t, d, u, "page")
	judgedApply(t, d, del, "page")
	var runs []checkRun
	d.SetApplyCheck(recordRuns(&runs, refusal))
	var origins []any
	d.OnUpdate(func(_ []byte, o any) { origins = append(origins, o) })
	var dropped []ID
	d.OnGuardedRefused(func(ids []ID, _ error) { dropped = append(dropped, ids...) })

	judgedApply(t, d, p, "load")

	if got := d.GetText("t").ToString(); got != "PU" {
		t.Fatalf("text %q, want the landing standing and its drain taken back", got)
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.DeleteRanges != 1 {
		t.Fatalf("pending %+v, want nothing guarded and the deletion still parked", s)
	}
	if len(dropped) != 0 {
		t.Fatalf("a refused drain reported guarded items %v refused", dropped)
	}
	// The supply's own run, the landing's, and the run on the landing's
	// drain, in the landing's transaction.
	want := []checkRun{{}, {landing: true}, {landing: true, drained: true}}
	if !reflect.DeepEqual(runs, want) {
		t.Fatalf("check runs %+v, want %+v", runs, want)
	}
	if len(origins) != 2 {
		t.Fatalf("commits of origins %v, want the supply and one landing", origins)
	}
	if _, ok := origins[1].(*GuardedLanding); !ok {
		t.Fatalf("the second commit's origin is %T, want the landing", origins[1])
	}
	requireDrainLinksSound(t, d)
}

func TestUnit_GuardedLanding_ARefusedDrainIsTakenBackAndTheLandingStands(t *testing.T) {
	refusedDrain(t, errCheckRefused)
}

// A check that answers the drain's run with a RefusedItemsError refuses the
// drain, as any error does. It is no refusal of the landing, also when it
// names the item the landing integrated.
func TestUnit_GuardedLanding_ADrainRefusalNamingItemsIsNotALandingRefusal(t *testing.T) {
	refusedDrain(t, &RefusedItemsError{Items: []ID{{Client: 10, Clock: 1}}, Cause: errCheckRefused})
}

// Guarded parking turned off while a struct is still guarded leaves a later
// judged park in the ordinary queue. The landing that fills its gap drains it
// judged, on a document with no selector: the check runs on the drain, and
// what it refuses stays parked.
func TestUnit_GuardedLanding_OrdinaryPendingRetryKeepsDefaultCheckWhenParkingTurnsOff(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	text := w.GetText("t")
	w.Transact(func(tx *Transaction) { text.Insert(tx, 0, "P", nil) })
	p := EncodeStateAsUpdateV1(w, nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Insert(tx, 1, "U", nil) })
	u := EncodeStateAsUpdateV1(w, sv)
	sv = w.StateVector()
	w.Transact(func(tx *Transaction) { text.Insert(tx, 2, "EVIL", nil) })
	evil := EncodeStateAsUpdateV1(w, sv)

	d := New(WithGC(false))
	d.GetText("t")
	d.SetApplyCheck(passEverything)
	d.SetGuardedParking(true)
	judgedApply(t, d, u, "page")
	d.SetGuardedParking(false)
	judgedApply(t, d, evil, "page")
	if s := d.PendingStats(); s.Guarded != 1 || s.Items != 1 {
		t.Fatalf("after parking was turned off: %+v, want one struct in each queue", s)
	}
	var runs []checkRun
	d.SetApplyCheck(func(o any, v *ApplyView) error {
		_, landing := o.(*GuardedLanding)
		runs = append(runs, checkRun{landing, v.Drained()})
		for _, item := range v.Inserted(d.share["t"]) {
			if cs, ok := item.Content.(*ContentString); ok && cs.Str == "EVIL" {
				return errCheckRefused
			}
		}
		return nil
	})

	judgedApply(t, d, p, "load")

	if got := d.GetText("t").ToString(); got != "PU" {
		t.Fatalf("text %q, want %q: the check refuses the judged park", got, "PU")
	}
	want := []checkRun{{}, {landing: true}, {landing: true, drained: true}}
	if !reflect.DeepEqual(runs, want) {
		t.Fatalf("check runs %+v, want %+v", runs, want)
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.Items != 1 {
		t.Fatalf("pending %+v, want the refused park still in the ordinary queue", s)
	}
	requireDrainLinksSound(t, d)
}

// The landing's check is shown the guarded items alone, and the check of the
// drain the landing runs is shown the drained items alone, though both are
// one transaction and one commit.
func TestUnit_GuardedLanding_ItsCheckIsShownTheGuardedItemsAndItsDrainsTheDrainedOnes(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	text := w.GetText("t")
	var updates [3][]byte
	for i, s := range []string{"P", "U", "X"} {
		sv := w.StateVector()
		w.Transact(func(tx *Transaction) { text.Insert(tx, i, s, nil) })
		updates[i] = EncodeStateAsUpdateV1(w, sv)
	}
	p, u, x := updates[0], updates[1], updates[2]

	d := New(WithGC(false))
	d.GetText("t")
	d.SetApplyCheck(passEverything)
	d.SetGuardedParking(true)
	judgedApply(t, d, u, "page")
	d.SetGuardedParking(false)
	judgedApply(t, d, x, "page")
	type shown struct {
		checkRun
		clocks []uint64
	}
	var runs []shown
	d.SetApplyCheck(func(o any, v *ApplyView) error {
		_, landing := o.(*GuardedLanding)
		run := shown{checkRun: checkRun{landing, v.Drained()}}
		for _, item := range v.Inserted(d.share["t"]) {
			run.clocks = append(run.clocks, item.ID.Clock)
		}
		runs = append(runs, run)
		return nil
	})
	var origins []any
	d.OnUpdate(func(_ []byte, o any) { origins = append(origins, o) })

	judgedApply(t, d, p, "load")

	if got := d.GetText("t").ToString(); got != "PUX" {
		t.Fatalf("text %q, want %q", got, "PUX")
	}
	want := []shown{
		{checkRun{}, []uint64{0}},
		{checkRun{landing: true}, []uint64{1}},
		{checkRun{landing: true, drained: true}, []uint64{2}},
	}
	if !reflect.DeepEqual(runs, want) {
		t.Fatalf("check runs %+v, want %+v", runs, want)
	}
	if len(origins) != 2 {
		t.Fatalf("commits of origins %v, want the supply and one landing", origins)
	}
}

// A landing that deletes something itself, here the map value its guarded
// entry replaces, leaves the transaction with a deletion before its drain
// begins. The drain is still judged once, as a drain: the check does not run
// again on the landing as on an update.
func TestUnit_GuardedLanding_ItsDrainIsCheckedOnceWhenTheLandingItselfDeleted(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	m := w.GetMap("m")
	w.Transact(func(tx *Transaction) { m.Set(tx, "k", "old") })
	p := EncodeStateAsUpdateV1(w, nil)
	page := New(WithClientID(20), WithGC(false))
	judgedApply(t, page, p, nil)
	sv := page.StateVector()
	pm := page.GetMap("m")
	page.Transact(func(tx *Transaction) { pm.Set(tx, "k", "new") })
	// The page's struct without the deletion of the value it replaces, which
	// the landing then makes itself.
	_, u, err := CutUpdateV1(EncodeStateAsUpdateV1(page, sv), map[ClientID][]ClockRange{20: {{Clock: 0, Len: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	ds := newDeleteSet()
	ds.add(ID{Client: 20, Clock: 0}, 1)
	del := encodeStructStoreV1(nil, ds, nil)

	d := New(WithGC(false))
	d.GetMap("m")
	d.SetApplyCheck(passEverything)
	d.SetGuardedParking(true)
	judgedApply(t, d, u, "page")
	judgedApply(t, d, del, "page")
	if s := d.PendingStats(); s.Guarded != 1 || s.DeleteRanges != 1 {
		t.Fatalf("before the supply: %+v", s)
	}
	var runs []checkRun
	d.SetApplyCheck(recordRuns(&runs, nil))

	judgedApply(t, d, p, "load")

	if v, held := d.GetMap("m").Get("k"); held {
		t.Fatalf("the key reads %v, want the parked deletion of the page's value applied", v)
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.DeleteRanges != 0 {
		t.Fatalf("pending after the landing: %+v", s)
	}
	want := []checkRun{{}, {landing: true}, {landing: true, drained: true}}
	if !reflect.DeepEqual(runs, want) {
		t.Fatalf("check runs %+v, want %+v", runs, want)
	}
}

// A guarded group that waits on a struct in the ordinary queue is complete
// once the drain of an earlier landing integrates that struct, and lands in
// the landing that follows, with no other update.
func TestUnit_GuardedLanding_AGroupItsDrainCompletesLandsNext(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	text := w.GetText("t")
	w.Transact(func(tx *Transaction) { text.Insert(tx, 0, "P", nil) })
	p := EncodeStateAsUpdateV1(w, nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Insert(tx, 1, "U", nil) })
	u := EncodeStateAsUpdateV1(w, sv)
	// typedAfter is a client that holds from's text and types s at its end.
	typedAfter := func(client ClientID, from *Doc, s string) (*Doc, []byte) {
		next := New(WithClientID(client), WithGC(false))
		judgedApply(t, next, EncodeStateAsUpdateV1(from, nil), nil)
		sv := next.StateVector()
		nt := next.GetText("t")
		next.Transact(func(tx *Transaction) { nt.Insert(tx, nt.Len(), s, nil) })
		return next, EncodeStateAsUpdateV1(next, sv)
	}
	trusted, x := typedAfter(20, w, "X")
	_, v := typedAfter(30, trusted, "V")

	d := newJudgedParkingDoc()
	d.SetJudgedOrigins(pagesAndLandings)
	judgedApply(t, d, u, "page") // guarded, waits on P
	judgedApply(t, d, x, "load") // ordinary, waits on U
	judgedApply(t, d, v, "page") // guarded, waits on X
	if s := d.PendingStats(); s.Guarded != 2 || s.Items != 1 {
		t.Fatalf("before the supply: %+v", s)
	}
	var origins []any
	d.OnUpdate(func(_ []byte, o any) { origins = append(origins, o) })

	judgedApply(t, d, p, "load")

	if got := d.GetText("t").ToString(); got != "PUXV" {
		t.Fatalf("text %q, want %q (pending %+v)", got, "PUXV", d.PendingStats())
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.Items != 0 {
		t.Fatalf("pending after the landings: %+v", s)
	}
	if len(origins) != 3 {
		t.Fatalf("commits of origins %v, want the supply and two landings", origins)
	}
	for _, o := range origins[1:] {
		if _, ok := o.(*GuardedLanding); !ok {
			t.Fatalf("a commit after the supply has origin %T, want a landing", o)
		}
	}
}

// The landing's apply report carries what the landing decoded and added, also
// when the landing drains the ordinary queue after it: the drain is a second
// apply in the landing's transaction, and its counts are added to the
// landing's, not put in their place.
func TestUnit_GuardedLanding_ItsApplyReportCountsTheLandingWhenItDrains(t *testing.T) {
	p, u, del := parkedDeleteUpdates(t)
	for _, tc := range []struct {
		name    string
		judged  func(any) bool
		drain   error
		text    string
		reports int
	}{
		{"the drain is unjudged", pagesAndLandings, nil, "P", 1},
		{"the drain is judged and passes", nil, nil, "P", 2},
		{"the drain is judged and refused", nil, errCheckRefused, "PU", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := New(WithGC(false))
			d.GetText("t")
			d.SetGuardedParking(true)
			d.SetJudgedOrigins(tc.judged)
			var runs []checkRun
			d.SetApplyCheck(recordRuns(&runs, tc.drain))
			judgedApply(t, d, u, "page")
			judgedApply(t, d, del, "page")
			reports := 0
			var landed []ApplyReport
			d.SetApplyReport(func(o any, r ApplyReport) {
				reports++
				if _, ok := o.(*GuardedLanding); ok {
					landed = append(landed, r)
				}
			})

			judgedApply(t, d, p, "load")

			if got := d.GetText("t").ToString(); got != tc.text {
				t.Fatalf("text %q, want %q", got, tc.text)
			}
			if reports != tc.reports || len(landed) != 1 {
				t.Fatalf("%d reports, %d of a landing, want %d and 1", reports, len(landed), tc.reports)
			}
			if r := landed[0]; r.Integrated != 1 || r.Bytes != 1 || r.Decoded != 1 {
				t.Fatalf("the landing reports %+v, want the one struct, byte and decoded value of U", r)
			}
			requireDrainLinksSound(t, d)
		})
	}
}

// OnGuardedCommit is called for a landing's commit and for no other
// transaction, with the update the landing's OnUpdate observers are handed,
// until it is unsubscribed or the document destroyed.
func TestUnit_OnGuardedCommit_FiresOnlyForLandingCommitsAndUnsubscribes(t *testing.T) {
	p, u, del := parkedDeleteUpdates(t)
	d := newJudgedParkingDoc()
	var origins []any
	var updates [][]byte
	unsub := d.OnGuardedCommit(func(update []byte, origin any) {
		origins, updates = append(origins, origin), append(updates, update)
	})
	var landed [][]byte
	d.OnUpdate(func(update []byte, origin any) {
		if _, ok := origin.(*GuardedLanding); ok {
			landed = append(landed, update)
		}
	})

	d.Transact(func(tx *Transaction) { tx.GetMap("m").Set(tx, "k", 1) })
	judgedApply(t, d, u, "page")
	judgedApply(t, d, del, "page")
	if len(origins) != 0 {
		t.Fatalf("called for origins %v, none of them a landing", origins)
	}

	judgedApply(t, d, p, "load")
	if len(origins) != 1 {
		t.Fatalf("called %d times for origins %v, want once, for the landing", len(origins), origins)
	}
	if l, ok := origins[0].(*GuardedLanding); !ok || l.Rewritten {
		t.Fatalf("called for origin %#v, want the landing, which no repair rewrote", origins[0])
	}
	if len(landed) != 1 || &updates[0][0] != &landed[0][0] {
		t.Fatal("the update is not the one the landing's OnUpdate observers were handed")
	}
	if got := d.GetText("t").ToString(); got != "P" {
		t.Fatalf("text %q, want the landing's commit to carry the parked deletion", got)
	}

	unsub()
	p2, u2 := guardedPair(t, 20, "V")
	judgedApply(t, d, u2, "page")
	judgedApply(t, d, p2, "load")
	if len(origins) != 1 {
		t.Fatalf("called %d times, once of them after it was unsubscribed", len(origins))
	}

	d.OnGuardedCommit(func([]byte, any) {})
	d.Destroy()
	if len(d.onGuardedCommit) != 0 {
		t.Fatalf("Destroy left %d observers", len(d.onGuardedCommit))
	}
}

// An ordinary parked write keeps the permissions of the sender that parked it
// when a landing's drain lands it: the drain is an ordinary apply, which
// drops a parked struct outside its sender's allowed roots, and records no
// guarded refusal for it. A sender allowed only "public" parks a child of a
// container that a sender allowed "private" has guarded, and the landing of
// that container allows "private" too.
func TestUnit_GuardedLanding_ItsDrainDropsAParkedWriteOutsideItsSendersRoots(t *testing.T) {
	d := New(WithGC(false))
	d.GetText("public")
	d.SetApplyCheck(passEverything)
	d.SetGuardedParking(true)
	d.SetJudgedOrigins(func(o any) bool {
		_, landing := o.(*GuardedLanding)
		return landing || o == "page" || o == "admin"
	})
	d.SetAllowedRoots(func(o any) []string {
		if o == "page" {
			return []string{"public"}
		}
		return []string{"public", "private"}
	})
	judgedApply(t, d, containerAtUpdate("private", 1), "admin") // guarded: waits on clock 0
	d.SetGuardedParking(false)
	judgedApply(t, d, childOfUpdate(1, "forged"), "page") // ordinary: waits on the container
	if s := d.PendingStats(); s.Guarded != 1 || s.Items != 1 {
		t.Fatalf("before the supply: %+v", s)
	}
	var dropped []ID
	d.OnGuardedRefused(func(ids []ID, _ error) { dropped = append(dropped, ids...) })
	var origins []any
	var heldAtLanding int
	d.OnUpdate(func(_ []byte, o any) {
		origins = append(origins, o)
		if _, ok := o.(*GuardedLanding); ok {
			heldAtLanding = d.PendingStats().Items
		}
	})

	judgedApply(t, d, containerAtUpdate("public", 0), "load")

	if got := len(d.store.clients[5]); got != 2 {
		t.Fatalf("client 5 holds %d structs, want the supply and the landed container", got)
	}
	if got := len(d.store.clients[2]); got != 0 {
		t.Fatalf("the landing's drain stored %d structs of the sender that may not write under \"private\"", got)
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.Items != 0 {
		t.Fatalf("pending %+v, want the forged child dropped", s)
	}
	if len(origins) != 2 || heldAtLanding != 0 {
		t.Fatalf("commits of origins %v, %d structs parked as the landing committed, want two commits and none",
			origins, heldAtLanding)
	}
	if len(dropped) != 0 {
		t.Fatalf("the ordinary write was reported as refused guarded items %v", dropped)
	}
}
