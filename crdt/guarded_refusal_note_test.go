package crdt

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// traceRefusalNotes adds to trace each call of d's refusal note with the text
// the call read, and changes the items it was given. It requires the document's
// lock to be held, so that no other apply can come between.
func traceRefusalNotes(t *testing.T, d *Doc, trace *[]string, then func(refusal string)) {
	t.Helper()
	text := d.GetText("t")
	d.SetGuardedRefusalNote(func(v *ApplyView, items []ID, cause error) {
		if d.mu.TryLock() {
			d.mu.Unlock()
			t.Error("another transaction can start")
		}
		refusal := refusalAs(items, cause)
		*trace = append(*trace, fmt.Sprintf("noted %s in %q", refusal, v.TextString(text)))
		clear(items)
		if then != nil {
			then(refusal)
		}
	})
}

// A landing that refuses one message and lands another notes the refusal once
// the commit note has run and the landing is logged, and before its observers.
// What the refused message contained is noted with it.
func TestUnit_Doc_SetGuardedRefusalNoteRunsBetweenTheLogAndTheObservers(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(
		rootItem(ID{Client: 10, Clock: 1}, "x", nil, NewContentType(&NewYXmlElement("p").abstractType)),
		&Item{ID: ID{Client: 20}, parentID: &ID{Client: 10, Clock: 1}, Content: NewContentString("in")},
		follows(ID{Client: 30}, ID{Client: 5}, "c"),
	), "page")
	trace := traceLandings(d, askFor(
		map[any]error{"A": &RefusedItemsError{Cause: errors.New("one")}},
		messageOf("A", 10, ClockRange{1, 1}), messageC,
	))
	d.SetCommitNote(func(*Transaction, *ApplyView) any {
		*trace = append(*trace, "commit note")
		return nil
	})
	log := d.OpenUpdateLog()
	defer log.Close()
	rows := 0
	traceRefusalNotes(t, d, trace, func(string) { rows = log.Pending() })

	judgedApply(t, d, landingSupply(rootItem(ID{Client: 10}, "t", nil, NewContentString("s"))), "load")

	assert.Equal(t, []string{
		"commit note",
		"check rest 10:1 type,20:0 in,30:0 c", "check A 10:1 type", "check C 30:0 c",
		"commit note", `noted 10:1,20:0: one in "Pcs"`, "commit C Pcs", "refused 10:1,20:0: one",
	}, *trace)
	assert.Equal(t, 2, rows, "the supply and the landing are logged")
}

// A landing that only refuses has no commit note and no log row, and is noted
// before an observer of it can send the refused client's next frame.
func TestUnit_Doc_SetGuardedRefusalNoteCoversALandingThatOnlyRefuses(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, ID{Client: 5}, "a")), "page")
	trace := traceLandings(d, func(any) error {
		return &RefusedItemsError{Items: []ID{{Client: 10}}, Cause: errors.New("one")}
	})
	d.SetCommitNote(func(*Transaction, *ApplyView) any {
		*trace = append(*trace, "commit note")
		return nil
	})
	log := d.OpenUpdateLog()
	defer log.Close()
	refused, sent := false, false
	traceRefusalNotes(t, d, trace, func(string) { refused = true })
	d.OnAfterTransaction(func(txn *Transaction) {
		if _, landing := txn.Origin.(*GuardedLanding); !landing || sent {
			return
		}
		sent = true
		assert.True(t, refused, "the next frame comes after the note")
		*trace = append(*trace, "next frame")
		judgedApply(t, d, craftedUpdate(follows(ID{Client: 10, Clock: 1}, ID{Client: 10}, "b")), "page")
	})

	judgedApply(t, d, landingSupply(), "load")

	require.True(t, sent)
	assert.Equal(t, []string{
		"commit note", "check rest 10:0 a", `noted 10:0: one in "P"`,
		"next frame", "commit note", "refused 10:0: one",
	}, *trace)
	_, rows := log.Drain()
	assert.Len(t, rows, 2, "the supply and the next frame")
}

// A struct under a root its sender may not write is refused before the check
// runs, and is noted as any other refusal.
func TestUnit_Doc_SetGuardedRefusalNoteCoversARefusedRoot(t *testing.T) {
	d := newJudgedParkingDoc()
	d.SetAllowedRoots(func(origin any) []string {
		if origin == "page" {
			return []string{"public"}
		}
		return []string{"public", "private"}
	})
	judgedApply(t, d, forgedChildUpdate("forged"), "page")
	var noted []ID
	var cause error
	d.SetGuardedRefusalNote(func(_ *ApplyView, items []ID, err error) { noted, cause = append(noted, items...), err })

	judgedApply(t, d, privateContainerUpdate("private"), "load")

	assert.Equal(t, []ID{{Client: 2}}, noted)
	require.ErrorIs(t, cause, ErrRootNotAllowed)
}

// Only structs that are dropped for good are noted.
func TestUnit_Doc_SetGuardedRefusalNoteIsOnlyOfDroppedStructs(t *testing.T) {
	refusal := &RefusedItemsError{Items: []ID{{Client: 10}}, Cause: errors.New("one")}
	for _, tc := range []struct {
		name  string
		check func(origin any, v *ApplyView) error
		// guarded is how many structs stay guarded.
		guarded int
		panics  bool
	}{
		{"a held landing", func(origin any, _ *ApplyView) error {
			if _, landing := origin.(*GuardedLanding); landing {
				return &HeldMessagesError{}
			}
			return nil
		}, 1, false},
		{"a failed check", func(any, *ApplyView) error { return errCheckRefused }, 1, false},
		{"a refusal of nothing the landing holds", func(any, *ApplyView) error {
			return &RefusedItemsError{Items: []ID{{Client: 99}}, Cause: errCheckRefused}
		}, 1, false},
		{"a panicking check", func(any, *ApplyView) error { panic("in the check") }, 1, true},
		{"a refused drain", func(_ any, v *ApplyView) error {
			if v.Drained() {
				return refusal
			}
			return nil
		}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newJudgedParkingDoc()
			judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, ID{Client: 5}, "a")), "page")
			judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}}}), "page")
			d.SetJudgedOrigins(func(origin any) bool { return origin != "load" })
			d.SetApplyCheck(tc.check)
			noted := 0
			d.SetGuardedRefusalNote(func(*ApplyView, []ID, error) { noted++ })

			supply := func() { judgedApply(t, d, landingSupply(), "load") }
			if tc.panics {
				assert.PanicsWithValue(t, "in the check", supply)
			} else {
				supply()
			}

			assert.Zero(t, noted)
			assert.Equal(t, tc.guarded, d.PendingStats().Guarded)
		})
	}

	t.Run("a refused page frame", func(t *testing.T) {
		d := newJudgedParkingDoc()
		noted := 0
		d.SetGuardedRefusalNote(func(*ApplyView, []ID, error) { noted++ })
		d.SetApplyCheck(func(any, *ApplyView) error { return refusal })
		require.Error(t, ApplyUpdateV1(d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("a"))), "page"))
		assert.Zero(t, noted)
	})
}

// A panic in the note stops neither the other refusals' notes, nor the landing,
// nor its observers, nor OnGuardedRefused. The first one reaches the caller.
func TestUnit_Doc_SetGuardedRefusalNoteCommitsBeforeItsPanic(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, abc(), "page")
	trace := traceLandings(d, askFor(map[any]error{
		"A": &RefusedItemsError{Cause: errors.New("one")},
		"B": &RefusedItemsError{Cause: errors.New("two")},
	}, messageA, messageB, messageC))
	log := d.OpenUpdateLog()
	defer log.Close()
	traceRefusalNotes(t, d, trace, func(refusal string) { panic("in the note of " + refusal) })

	assert.PanicsWithValue(t, "in the note of 10:0: one", func() { judgedApply(t, d, landingSupply(), "load") })

	assert.Equal(t, []string{
		"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "check B 20:0 b", "check C 30:0 c",
		`noted 10:0: one in "Pc"`, `noted 20:0: two in "Pc"`, "commit C Pc",
		"refused 10:0: one", "refused 20:0: two",
	}, *trace)
	assert.Zero(t, d.PendingStats().Guarded)
	_, rows := log.Drain()
	assert.Len(t, rows, 2)
}

// The note's view expires with its call, and nil removes the note.
func TestUnit_Doc_SetGuardedRefusalNoteViewExpires(t *testing.T) {
	refuseLanding := func(d *Doc, client ClientID) {
		d.SetApplyCheck(func(any, *ApplyView) error {
			return &RefusedItemsError{Items: []ID{{Client: client}}, Cause: errCheckRefused}
		})
	}
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, ID{Client: 5}, "a")), "page")
	judgedApply(t, d, craftedUpdate(follows(ID{Client: 20}, ID{Client: 6}, "b")), "page")
	refuseLanding(d, 10)
	var kept []*ApplyView
	d.SetGuardedRefusalNote(func(v *ApplyView, _ []ID, _ error) {
		assert.EqualValues(t, 1, v.Clock(5))
		kept = append(kept, v)
	})
	judgedApply(t, d, landingSupply(), "load")
	require.Len(t, kept, 1)
	assert.Panics(t, func() { kept[0].Clock(5) })

	d.SetGuardedRefusalNote(nil)
	refuseLanding(d, 20)
	refusals := 0
	d.OnGuardedRefused(func([]ID, error) { refusals++ })
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 6}, "t", nil, NewContentString("Q"))), "load")
	assert.Equal(t, 1, refusals)
	assert.Len(t, kept, 1)
}
