package crdt_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

var errLandingCheck = errors.New("the check of a landing fails")

// parityStep is what one update leaves of a parityTrace's room.
type parityStep struct {
	Text string
	// Waiting is the structs in the guarded queue, and Landings the checks of a
	// landing so far.
	Waiting, Landings int
	// Acked is whether a server tells the sender that the room has the update.
	Acked    bool
	Panicked any
}

// parityTrace sends a room with space for one waiting struct what a page and
// another client typed. The page has "n", then the other client's "m" after it,
// then its own "xy" after that. "m" arrives first and waits. With nFirst, "n"
// follows alone, so "m" has all it needs and its landing is checked. Then the page
// sends everything it has, and again each time it connects. The check of a landing
// fails, or panics, each time until the last connection. The page's own check
// always passes. set configures the room.
//
// It uses only what v1.55.1-legion.33 has.
func parityTrace(t *testing.T, panics, nFirst bool, set func(*crdt.Doc)) ([]parityStep, []error) {
	t.Helper()
	insert := func(d *crdt.Doc, at int, s string) {
		text := d.GetText("t")
		d.Transact(func(txn *crdt.Transaction) { text.Insert(txn, at, s, nil) })
	}
	page := crdt.New(crdt.WithClientID(10), crdt.WithGC(false))
	insert(page, 0, "n")
	n := crdt.EncodeStateAsUpdateV1(page, nil)
	other := crdt.New(crdt.WithClientID(20), crdt.WithGC(false))
	require.NoError(t, crdt.ApplyUpdateV1(other, n, nil))
	insert(other, 1, "m")
	m := crdt.EncodeStateAsUpdateV1(other, crdt.StateVector{10: 1})
	require.NoError(t, crdt.ApplyUpdateV1(page, m, nil))
	insert(page, 2, "xy")
	everything := crdt.EncodeStateAsUpdateV1(page, nil)

	room := crdt.New(crdt.WithGC(false))
	text := room.GetText("t")
	landings, fails := 0, true
	room.SetApplyCheck(func(origin any, _ *crdt.ApplyView) error {
		if _, landing := origin.(*crdt.GuardedLanding); !landing {
			return nil
		}
		landings++
		switch {
		case !fails:
			return nil
		case panics:
			panic(errLandingCheck)
		}
		return errLandingCheck
	})
	room.SetJudgedOrigins(func(origin any) bool { return origin == "page" })
	room.SetGuardedParking(true)
	room.SetMaxPendingItems(1)
	set(room)

	var steps []parityStep
	var errs []error
	send := func(update []byte) {
		var step parityStep
		var err error
		func() {
			defer func() { step.Panicked = recover() }()
			_, _, err = crdt.ApplyUpdateV1Held(room, update, "page")
		}()
		step.Acked = step.Panicked == nil && (err == nil || errors.Is(err, crdt.ErrApplyCheckDrain))
		step.Text, step.Waiting, step.Landings = text.ToString(), room.PendingStats().Guarded, landings
		steps, errs = append(steps, step), append(errs, err)
	}
	send(m)
	if nFirst {
		send(n)
	}
	send(everything)
	send(everything)
	fails = false
	send(everything)
	return steps, errs
}

// Without staged replay a room saves all that the page sends, whatever the
// landing of "m" does: the page's own copy of "m" goes in with the rest, under the
// page's check, and the copy that waited leaves the queue.
func TestUnit_GuardedLandingParity_AFullResendIsSaved(t *testing.T) {
	saved := func(landings int) parityStep {
		return parityStep{Text: "nmxy", Landings: landings, Acked: true}
	}
	for _, c := range []struct {
		name   string
		panics bool
		raised any
	}{{"error", false, nil}, {"panic", true, errLandingCheck}} {
		t.Run(c.name, func(t *testing.T) {
			steps, _ := parityTrace(t, c.panics, false, func(*crdt.Doc) {})
			assert.Equal(t, []parityStep{{Waiting: 1, Acked: true}, saved(0), saved(0), saved(0)}, steps)

			steps, _ = parityTrace(t, c.panics, true, func(*crdt.Doc) {})
			assert.Equal(t, []parityStep{
				{Waiting: 1, Acked: true},
				{Text: "n", Waiting: 1, Landings: 1, Acked: !c.panics, Panicked: c.raised},
				saved(1), saved(1), saved(1),
			}, steps)
		})
	}
}
