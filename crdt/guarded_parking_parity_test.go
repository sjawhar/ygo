package crdt_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

// A page's "ab" waits for its "n". The page types "cd" and sends "abcd" as one
// struct, still without the "n". The pending cap counts the "cd" apart before the
// apply can join it to what waits. So a full queue refuses the frame, and one with
// a free slot takes it and still has that slot. All that the page has goes in
// either way.
//
// It uses only what v1.55.1-legion.33 has.
func TestUnit_GuardedParkingParity_ALongerResendNeedsAFreeSlotAndTakesNone(t *testing.T) {
	for _, format := range []struct {
		name   string
		encode func(*crdt.Doc, crdt.StateVector) []byte
		apply  func(*crdt.Doc, []byte, any) error
	}{
		{"V1", crdt.EncodeStateAsUpdateV1, crdt.ApplyUpdateV1},
		{"V2", crdt.EncodeStateAsUpdateV2, crdt.ApplyUpdateV2},
	} {
		for _, queue := range []struct {
			name  string
			limit int
			err   error
		}{{"full", 1, crdt.ErrPendingCap}, {"one free slot", 2, nil}} {
			t.Run(format.name+" "+queue.name, func(t *testing.T) {
				// One insert is one struct here. Two would stay two, which Yjs joins.
				typed := func(after string) *crdt.Doc {
					page := crdt.New(crdt.WithClientID(7), crdt.WithGC(false))
					text := page.GetText("t")
					page.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 0, "n", nil) })
					page.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 1, after, nil) })
					return page
				}
				waiting := format.encode(typed("ab"), crdt.StateVector{7: 1})
				page := typed("abcd")
				longer := format.encode(page, crdt.StateVector{7: 1})

				room := crdt.New(crdt.WithGC(false))
				text := room.GetText("t")
				room.SetApplyCheck(func(any, *crdt.ApplyView) error { return nil })
				room.SetJudgedOrigins(func(origin any) bool { return origin == "page" })
				room.SetGuardedParking(true)
				room.SetMaxPendingItems(queue.limit)

				require.NoError(t, format.apply(room, waiting, "page"))
				require.ErrorIs(t, format.apply(room, longer, "page"), queue.err)
				assert.Equal(t, 1, room.PendingStats().Guarded)
				assert.Empty(t, text.ToString())

				require.NoError(t, format.apply(room, format.encode(page, nil), "page"))
				assert.Equal(t, "nabcd", text.ToString())
				assert.Zero(t, room.PendingStats().Guarded)
			})
		}
	}
}
