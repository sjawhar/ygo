package crdt

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requireUntouched requires d to encode as before, with t as its text "t".
func requireUntouched(t *testing.T, d *Doc, before []byte, text string) {
	t.Helper()
	require.Equal(t, text, d.GetText("t").ToString())
	require.Equal(t, before, EncodeStateAsUpdateV1(d, nil))
}

// insertedBetween is a struct inserted between the clocks left and left+1 of
// client 10. One that names only its left would go after both halves of a
// character it splits, since the second half's client is the lower.
func insertedBetween(id ID, left uint64, value string) *Item {
	return &Item{ID: id, Origin: &ID{Client: 10, Clock: left}, OriginRight: &ID{Client: 10, Clock: left + 1}, Content: NewContentString(value)}
}

// A refused update can split a supplementary character of text the document
// holds, by an origin or by a deleted range that ends inside it. The refusal
// gives the character back rather than U+FFFD for each half.
func TestUnit_ApplyRollback_ARefusedSplitGivesTheCharacterBack(t *testing.T) {
	const text = "a\U00010000\U00010001b\U00010002"
	insertAt := func(clock uint64) *Item { return insertedBetween(ID{Client: 20}, clock, "x") }
	for _, f := range applyFormats {
		for _, tc := range []struct {
			name   string
			update []byte
		}{
			{"an insertion", craftedUpdate(insertAt(1))},
			{"half a character deleted", deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 2, Len: 1}}})},
			{"both halves deleted apart", updateDeleting(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 2}}}, insertAt(1))},
			{"a range between two characters", deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 2, Len: 2}}})},
			{"several characters and plain splits", updateDeleting(
				map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 2}, {Clock: 4, Len: 1}, {Clock: 7, Len: 1}}},
				insertAt(5),
			)},
		} {
			t.Run(f.name+"/"+tc.name, func(t *testing.T) {
				d := New(WithClientID(7), WithGC(false))
				require.NoError(t, applyIn(t, d, f.v2, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString(text)))))
				before := EncodeStateAsUpdateV1(d, nil)
				d.SetApplyCheck(refuseEverything)

				for range 2 {
					requireCheckRefused(t, applyIn(t, d, f.v2, tc.update), errCheckRefused)
					requireUntouched(t, d, before, text)
					require.Equal(t, 1, d.StructCount())
				}
				accepted := New(WithClientID(8), WithGC(false))
				require.NoError(t, applyIn(t, accepted, f.v2, before))
				require.NoError(t, applyIn(t, accepted, f.v2, tc.update))
				d.SetApplyCheck(passEverything)
				require.NoError(t, applyIn(t, d, f.v2, tc.update))
				assert.Equal(t, EncodeStateAsUpdateV1(accepted, nil), EncodeStateAsUpdateV1(d, nil), "the update lands as on a document that never refused it")
			})
		}
	}
}

// A keyed run and deleted text are given back the same way, and the key keeps
// its entry.
func TestUnit_ApplyRollback_ARefusedSplitGivesAKeyedOrDeletedCharacterBack(t *testing.T) {
	const char = "\U00010000"
	for _, keyed := range []bool{false, true} {
		t.Run(fmt.Sprintf("keyed=%t", keyed), func(t *testing.T) {
			d := New(WithClientID(7), WithGC(false))
			held := rootItem(ID{Client: 10}, "hidden", nil, NewContentString(char))
			if keyed {
				held.ParentSub = strPtr("k")
			}
			judgedApply(t, d, craftedUpdate(held), nil)
			if !keyed {
				judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 2}}}), nil)
			}
			before := EncodeStateAsUpdateV1(d, nil)
			d.SetApplyCheck(refuseEverything)
			refused := craftedUpdate(&Item{ID: ID{Client: 20}, Origin: &ID{Client: 10}, Content: NewContentString("x")})
			requireCheckRefused(t, ApplyUpdateV1(d, refused, nil), errCheckRefused)

			require.Equal(t, before, EncodeStateAsUpdateV1(d, nil))
			items := d.store.clients[10]
			require.Len(t, items, 1)
			if keyed {
				assert.Same(t, items[0], items[0].Parent.itemMap["k"])
			}
		})
	}
}

// parkedSplit is a document that holds a character and parks a struct whose
// integration splits it, with the update that brings what the struct waits for.
func parkedSplit(t *testing.T) (d *Doc, supply []byte) {
	t.Helper()
	d = New(WithClientID(7), WithGC(false))
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("a\U00010000"))), nil)
	judgedApply(t, d, craftedUpdate(insertedBetween(ID{Client: 20, Clock: 1}, 1, "x")), nil)
	require.Equal(t, 1, d.PendingStats().Items)
	return d, craftedUpdate(rootItem(ID{Client: 20}, "other", nil, NewContentString("P")))
}

// A refused drain gives back the characters it split, in text the document held
// and in text the same update brought. What the update itself split stays.
func TestUnit_ApplyRollback_ARefusedDrainGivesTheCharacterBack(t *testing.T) {
	d, supply := parkedSplit(t)
	refuse := true
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		if v.Drained() && refuse {
			return errCheckRefused
		}
		return nil
	})
	require.ErrorIs(t, ApplyUpdateV1(d, supply, nil), ErrApplyCheckDrain)
	require.Equal(t, "a\U00010000", d.GetText("t").ToString())
	refuse = false
	judgedApply(t, d, craftedUpdate(insertedBetween(ID{Client: 20, Clock: 1}, 1, "x")), nil)
	assert.Equal(t, "a\uFFFDx\uFFFD", d.GetText("t").ToString())

	d = New(WithClientID(7), WithGC(false))
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("\U00010000"))), nil)
	judgedApply(t, d, craftedUpdate(&Item{
		ID: ID{Client: 20, Clock: 1}, Origin: &ID{Client: 30}, Content: NewContentString("x"),
	}), nil)
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		if v.Drained() {
			return errCheckRefused
		}
		return nil
	})
	require.ErrorIs(t, ApplyUpdateV1(d, craftedUpdate(
		rootItem(ID{Client: 20}, "other", nil, NewContentString("P")),
		rootItem(ID{Client: 30}, "arrived", nil, NewContentString("\U00010001")),
		insertedBetween(ID{Client: 40}, 0, "y"),
	), nil), ErrApplyCheckDrain)
	assert.Equal(t, "\U00010001", d.GetText("arrived").ToString())
	assert.Equal(t, "\uFFFDy\uFFFD", d.GetText("t").ToString())
}

// Speculate takes its transactions back also where one of them refused a drain.
func TestUnit_Speculate_ARefusedDrainLeavesTheCharacterWhole(t *testing.T) {
	d, supply := parkedSplit(t)
	before := EncodeStateAsUpdateV1(d, nil)
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		if v.Drained() {
			return errCheckRefused
		}
		return nil
	})
	var during string
	_, err := d.Speculate(12, [][]byte{supply}, func(txn *Transaction) error {
		text := txn.GetText("t")
		during = text.toStringLocked()
		text.Insert(txn, 0, "z", nil)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, "a\U00010000", during)
	requireUntouched(t, d, before, "a\U00010000")
}

// Giving characters back copies the run they are in once, not once for each.
func BenchmarkApplyRollback_ManySplitCharacters(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			text := make([]rune, n)
			ranges := make([]DeleteRange, n)
			for i := range text {
				text[i] = '\U00010000'
				ranges[i] = DeleteRange{Clock: uint64(2 * i), Len: 1}
			}
			d := New(WithClientID(7), WithGC(false))
			if err := ApplyUpdateV1(d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString(string(text)))), nil); err != nil {
				b.Fatal(err)
			}
			d.SetApplyCheck(refuseEverything)
			update := deleteSetUpdate(map[ClientID][]DeleteRange{10: ranges})
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := ApplyUpdateV1(d, update, nil); err == nil {
					b.Fatal("the check refused nothing")
				}
			}
		})
	}
}
