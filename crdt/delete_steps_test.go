package crdt

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func rangesAs(ranges map[ClientID][]ClockRange) string {
	var as strings.Builder
	for _, client := range slices.Sorted(maps.Keys(ranges)) {
		for _, r := range ranges[client] {
			fmt.Fprintf(&as, " %d:%d+%d", client, r.Clock, r.Len)
		}
	}
	return as.String()
}

func owned(id any, client ClientID, ranges ...ClockRange) DeleteOwner {
	return DeleteOwner{ID: id, Ranges: map[ClientID][]ClockRange{client: ranges}}
}

// deleteStepLog is what the callbacks of SetDeleteOwners were called for, and
// the steps each commit note read with the text "t" before and after each.
type deleteStepLog struct {
	asked int
	calls []string
	notes [][]string
}

// recordDeleteSteps lists owners on d and panics with boom in each callback that
// panicIn names, as calls names them.
func recordDeleteSteps(d *Doc, boom error, panicIn []string, owners ...DeleteOwner) *deleteStepLog {
	log := &deleteStepLog{}
	text := d.GetText("t")
	called := func(name string) {
		log.calls = append(log.calls, name)
		if slices.Contains(panicIn, name) {
			panic(boom)
		}
	}
	d.SetDeleteOwners(
		func(any) []DeleteOwner {
			log.asked++
			if slices.Contains(panicIn, "owners") {
				panic(boom)
			}
			return owners
		},
		func(v *ApplyView, step DeleteStep) any {
			called(fmt.Sprintf("before %v", step.Owner))
			return fmt.Sprintf("%q", v.TextString(text))
		},
		func(v *ApplyView, step DeleteStep) any {
			called(fmt.Sprintf("after %v", step.Owner))
			return fmt.Sprintf("%v -> %q", step.Facts, v.TextString(text))
		},
	)
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		steps := []string{}
		v.EachDeleteStep(func(step DeleteStep) bool {
			steps = append(steps, fmt.Sprintf("%v#%d%s %v", step.Owner, step.Index, rangesAs(step.Ranges), step.Facts))
			return true
		})
		log.notes = append(log.notes, steps)
		return len(steps)
	})
	return log
}

func (l *deleteStepLog) last() []string { return l.notes[len(l.notes)-1] }

// Two messages delete parts of a text that arrives after them. Each one's
// deletions are a step of the commit that applies them, on every path that
// applies a waiting deletion, and the document is what it is without owners.
func TestUnit_Doc_SetDeleteOwnersAppliesEachOwnersDeletionsInTurn(t *testing.T) {
	unjudged := func() *Doc { return New(WithClientID(7)) }
	judged := func() *Doc { return New(WithClientID(7), WithApplyCheck(passEverything)) }
	for _, tc := range []struct {
		name       string
		doc        func() *Doc
		v2, merged bool
	}{
		{"unjudged V1", unjudged, false, false},
		{"unjudged V2", unjudged, true, false},
		{"judged V1", judged, false, false},
		{"judged V2", judged, true, false},
		{"after a landing", newJudgedParkingDoc, false, false},
		{"stored beside its target V1", unjudged, false, true},
		{"stored beside its target V2", unjudged, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, plain := tc.doc(), tc.doc()
			apply := func(update []byte, origin any) {
				for _, doc := range []*Doc{d, plain} {
					if tc.v2 {
						require.NoError(t, applyIn(t, doc, true, update))
					} else {
						judgedApply(t, doc, update, origin)
					}
				}
			}
			supply := &Item{ID: ID{Client: 5}, Origin: &ID{Client: 4, Clock: 7}, Content: NewContentString("P")}
			pasted := &Item{ID: ID{Client: 1140}, Origin: &ID{Client: 5}, Content: NewContentString("abcdefg")}
			apply(craftedUpdate(rootItem(ID{Client: 4}, "t", nil, NewContentString("Earlier."))), "load")
			log := recordDeleteSteps(d, nil, nil, owned("B", 1140, ClockRange{0, 3}), owned("C", 1140, ClockRange{3, 4}))

			if tc.merged {
				apply(updateDeleting(map[ClientID][]DeleteRange{1140: {{Clock: 0, Len: 7}}}, supply, pasted), "load")
			} else {
				apply(craftedUpdate(pasted), "page")
				apply(deleteSetUpdate(map[ClientID][]DeleteRange{1140: {{Clock: 0, Len: 3}}}), "page")
				apply(deleteSetUpdate(map[ClientID][]DeleteRange{1140: {{Clock: 3, Len: 4}}}), "page")
				require.Zero(t, log.asked, "no deletion is ready")
				apply(craftedUpdate(supply), "load")
			}

			assert.Equal(t, []string{
				`B#0 1140:0+3 "Earlier.Pabcdefg" -> "Earlier.Pdefg"`,
				`C#1 1140:3+4 "Earlier.Pdefg" -> "Earlier.P"`,
			}, log.last())
			assert.Equal(t, 1, log.asked)
			assert.Zero(t, d.PendingStats().DeleteRanges)
			assert.Equal(t, EncodeStateAsUpdateV1(plain, nil), EncodeStateAsUpdateV1(d, nil))
		})
	}
}

// A clock two owners list is the first one's, an owner has a step in each pass
// of a drain that readies its clocks, and what no owner lists comes last in
// each. Index counts them all.
func TestUnit_DeleteStep_CoversEachReadyClockOnce(t *testing.T) {
	d := New(WithClientID(7))
	log := recordDeleteSteps(d, nil, nil,
		DeleteOwner{ID: "B", Ranges: map[ClientID][]ClockRange{10: {{1, 1}, {0, 2}}, 20: {{0, 1}}, 30: {{0, 9}}}},
		owned("C", 10, ClockRange{1, 2}),
		owned("late", 10, ClockRange{0, 3}),
	)
	judgedApply(t, d, craftedUpdate(&Item{ID: ID{Client: 20}, Origin: &ID{Client: 10, Clock: 4}, Content: NewContentString("xy")}), nil)
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 4}}, 20: {{Clock: 0, Len: 2}}}), nil)
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("abcde"))), nil)

	assert.Equal(t, []string{
		`B#0 10:0+2 "abcde" -> "cde"`,
		`C#1 10:2+1 "cde" -> "de"`,
		`<nil>#2 10:3+1 "de" -> "e"`,
		`B#3 20:0+1 "exy" -> "ey"`,
		`<nil>#4 20:1+1 "ey" -> "e"`,
	}, log.last())
	assert.Equal(t, 2, log.asked)
}

// Deletions make no step where no owner lists them, and neither do those that a
// checked update brings of what the document holds.
func TestUnit_DeleteStep_IsOnlyOfAnOwnersReadyDeletions(t *testing.T) {
	d := New(WithClientID(7))
	log := recordDeleteSteps(d, nil, nil, owned("B", 10, ClockRange{0, 1}))
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("abc"))), nil)
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 5, Len: 1}}}), nil)
	require.Zero(t, log.asked, "the clock has not arrived")
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 1}}}), nil)
	assert.Equal(t, 1, log.asked)
	assert.Empty(t, log.last())

	d.SetApplyCheck(passEverything)
	own := deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}}})
	judgedApply(t, d, own, nil)
	assert.Equal(t, 1, log.asked)
	assert.Empty(t, log.last())
	assert.Equal(t, "c", d.GetText("t").ToString())

	d.SetApplyCheck(nil)
	judgedApply(t, d, own, nil)
	assert.Equal(t, []string{`B#0 10:0+1 "c" -> "c"`}, log.last(), "a clock that was deleted before waits no longer either")
}

// A refused drain takes its steps back with its deletions. They are steps again,
// from the first Index, of the commit whose drain applies them.
func TestUnit_DeleteStep_IsTakenBackWithARefusedDrain(t *testing.T) {
	d := New(WithClientID(7))
	log := recordDeleteSteps(d, nil, nil, owned("B", 20, ClockRange{0, 1}))
	refuse := true
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		if v.Drained() && refuse {
			return errCheckRefused
		}
		return nil
	})
	waiting := craftedUpdate(&Item{ID: ID{Client: 20, Clock: 1}, Origin: &ID{Client: 20}, Content: NewContentString("U")})
	judgedApply(t, d, waiting, nil)
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{20: {{Clock: 0, Len: 1}}}), nil)

	supply := craftedUpdate(rootItem(ID{Client: 20}, "t", nil, NewContentString("P")))
	require.ErrorIs(t, ApplyUpdateV1(d, supply, nil), ErrApplyCheckDrain)
	assert.Equal(t, []string{"before B", "after B"}, log.calls)
	assert.Empty(t, log.last())
	assert.Equal(t, 1, d.PendingStats().DeleteRanges)

	refuse = false
	judgedApply(t, d, []byte{0, 0}, nil)
	assert.Equal(t, []string{`B#0 20:0+1 "P" -> ""`}, log.last())
	assert.Zero(t, d.PendingStats().DeleteRanges)

	// Unlike a deletion, a struct that a refused drain parked again is not
	// tried by an apply that brings its client no further (parkAgain).
	judgedApply(t, d, waiting, nil)
	assert.Equal(t, "U", d.GetText("t").ToString())
	assert.Zero(t, d.PendingStats().Items)
}

// A panic in a callback stops no deletion, no other owner's step and no part of
// the commit, and is raised when the document can be used again.
func TestUnit_Doc_SetDeleteOwnersCommitsBeforeACallbacksPanic(t *testing.T) {
	stepC := `C#1 10:1+1 "bc" -> "c"`
	for _, tc := range []struct {
		panicIn      []string
		calls, steps []string
	}{
		{[]string{"owners"}, nil, []string{}},
		{[]string{"before B"}, []string{"before B", "before C", "after C"}, []string{"B#0 10:0+1 <nil>", stepC}},
		{[]string{"after B"}, []string{"before B", "after B", "before C", "after C"}, []string{"B#0 10:0+1 <nil>", stepC}},
		{[]string{"before B", "before C"}, []string{"before B", "before C"}, []string{"B#0 10:0+1 <nil>", "C#1 10:1+1 <nil>"}},
	} {
		for _, judged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/judged=%t", tc.panicIn, judged), func(t *testing.T) {
				d, plain := New(WithClientID(7)), New(WithClientID(7))
				if judged {
					d.SetApplyCheck(passEverything)
				}
				waiting := deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 2}}})
				supply := craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("abc")))
				boom := errors.New("in " + tc.panicIn[0])
				log := recordDeleteSteps(d, boom, tc.panicIn, owned("B", 10, ClockRange{0, 1}), owned("C", 10, ClockRange{1, 1}))
				judgedApply(t, d, waiting, nil)
				updates := d.OpenUpdateLog()
				defer updates.Close()

				assert.PanicsWithValue(t, boom, func() { _ = ApplyUpdateV1(d, supply, nil) })

				assert.Equal(t, tc.calls, log.calls)
				assert.Equal(t, tc.steps, log.last())
				assert.Equal(t, "c", d.GetText("t").ToString())
				judgedApply(t, plain, waiting, nil)
				judgedApply(t, plain, supply, nil)
				assert.Equal(t, EncodeStateAsUpdateV1(plain, nil), EncodeStateAsUpdateV1(d, nil))
				_, logged := updates.Drain()
				require.Len(t, logged, 1)
				assert.Equal(t, len(tc.steps), logged[0].Note)
				replica := New(WithClientID(8))
				judgedApply(t, replica, logged[0].Update, nil)
				assert.Equal(t, "c", replica.GetText("t").ToString())
			})
		}
	}
}

// What the callbacks are given and what owners returned can be changed without
// changing what is deleted, what the note reads or what the document holds.
func TestUnit_DeleteStep_IsTheReadersOwnCopy(t *testing.T) {
	d, plain := New(WithClientID(7), WithGC(false)), New(WithClientID(7), WithGC(false))
	first := map[ClientID][]ClockRange{10: {{0, 1}}}
	second := map[ClientID][]ClockRange{10: {{1, 1}}}
	spoil := func(v *ApplyView, step DeleteStep) any {
		step.Ranges[10][0] = ClockRange{0, 99}
		step.Ranges[11] = []ClockRange{{0, 1}}
		second[10][0] = ClockRange{2, 1}
		delete(first, 10)
		v.EachStepItem(func(item DeletedItem) bool {
			if c, ok := item.Content.(*ContentAny); ok {
				if m, ok := c.Vals[0].(map[string]any); ok {
					m["in"] = "spoilt"
				}
				c.Vals[0] = "spoilt"
			}
			return true
		})
		return nil
	}
	d.SetDeleteOwners(func(any) []DeleteOwner { return []DeleteOwner{{"B", first}, {"C", second}} }, spoil, spoil)
	var read, again []string
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		v.EachDeleteStep(func(step DeleteStep) bool {
			read = append(read, fmt.Sprintf("%v%s", step.Owner, rangesAs(step.Ranges)))
			step.Ranges[10][0] = ClockRange{0, 99}
			return true
		})
		v.EachDeleteStep(func(step DeleteStep) bool {
			again = append(again, fmt.Sprintf("%v%s", step.Owner, rangesAs(step.Ranges)))
			return true
		})
		return nil
	})
	for _, update := range [][]byte{
		deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 2}}}),
		craftedUpdate(rootItem(ID{Client: 10}, "a", nil, NewContentAny(map[string]any{"in": "deep"}, "two", "three"))),
	} {
		judgedApply(t, d, update, nil)
		judgedApply(t, plain, update, nil)
	}

	assert.Equal(t, []string{"B 10:0+1", "C 10:1+1"}, read)
	assert.Equal(t, read, again)
	assert.Equal(t, []any{"three"}, d.GetArray("a").ToSlice())
	assert.Equal(t, EncodeStateAsUpdateV1(plain, nil), EncodeStateAsUpdateV1(d, nil))
}

// Before a step its items are the parts its clocks name, without content. After
// it they are what it deleted, with what a deleted type held. Only the step's
// callbacks read them, and only the commit note reads the steps.
func TestUnit_ApplyView_EachStepItemVisitsTheStepsOwnItems(t *testing.T) {
	d := New(WithClientID(7))
	d.SetCommitFacts(true)
	itemsOf := func(v *ApplyView) []string {
		items := []string{}
		v.EachStepItem(func(item DeletedItem) bool {
			as := fmt.Sprintf("%d:%d +%d new=%t", item.ID.Client, item.ID.Clock, item.Len, item.Inserted)
			if s, ok := item.Content.(*ContentString); ok {
				as += " " + s.Str
			}
			items = append(items, as)
			return true
		})
		slices.Sort(items)
		return items
	}
	stepsOf := func(v *ApplyView) (count int) {
		v.EachDeleteStep(func(DeleteStep) bool { count++; return true })
		return count
	}
	kept := []*ApplyView{}
	inside := func(v *ApplyView, _ DeleteStep) any {
		kept = append(kept, v)
		visits := 0
		v.EachStepItem(func(DeletedItem) bool { visits++; return false })
		assert.Equal(t, 1, visits, "a visit that returns false is the last")
		assert.Zero(t, stepsOf(v))
		assert.Equal(t, commitFactsRead{[]string{}, []string{}}, readCommitFacts(v))
		return itemsOf(v)
	}
	var before any
	d.SetDeleteOwners(
		func(any) []DeleteOwner {
			return []DeleteOwner{{"B", map[ClientID][]ClockRange{10: {{0, 1}}, 30: {{1, 2}}}}, owned("C", 30, ClockRange{3, 1})}
		},
		inside,
		func(v *ApplyView, step DeleteStep) any {
			if step.Owner == "B" {
				before = step.Facts
			}
			return inside(v, step)
		},
	)
	facts, visits := []any{}, 0
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		assert.Empty(t, itemsOf(v), "a commit note")
		v.EachDeleteStep(func(step DeleteStep) bool { facts = append(facts, step.Facts); return true })
		v.EachDeleteStep(func(DeleteStep) bool { visits++; return false })
		return nil
	})
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 30}, "t", nil, NewContentString("a"))), nil)
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}}, 30: {{Clock: 1, Len: 3}}}), nil)
	judgedApply(t, d, craftedUpdate(
		rootItem(ID{Client: 10}, "x", nil, NewContentType(&NewYXmlElement("p").abstractType)),
		&Item{ID: ID{Client: 20}, parentID: &ID{Client: 10}, Content: NewContentString("child")},
		&Item{ID: ID{Client: 30, Clock: 1}, Origin: &ID{Client: 30}, Content: NewContentString("bcdef")},
	), nil)

	assert.Equal(t, []string{"10:0 +1 new=true", "30:1 +2 new=true"}, before)
	assert.Equal(t, []any{
		[]string{"10:0 +1 new=true", "20:0 +5 new=true child", "30:1 +2 new=true bc"},
		[]string{"30:3 +1 new=true d"},
	}, facts)
	assert.Equal(t, 1, visits, "a visit that returns false is the last")
	assert.Equal(t, "aef", d.GetText("t").ToString())
	d.View(func(v *ApplyView) {
		assert.Empty(t, itemsOf(v), "a View callback")
		assert.Zero(t, stepsOf(v), "a View callback")
	})
	require.Len(t, kept, 4)
	for _, v := range kept {
		assert.Panics(t, func() { itemsOf(v) }, "a view kept past its callback")
		assert.Panics(t, func() { stepsOf(v) }, "a view kept past its callback")
	}
}

// Two owners can delete one half each of a character. The step between them sees
// U+FFFD, and the document is what one deletion of both halves leaves.
func TestUnit_DeleteStep_CanEndInsideACharacter(t *testing.T) {
	d, plain := New(WithClientID(7)), New(WithClientID(7))
	log := recordDeleteSteps(d, nil, nil, owned("B", 10, ClockRange{0, 1}), owned("C", 10, ClockRange{1, 1}))
	for _, update := range [][]byte{
		deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 2}}}),
		craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("\U00010000z"))),
	} {
		judgedApply(t, d, update, nil)
		judgedApply(t, plain, update, nil)
	}
	assert.Equal(t, []string{
		fmt.Sprintf("B#0 10:0+1 %q -> %q", "\U00010000z", "\uFFFDz"),
		fmt.Sprintf("C#1 10:1+1 %q -> %q", "\uFFFDz", "z"),
	}, log.last())
	assert.Equal(t, EncodeStateAsUpdateV1(plain, nil), EncodeStateAsUpdateV1(d, nil))
}

// Speculate asks for no owners, and nil callbacks still leave the steps to the
// commit note. Nil owners turn the steps off.
func TestUnit_Doc_SetDeleteOwnersIsOptIn(t *testing.T) {
	d := New(WithClientID(7))
	log := recordDeleteSteps(d, nil, nil, owned("B", 10, ClockRange{0, 1}))
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 3}}}), nil)
	supply := func(value string, clock uint64) []byte {
		return craftedUpdate(rootItem(ID{Client: 10, Clock: clock}, "t", nil, NewContentString(value)))
	}
	_, err := d.Speculate(12, [][]byte{supply("a", 0)}, func(*Transaction) error { return nil })
	require.NoError(t, err)
	require.Zero(t, log.asked)

	d.SetDeleteOwners(func(any) []DeleteOwner { return []DeleteOwner{owned("B", 10, ClockRange{0, 1})} }, nil, nil)
	judgedApply(t, d, supply("a", 0), nil)
	assert.Equal(t, []string{"B#0 10:0+1 <nil>"}, log.last())

	d.SetDeleteOwners(nil, nil, nil)
	judgedApply(t, d, supply("b", 1), nil)
	assert.Empty(t, log.last())
	assert.Empty(t, d.GetText("t").ToString())
	assert.Equal(t, 1, d.PendingStats().DeleteRanges)
}

// A page can let very many deletions wait, each a message of its own, and one
// update can then make all of them ready under the write lock.
func TestUnit_Doc_SetDeleteOwners_AStepCostsTheSameBesideManyOwners(t *testing.T) {
	const few, many = 100, 1000
	for _, shape := range []struct {
		name string
		at   func(i int) ID
	}{
		{"each of a client of its own", func(i int) ID { return ID{Client: ClientID(10 + i)} }},
		{"all of one client", func(i int) ID { return ID{Client: 10, Clock: uint64(2 * i)} }},
	} {
		t.Run(shape.name, func(t *testing.T) {
			perOwner := func(n int) (allocs, bytes float64) {
				items, owners := make([]*Item, 0, 2*n), make([]DeleteOwner, 0, n)
				ranges := map[ClientID][]DeleteRange{}
				for i := range n {
					at := shape.at(i)
					items = append(items, rootItem(at, "t", nil, NewContentString("x")), rootItem(ID{at.Client, at.Clock + 1}, "t", nil, NewContentString("y")))
					ranges[at.Client] = append(ranges[at.Client], DeleteRange{at.Clock, 1})
					owners = append(owners, owned(i, at.Client, ClockRange{at.Clock, 1}))
				}
				supply := craftedUpdate(items...)
				for range 2 { // the first is not counted: it fills what later ones reuse
					d := New(WithGC(false))
					text := d.GetText("t")
					require.NoError(t, ApplyUpdateV1(d, updateDeleting(ranges), "page"))
					steps, visited := 0, 0
					d.SetDeleteOwners(func(any) []DeleteOwner { return owners }, nil, func(v *ApplyView, _ DeleteStep) any {
						steps++
						v.EachStepItem(func(DeletedItem) bool { visited++; return true })
						return nil
					})
					var err error
					allocs, bytes = allocated(func() { err = ApplyUpdateV1(d, supply, "load") })
					require.NoError(t, err)
					require.Equal(t, n, steps)
					require.Equal(t, n, visited)
					require.Equal(t, n, text.Len())
				}
				return allocs / float64(n), bytes / float64(n)
			}

			allocs, bytes := perOwner(few)
			manyAllocs, manyBytes := perOwner(many)

			t.Logf("for each owner: %.0f allocations and %.0f bytes of %d, %.0f and %.0f of %d", allocs, bytes, few, manyAllocs, manyBytes, many)
			assert.Less(t, manyAllocs, 1.5*allocs)
			assert.Less(t, manyBytes, 1.5*bytes)
		})
	}
}

// The transaction keeps the character that a split cuts, and a substring would keep
// the whole text with it.
func TestUnit_Doc_SetDeleteOwners_ACutCharacterKeepsNoneOfItsText(t *testing.T) {
	d := New(WithGC(false))
	d.GetText("t")
	require.NoError(t, ApplyUpdateV1(d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString(strings.Repeat("\U0001F600", 8)))), "load"))
	text := d.store.clients[10][0].Content.(*ContentString).Str
	start := uintptr(unsafe.Pointer(unsafe.StringData(text)))
	d.SetDeleteOwners(func(any) []DeleteOwner { return nil }, nil, nil)
	kept := 0
	d.SetCommitNote(func(txn *Transaction, _ *ApplyView) any {
		for _, char := range txn.extras.bisected.chars {
			kept++
			at := uintptr(unsafe.Pointer(unsafe.StringData(char)))
			assert.False(t, start <= at && at < start+uintptr(len(text)))
		}
		return nil
	})

	require.NoError(t, ApplyUpdateV1(d, updateDeleting(map[ClientID][]DeleteRange{10: {{Clock: 5, Len: 1}}}), "load"))

	assert.Equal(t, 1, kept)
}
