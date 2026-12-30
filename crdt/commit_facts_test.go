package crdt

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// commitFactsRead is what one commit note read: its commit's insertions in
// their order, and its deletions sorted, since they have no promised order.
type commitFactsRead struct{ inserted, deleted []string }

func readCommitFacts(v *ApplyView) commitFactsRead {
	read := commitFactsRead{[]string{}, []string{}}
	v.EachCommittedInsert(func(item CommittedInsert) bool {
		read.inserted = append(read.inserted, fmt.Sprintf("%s +%d", insertedAs(item.InsertedItem), item.Len))
		return true
	})
	v.EachCommittedDelete(func(item DeletedItem) bool {
		read.deleted = append(read.deleted, deletedAs(item))
		return true
	})
	slices.Sort(read.deleted)
	return read
}

// recordCommitFacts makes d keep commit facts and records what each note reads.
func recordCommitFacts(d *Doc) *[]commitFactsRead {
	notes := []commitFactsRead{}
	d.SetCommitFacts(true)
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		notes = append(notes, readCommitFacts(v))
		return nil
	})
	return &notes
}

func TestUnit_ApplyView_CommittedFactsCoverLocalAndRemoteCommits(t *testing.T) {
	for _, f := range applyFormats {
		for _, judged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/judged=%t", f.name, judged), func(t *testing.T) {
				d := New(WithClientID(7))
				if judged {
					d.SetApplyCheck(passEverything)
				}
				notes := recordCommitFacts(d)

				require.NoError(t, applyIn(t, d, f.v2, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("abc")))))
				require.NoError(t, applyIn(t, d, f.v2, updateDeleting(
					map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 1}}},
					rootItem(ID{Client: 10}, "t", nil, NewContentString("abcde")),
				)))
				d.Transact(func(txn *Transaction) {
					txn.GetText("t").Insert(txn, 0, "xy", nil)
					txn.GetText("t").Delete(txn, 1, 2)
				})
				d.Transact(func(*Transaction) {})

				assert.Equal(t, []commitFactsRead{
					{[]string{`10:0 string "abc" +3`}, []string{}},
					{[]string{`10:3 string "de" +2`}, []string{`10:1 string "b" +1`}},
					{[]string{`7:0 string "xy" +2`}, []string{`10:0 string "a" +1`, `7:1 string "y" +1 new`}},
				}, *notes)
			})
		}
	}
}

// The commit's GC replaces what it both inserted and deleted, and its merge
// pass joins what it split, before the note runs. The note still reads what was
// inserted and what each deletion took.
func TestUnit_ApplyView_CommittedFactsOutliveTheCommitsGCAndMerges(t *testing.T) {
	d := New(WithClientID(7))
	notes := recordCommitFacts(d)
	k := strPtr("k")

	judgedApply(t, d, updateDeleting(
		map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}, {Clock: 3, Len: 1}}},
		rootItem(ID{Client: 10}, "x", nil, NewContentType(&NewYXmlElement("p").abstractType)),
		&Item{ID: ID{Client: 10, Clock: 1}, parentID: &ID{Client: 10}, Content: NewContentString("in")},
		rootItem(ID{Client: 10, Clock: 3}, "t", nil, NewContentString("out")),
		rootItem(ID{Client: 10, Clock: 6}, "m", k, NewContentAny("a", "b")),
		&Item{ID: ID{Client: 10, Clock: 8}, Origin: &ID{Client: 10, Clock: 7}, Content: NewContentAny("c")},
	), nil)

	assert.Equal(t, []commitFactsRead{{
		[]string{
			`10:0 type +1`, `10:1 string "in" +2`, `10:3 string "out" +3`,
			`10:6[k] b of [a b] +2`, `10:8[k] c of [c] +1`,
		},
		[]string{
			`10:0 type +1 new`, `10:1 string "in" +2 new`, `10:3 string "o" +1 new`,
			`10:6[k] b of [a b] +2 new`,
		},
	}}, *notes)
	assert.Equal(t, "ut", d.GetText("t").ToString())
}

// A split inside a supplementary character leaves U+FFFD in both halves of the
// document's text. The facts keep the character, in every kind of transaction.
func TestUnit_ApplyView_CommittedFactsKeepACharacterTheCommitSplit(t *testing.T) {
	const char = "\U00010000"
	split := insertedBetween(ID{Client: 20}, 0, "x")
	whole := map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 2}}}
	held := func(t *testing.T, d *Doc) {
		judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString(char))), nil)
	}
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *Doc)
		run   func(*testing.T, *Doc)
		want  commitFactsRead
	}{
		{"held text, unjudged", held, func(t *testing.T, d *Doc) {
			judgedApply(t, d, updateDeleting(whole, split), nil)
		}, commitFactsRead{[]string{`20:0 string "x" +1`}, []string{fmt.Sprintf("10:0 string %q +2", char)}}},
		{"held text, judged", func(t *testing.T, d *Doc) {
			held(t, d)
			d.SetApplyCheck(passEverything)
		}, func(t *testing.T, d *Doc) {
			judgedApply(t, d, updateDeleting(whole, split), nil)
		}, commitFactsRead{[]string{`20:0 string "x" +1`}, []string{fmt.Sprintf("10:0 string %q +2", char)}}},
		{"arriving text", nil, func(t *testing.T, d *Doc) {
			judgedApply(t, d, updateDeleting(whole, rootItem(ID{Client: 10}, "t", nil, NewContentString(char)), split), nil)
		}, commitFactsRead{
			[]string{fmt.Sprintf("10:0 string %q +2", char), `20:0 string "x" +1`},
			[]string{fmt.Sprintf("10:0 string %q +2 new", char)},
		}},
		{"local text", nil, func(_ *testing.T, d *Doc) {
			d.Transact(func(txn *Transaction) {
				text := txn.GetText("t")
				text.Insert(txn, 0, char, nil)
				text.Insert(txn, 1, "x", nil)
				text.Delete(txn, 0, text.Len())
			})
		}, commitFactsRead{
			[]string{fmt.Sprintf("7:0 string %q +2", char), `7:2 string "x" +1`},
			[]string{fmt.Sprintf("7:0 string %q +2 new", char), `7:2 string "x" +1 new`},
		}},
		// Nothing lies between these halves, so the commit's merge pass joins them.
		{"halves deleted by two applies", held, func(t *testing.T, d *Doc) {
			require.NoError(t, d.TransactE(func(txn *Transaction) error {
				for clock := range uint64(2) {
					if err := applyV1Txn(txn, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: clock, Len: 1}}})); err != nil {
						return err
					}
				}
				return nil
			}))
		}, commitFactsRead{[]string{}, []string{fmt.Sprintf("10:0 string %q +2", char)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := New(WithClientID(7))
			d.GetText("t")
			if tc.setup != nil {
				tc.setup(t, d)
			}
			notes := recordCommitFacts(d)
			tc.run(t, d)
			require.Len(t, *notes, 1)
			assert.ElementsMatch(t, tc.want.inserted, (*notes)[0].inserted)
			assert.Equal(t, tc.want.deleted, (*notes)[0].deleted)
		})
	}
}

// A parked struct and a parked deletion are facts of the commit that applies
// them. A drain the check refuses leaves none in its commit, and the later
// commit that lands it shows the whole of what it deletes.
func TestUnit_ApplyView_CommittedFactsOfADrainAreItsCommits(t *testing.T) {
	d := New(WithClientID(7))
	refuse := true
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		if v.Drained() && refuse {
			return errCheckRefused
		}
		return nil
	})
	judgedApply(t, d, craftedUpdate(&Item{ID: ID{Client: 20, Clock: 1}, Origin: &ID{Client: 20}, Content: NewContentString("U")}), nil)
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{20: {{Clock: 0, Len: 1}}}), nil)
	notes := recordCommitFacts(d)

	supply := craftedUpdate(rootItem(ID{Client: 20}, "t", nil, NewContentString("P")))
	require.ErrorIs(t, ApplyUpdateV1(d, supply, nil), ErrApplyCheckDrain)
	require.Equal(t, 1, d.PendingStats().Items)
	require.Equal(t, 1, d.PendingStats().DeleteRanges)
	refuse = false
	judgedApply(t, d, craftedUpdate(&Item{ID: ID{Client: 20, Clock: 1}, Origin: &ID{Client: 20}, Content: NewContentString("U")}), nil)

	assert.Equal(t, []commitFactsRead{
		{[]string{`20:0 string "P" +1`}, []string{}},
		{[]string{`20:1 string "U" +1`}, []string{`20:0 string "P" +1`}},
	}, *notes)
	assert.Equal(t, "U", d.GetText("t").ToString())
}

// A deletion that arrives before its target lands is applied in the target's
// own commit when the drain that follows the landing passes, and in a later
// commit when that drain is refused. Either commit shows the deleted content.
func TestUnit_ApplyView_CommittedDeletesNameWhatALandingsDrainTook(t *testing.T) {
	for _, refuseDrain := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused=%t", refuseDrain), func(t *testing.T) {
			d := newJudgedParkingDoc()
			judgedApply(t, d, craftedUpdate(&Item{ID: ID{Client: 10}, Origin: &ID{Client: 5}, Content: NewContentString("abc")}), "page")
			judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 2}}}), "page")
			d.SetJudgedOrigins(nil)
			refuse := refuseDrain
			d.SetApplyCheck(func(_ any, v *ApplyView) error {
				if v.Drained() && refuse {
					return errCheckRefused
				}
				return nil
			})
			notes := recordCommitFacts(d)

			judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 5}, "t", nil, NewContentString("P"))), "load")
			supplied := commitFactsRead{[]string{`5:0 string "P" +1`}, []string{}}
			landed := []string{`10:0 string "abc" +3`}
			if !refuseDrain {
				assert.Equal(t, []commitFactsRead{supplied, {landed, []string{`10:1 string "bc" +2 new`}}}, *notes)
				return
			}
			require.Equal(t, []commitFactsRead{supplied, {landed, []string{}}}, *notes)
			refuse = false
			judgedApply(t, d, craftedUpdate(&Item{ID: ID{Client: 10, Clock: 3}, Origin: &ID{Client: 10, Clock: 2}, Content: NewContentString("d")}), "load")
			assert.Equal(t, commitFactsRead{[]string{`10:3 string "d" +1`}, []string{`10:1 string "bc" +2`}}, (*notes)[2])
		})
	}
}

// A refused apply calls no note, and leaves nothing for the next commit's. A
// landing that is retried in one transaction shows only what landed.
func TestUnit_ApplyView_CommittedFactsKeepNothingOfARefusal(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 4}, "t", nil, NewContentString("held"))), "load")
	notes := recordCommitFacts(d)
	d.SetApplyCheck(refuseEverything)
	refused := updateDeleting(map[ClientID][]DeleteRange{4: {{Clock: 0, Len: 1}}}, rootItem(ID{Client: 9}, "t", nil, NewContentString("no")))
	requireCheckRefused(t, ApplyUpdateV1(d, refused, "page"), errCheckRefused)
	require.Empty(t, *notes)

	judgedApply(t, d, craftedUpdate(
		&Item{ID: ID{Client: 10}, Origin: &ID{Client: 5}, Content: NewContentString("bad")},
		&Item{ID: ID{Client: 20}, Origin: &ID{Client: 5}, Content: NewContentString("good")},
	), "page")
	*notes = nil
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		for _, item := range v.Inserted(d.share["t"]) {
			if item.ID.Client == 10 {
				return &RefusedItemsError{Items: []ID{item.ID}, Cause: errCheckRefused}
			}
		}
		return nil
	})
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 5}, "t", nil, NewContentString("P"))), "load")

	assert.Equal(t, []commitFactsRead{
		{[]string{`5:0 string "P" +1`}, []string{}},
		{[]string{`20:0 string "good" +4`}, []string{}},
	}, *notes)
}

// The format cleanup that follows a remote apply is a commit of its own.
func TestUnit_ApplyView_CommittedDeletesCoverTheFormatCleanup(t *testing.T) {
	d := New(WithClientID(21))
	d.Transact(func(txn *Transaction) { txn.GetText("text").Insert(txn, 0, "ab", nil) })
	a, b := d.Clone(WithClientID(12)), d.Clone(WithClientID(13))
	format := func(txn *Transaction) { txn.GetText("text").Format(txn, 0, 2, Attributes{"bold": true}) }
	require.NoError(t, d.ApplyUpdate(captureLocalUpdate(a, format)))
	second := captureLocalUpdate(b, format)
	notes := recordCommitFacts(d)

	require.NoError(t, d.ApplyUpdate(second))

	require.Len(t, *notes, 2)
	assert.NotEmpty(t, (*notes)[0].inserted)
	assert.Empty(t, (*notes)[1].inserted)
	assert.NotEmpty(t, (*notes)[1].deleted)
}

// Parent is the type an item was inserted under, nil under a root that no
// handle was opened for, and the opened root also where the transaction opened
// it after the insertion.
func TestUnit_CommittedInsert_ParentIsTheOpenedType(t *testing.T) {
	d := New(WithClientID(7))
	d.SetCommitFacts(true)
	parents := map[ClientID]SharedType{}
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		v.EachCommittedInsert(func(item CommittedInsert) bool {
			parents[item.ID.Client] = item.Parent
			return true
		})
		return nil
	})
	opened := d.GetText("opened")
	var late *YText
	require.NoError(t, d.TransactE(func(txn *Transaction) error {
		if err := applyV1Txn(txn, craftedUpdate(
			rootItem(ID{Client: 10}, "opened", nil, NewContentString("a")),
			rootItem(ID{Client: 20}, "late", nil, NewContentString("b")),
			rootItem(ID{Client: 30}, "never", nil, NewContentString("c")),
		)); err != nil {
			return err
		}
		late = txn.GetText("late")
		return nil
	}))
	require.Len(t, parents, 3)
	assert.Same(t, opened, parents[10])
	assert.Same(t, late, parents[20])
	assert.Nil(t, parents[30])
}

// What a visit is given is its own: changing it changes neither the document
// nor what the next visit is given.
func TestUnit_CommittedInsert_ContentIsTheVisitsOwnCopy(t *testing.T) {
	d := New(WithClientID(7), WithGC(false))
	d.SetCommitFacts(true)
	k := strPtr("k")
	values := func() []any { return []any{map[string]any{"in": []any{"deep", []byte{1}}}, "last"} }
	update := updateDeleting(
		map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 9}}},
		rootItem(ID{Client: 10}, "a", nil, NewContentAny(values()...)),
		rootItem(ID{Client: 10, Clock: 2}, "m", k, NewContentAny(values()...)),
		rootItem(ID{Client: 10, Clock: 4}, "a", nil, NewContentBinary([]byte{1, 2})),
		rootItem(ID{Client: 10, Clock: 5}, "t", nil, NewContentEmbed(map[string]any{"src": "x"})),
		rootItem(ID{Client: 10, Clock: 6}, "t", nil, NewContentString("abc")),
	)
	spoil := func(content any, vals []any) {
		for _, v := range vals {
			if m, ok := v.(map[string]any); ok {
				m["in"].([]any)[0], m["in"].([]any)[1].([]byte)[0] = "spoilt", 9
				m["more"] = true
			}
		}
		if len(vals) > 0 {
			vals[len(vals)-1] = "spoilt"
		}
		switch c := content.(type) {
		case *ContentAny:
			c.Vals = c.Vals[:1]
		case *ContentBinary:
			c.Data[0] = 9
		case *ContentEmbed:
			c.Val.(map[string]any)["src"] = "spoilt"
		case *ContentString:
			c.Splice(1)
		}
	}
	valuesOf := func(content any, vals []any) []any {
		if c, ok := content.(*ContentAny); ok {
			return c.Vals
		}
		return vals
	}
	var first, second commitFactsRead
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		first = readCommitFacts(v)
		v.EachCommittedInsert(func(item CommittedInsert) bool {
			spoil(item.Content, valuesOf(item.Content, item.Values))
			return true
		})
		v.EachCommittedDelete(func(item DeletedItem) bool {
			spoil(item.Content, valuesOf(item.Content, item.Values))
			return true
		})
		second = readCommitFacts(v)
		return nil
	})

	judgedApply(t, d, update, nil)

	require.Len(t, first.inserted, 5)
	require.NotEmpty(t, first.deleted)
	assert.Equal(t, first, second)
	untouched := New(WithClientID(8), WithGC(false))
	judgedApply(t, untouched, update, nil)
	assert.Equal(t, EncodeStateAsUpdateV1(untouched, nil), EncodeStateAsUpdateV1(d, nil))
}

// A local writer still holds the lists, maps and bytes it inserted, and can
// change them before the commit. The commit note reads what was inserted.
func TestUnit_CommittedInsert_ContentIsWhatTheWriterInserted(t *testing.T) {
	d := New(WithClientID(7))
	d.SetCommitFacts(true)
	read := map[uint64]any{}
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		v.EachCommittedInsert(func(item CommittedInsert) bool {
			switch c := item.Content.(type) {
			case *ContentAny:
				read[item.ID.Clock] = c.Vals
			case *ContentEmbed:
				read[item.ID.Clock] = c.Val
			default:
				read[item.ID.Clock] = item.Values
			}
			return true
		})
		return nil
	})
	d.Transact(func(txn *Transaction) {
		list, entry, data := []any{"in"}, map[string]any{"in": []any{"deep"}}, []byte{1}
		txn.GetArray("a").Insert(txn, 0, []any{list, data})
		txn.GetMap("m").Set(txn, "k", entry)
		txn.GetText("t").InsertEmbed(txn, 0, map[string]any{"data": data}, nil)
		list[0], data[0], entry["in"].([]any)[0], entry["more"] = "changed", 9, "changed", true
	})
	assert.Equal(t, map[uint64]any{
		0: []any{[]any{"in"}, []byte{1}},
		2: []any{map[string]any{"in": []any{"deep"}}},
		3: map[string]any{"data": []byte{1}},
	}, read)
}

func TestUnit_Doc_SetCommitFactsIsOptIn(t *testing.T) {
	d := New(WithClientID(7))
	insert := func(txn *Transaction) {
		assert.Nil(t, txn.extras, "a commit that keeps no facts holds nothing for them")
		txn.GetText("t").Insert(txn, 0, "ab", nil)
		txn.GetText("t").Delete(txn, 0, 1)
	}
	d.SetCommitFacts(true)
	d.Transact(insert)
	d.SetCommitFacts(false)
	var notes []commitFactsRead
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		notes = append(notes, readCommitFacts(v))
		return nil
	})
	d.Transact(insert)
	assert.Equal(t, []commitFactsRead{{[]string{}, []string{}}}, notes)

	d.SetCommitFacts(true)
	d.Transact(func(txn *Transaction) { txn.GetText("t").Insert(txn, 0, "c", nil) })
	assert.Equal(t, commitFactsRead{[]string{`7:4 string "c" +1`}, []string{}}, notes[1])
}

// Only the commit note reads the facts, and each visitor stops when told to.
func TestUnit_ApplyView_CommittedFactsAreReadOnlyInTheCommitNote(t *testing.T) {
	d := New(WithClientID(7))
	d.SetCommitFacts(true)
	var checked, outside commitFactsRead
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		checked = readCommitFacts(v)
		return nil
	})
	var kept *ApplyView
	var committed *Transaction
	inserted, deleted := 0, 0
	d.SetCommitNote(func(txn *Transaction, v *ApplyView) any {
		kept, committed = v, txn
		v.EachCommittedInsert(func(CommittedInsert) bool { inserted++; return false })
		v.EachCommittedDelete(func(DeletedItem) bool { deleted++; return false })
		return nil
	})
	judgedApply(t, d, updateDeleting(
		map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}}, 20: {{Clock: 0, Len: 1}}},
		rootItem(ID{Client: 10}, "t", nil, NewContentString("a")),
		rootItem(ID{Client: 20}, "t", nil, NewContentString("b")),
	), nil)
	d.View(func(v *ApplyView) { outside = readCommitFacts(v) })

	nothing := commitFactsRead{[]string{}, []string{}}
	assert.Equal(t, nothing, checked)
	assert.Equal(t, nothing, outside)
	assert.Equal(t, 1, inserted)
	assert.Equal(t, 1, deleted)
	assert.Nil(t, committed.extras, "a retained transaction keeps no facts")
	assert.Panics(t, func() { kept.EachCommittedInsert(func(CommittedInsert) bool { return true }) })
	assert.Panics(t, func() { kept.EachCommittedDelete(func(DeletedItem) bool { return true }) })
}

// A panic in the transaction's function commits what it did, and a panic in
// the note does not undo the commit. Neither leaves facts for the next commit.
func TestUnit_ApplyView_CommittedFactsAreTheirCommitsAfterAPanic(t *testing.T) {
	d := New(WithClientID(7))
	notes := []commitFactsRead{}
	var fail error
	d.SetCommitFacts(true)
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		notes = append(notes, readCommitFacts(v))
		if fail != nil {
			panic(fail)
		}
		return nil
	})
	inFn, inNote := errors.New("in the function"), errors.New("in the note")
	assert.PanicsWithValue(t, inFn, func() {
		d.Transact(func(txn *Transaction) {
			txn.GetText("t").Insert(txn, 0, "ab", nil)
			txn.GetText("t").Delete(txn, 0, 1)
			panic(inFn)
		})
	})
	fail = inNote
	assert.PanicsWithValue(t, inNote, func() {
		d.Transact(func(txn *Transaction) { txn.GetText("t").Insert(txn, 1, "c", nil) })
	})
	fail = nil
	d.Transact(func(txn *Transaction) { txn.GetText("t").Insert(txn, 2, "d", nil) })

	assert.Equal(t, []commitFactsRead{
		{[]string{`7:0 string "ab" +2`}, []string{`7:0 string "a" +1 new`}},
		{[]string{`7:2 string "c" +1`}, []string{}},
		{[]string{`7:3 string "d" +1`}, []string{}},
	}, notes)
}

// Clock answers for one client in every kind of view, and counts a GC struct,
// which the facts leave out.
func TestUnit_ApplyView_ClockCountsAGCStructInEveryView(t *testing.T) {
	d := New(WithClientID(7))
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("abc"))), nil)
	clocks := map[string][]uint64{}
	read := func(where string, v *ApplyView) {
		clocks[where] = []uint64{v.Clock(10), v.Clock(20), v.Clock(30)}
	}
	d.SetApplyCheck(func(_ any, v *ApplyView) error { read("check", v); return nil })
	d.SetCommitFacts(true)
	facts := commitFactsRead{}
	var kept *ApplyView
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		read("note", v)
		facts, kept = readCommitFacts(v), v
		return nil
	})
	d.View(func(v *ApplyView) { read("before", v) })
	judgedApply(t, d, craftedUpdate(&Item{ID: ID{Client: 20}, Content: NewContentDeleted(4), Deleted: true}), nil)
	d.View(func(v *ApplyView) { read("after", v) })

	assert.Equal(t, map[string][]uint64{
		"before": {3, 0, 0}, "check": {3, 4, 0}, "note": {3, 4, 0}, "after": {3, 4, 0},
	}, clocks)
	assert.Equal(t, commitFactsRead{[]string{}, []string{}}, facts)
	assert.Panics(t, func() { kept.Clock(10) })
}

// Speculate commits nothing, so it calls no note and changes no later one's
// facts.
func TestUnit_Speculate_KeepsNoCommitFacts(t *testing.T) {
	d := New(WithClientID(7))
	notes := recordCommitFacts(d)
	_, err := d.Speculate(12, nil, func(txn *Transaction) error {
		assert.Nil(t, txn.extras)
		txn.GetText("t").Insert(txn, 0, "tried", nil)
		return nil
	})
	require.NoError(t, err)
	d.Transact(func(txn *Transaction) { txn.GetText("t").Insert(txn, 0, "a", nil) })
	assert.Equal(t, []commitFactsRead{{[]string{`7:0 string "a" +1`}, []string{}}}, *notes)
}
