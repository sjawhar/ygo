package crdt

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rootItem is a struct for craftedUpdate that names its root on the wire,
// under key, or in the root's sequence when key is nil.
func rootItem(id ID, root string, key *string, content Content) *Item {
	return &Item{ID: id, Parent: &abstractType{name: root}, ParentSub: key, Content: content}
}

// insertedAs is item as these tests compare it: its ID, its key, its content
// and, where Values is set, those values.
func insertedAs(item InsertedItem) string {
	as := fmt.Sprintf("%d:%d", item.ID.Client, item.ID.Clock)
	if item.Key != "" {
		as += "[" + item.Key + "]"
	}
	switch c := item.Content.(type) {
	case *ContentString:
		as += fmt.Sprintf(" string %q", c.Str)
	case *ContentDeleted:
		as += fmt.Sprintf(" deleted %d", c.Len())
	case *ContentAny:
		as += fmt.Sprintf(" any %v", c.Vals)
	case *ContentJSON:
		as += fmt.Sprintf(" json %v", c.Vals)
	case *ContentDoc:
		as += " doc " + c.Doc.guid
	case *ContentType:
		as += " type"
	case SharedType:
		as += " keyed type"
	default:
		as += fmt.Sprintf(" %v", c)
	}
	if item.Values != nil {
		as += fmt.Sprintf(" of %v", item.Values)
	}
	return as
}

// eachInserted is every item EachInserted visits, in its order.
func eachInserted(v *ApplyView) []string {
	visited := []string{}
	v.EachInserted(func(item InsertedItem) bool {
		visited = append(visited, insertedAs(item))
		return true
	})
	return visited
}

// recordInserted sets d's apply check to one that records what EachInserted
// visits in each of its runs and answers the run with judge.
func recordInserted(d *Doc, judge func(v *ApplyView) error) *[][]string {
	runs := [][]string{}
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		runs = append(runs, eachInserted(v))
		return judge(v)
	})
	return &runs
}

func passInserted(*ApplyView) error { return nil }

// The walk covers roots no handle was opened for and types nested in them,
// which Inserted cannot be asked for, in the order the structs integrated and
// not one parent after another. A second walk in the same run starts again.
func TestUnit_ApplyView_EachInsertedVisitsEveryParentInIntegrationOrder(t *testing.T) {
	w := New(WithClientID(10))
	text, hiddenMap, hiddenXML := w.GetText("t"), w.GetMap("hidden map"), w.GetXmlFragment("hidden xml")
	w.Transact(func(txn *Transaction) {
		text.Insert(txn, 0, "a", nil)
		hiddenMap.Set(txn, "k", "v")
		text.Insert(txn, 1, "b", nil)
		element, inner := NewYXmlElement("p"), NewYXmlText()
		hiddenXML.InsertElement(txn, 0, element)
		element.SetAttribute(txn, "level", "1")
		element.InsertText(txn, 0, inner)
		inner.Insert(txn, 0, "deep", nil)
		text.Insert(txn, 2, "c", nil)
	})

	d := New(WithClientID(7))
	opened := d.GetText("t")
	var first, second, underText []string
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		assert.IsType(t, &rawType{}, d.share["hidden map"], "the map root is not opened")
		assert.IsType(t, &rawType{}, d.share["hidden xml"], "the XML root is not opened")
		first, second = eachInserted(v), eachInserted(v)
		for _, item := range v.Inserted(opened) {
			underText = append(underText, insertedAs(item))
		}
		return nil
	})
	judgedApply(t, d, EncodeStateAsUpdateV1(w, nil), nil)

	want := []string{
		`10:0 string "a"`,
		`10:1[k] v of [v]`,
		`10:2 string "b"`,
		`10:3 type`,
		`10:4[level] 1 of [1]`,
		`10:5 type`,
		`10:6 string "deep"`,
		`10:10 string "c"`,
	}
	assert.Equal(t, want, first)
	assert.Equal(t, want, second, "a second walk of the same run")
	assert.Equal(t, []string{`10:0 string "a"`, `10:2 string "b"`, `10:10 string "c"`}, underText, "Inserted of the opened root")
}

// A keyed run of plain values shows only its last one to a reader of the map,
// and Values holds the ones before it too. Content stays that last value.
func TestUnit_InsertedItem_ValuesHoldsEveryValueOfAKeyedPlainEntryAlone(t *testing.T) {
	k, empty := strPtr("k"), strPtr("")
	for _, f := range applyFormats {
		for _, tc := range []struct {
			name    string
			key     *string
			content Content
			want    string
		}{
			{"keyed any", k, NewContentAny("first", "second"), `10:0[k] second of [first second]`},
			{"keyed JSON", k, NewContentJSON("first", "second"), `10:0[k] second of [first second]`},
			{"any under the empty key", empty, NewContentAny("first", "second"), `10:0 second of [first second]`},
			{"sequence any", nil, NewContentAny("first", "second"), `10:0 any [first second]`},
			{"sequence JSON", nil, NewContentJSON("first", "second"), `10:0 json [first second]`},
			{"keyed string", k, NewContentString("text"), `10:0[k] string "text"`},
			{"keyed type", k, NewContentType(&NewYXmlElement("p").abstractType), `10:0[k] keyed type`},
			{"type under the empty key", empty, NewContentType(&NewYXmlElement("p").abstractType), `10:0 keyed type`},
			{"sequence type", nil, NewContentType(&NewYXmlElement("p").abstractType), `10:0 type`},
		} {
			t.Run(f.name+"/"+tc.name, func(t *testing.T) {
				d := New(WithClientID(7))
				var visited, listed []string
				d.SetApplyCheck(func(_ any, v *ApplyView) error {
					visited = eachInserted(v)
					for _, item := range v.Inserted(d.share["hidden"]) {
						listed = append(listed, insertedAs(item))
					}
					return nil
				})
				require.NoError(t, applyIn(t, d, f.v2, craftedUpdate(rootItem(ID{Client: 10}, "hidden", tc.key, tc.content))))
				assert.Equal(t, []string{tc.want}, visited)
				assert.Equal(t, []string{tc.want}, listed, "Inserted of the same parent")
			})
		}
	}
}

// What a sender resends is not new: a struct the document holds is not
// visited, one it holds a part of is visited as the part it lacked, and an
// update that brings nothing new runs no check at all.
func TestUnit_ApplyView_EachInsertedVisitsOnlyWhatAResendAdds(t *testing.T) {
	held := rootItem(ID{Client: 10}, "hidden", nil, NewContentString("held"))
	d := New(WithClientID(7))
	judgedApply(t, d, craftedUpdate(held, rootItem(ID{Client: 10, Clock: 4}, "hidden", strPtr("k"), NewContentAny("first"))), nil)
	runs := recordInserted(d, passInserted)

	resend := craftedUpdate(held, rootItem(ID{Client: 10, Clock: 4}, "hidden", strPtr("k"), NewContentAny("first", "second", "third")))
	judgedApply(t, d, resend, nil)
	want := [][]string{{`10:5[k] third of [second third]`}}
	assert.Equal(t, want, *runs)

	judgedApply(t, d, resend, nil)
	assert.Equal(t, want, *runs, "the same update again")
}

// What the check is shown is what arrived, whatever the rest of the same
// update does to it: a later struct whose origin lies inside an earlier one
// splits it, and the update's own delete set deletes it.
func TestUnit_ApplyView_EachInsertedKeepsContentTheSameUpdateSplitsAndDeletes(t *testing.T) {
	k := strPtr("k")
	for _, tc := range []struct {
		name    string
		key     *string
		content Content
		want    []string
	}{
		{"keyed string", k, NewContentString("abc"), []string{`10:0[k] string "abc"`, `10:3[k] string "x"`}},
		{"keyed any", k, NewContentAny("a", "b", "c"), []string{`10:0[k] c of [a b c]`, `10:3[k] string "x"`}},
		{"keyed JSON", k, NewContentJSON("a", "b", "c"), []string{`10:0[k] c of [a b c]`, `10:3[k] string "x"`}},
		{"keyed deleted", k, NewContentDeleted(3), []string{`10:0[k] deleted 3`, `10:3[k] string "x"`}},
		{"sequence string", nil, NewContentString("abc"), []string{`10:0 string "abc"`, `10:3 string "x"`}},
		{"sequence any", nil, NewContentAny("a", "b", "c"), []string{`10:0 any [a b c]`, `10:3 string "x"`}},
		{"sequence JSON", nil, NewContentJSON("a", "b", "c"), []string{`10:0 json [a b c]`, `10:3 string "x"`}},
		{"sequence deleted", nil, NewContentDeleted(3), []string{`10:0 deleted 3`, `10:3 string "x"`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deletes := newDeleteSet()
			deletes.add(ID{Client: 10}, 3)
			update := encodeStructStoreV1(map[ClientID][]*Item{10: {
				rootItem(ID{Client: 10}, "hidden", tc.key, tc.content),
				{ID: ID{Client: 10, Clock: 3}, Origin: &ID{Client: 10}, Content: NewContentString("x")},
			}}, deletes, nil)

			d := New(WithClientID(7))
			var visited []string
			d.SetApplyCheck(func(_ any, v *ApplyView) error {
				left := d.store.Find(ID{Client: 10})
				assert.Equal(t, uint64(1), left.Content.Len(), "the first struct is split before the check runs")
				assert.True(t, left.Deleted, "the first struct is deleted before the check runs")
				visited = eachInserted(v)
				return nil
			})
			judgedApply(t, d, update, nil)
			assert.Equal(t, tc.want, visited)
		})
	}
}

// A document with a check refuses a subdocument in an update, so one reaches a
// check only from the queue, where the document parked it before it had a
// check. It has no plain value, so its content wrapper names it, keyed or not.
func TestUnit_ApplyView_EachInsertedVisitsASubdocumentADrainLands(t *testing.T) {
	d := New(WithClientID(7))
	judgedApply(t, d, craftedUpdate(
		rootItem(ID{Client: 10, Clock: 1}, "hidden", nil, NewContentDoc(New(WithGUID("in-sequence")))),
		rootItem(ID{Client: 10, Clock: 2}, "hidden", strPtr("k"), NewContentDoc(New(WithGUID("under-key")))),
	), nil)
	require.Equal(t, 2, d.PendingStats().Items, "both subdocuments wait for the clock before them")
	runs := recordInserted(d, passInserted)

	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("P"))), nil)

	assert.Equal(t, [][]string{
		{`10:0 string "P"`},
		{`10:0 string "P"`, `10:1 doc in-sequence`, `10:2[k] doc under-key`},
	}, *runs)
}

// A struct that only parks is not visited. The run on the drain that lands it
// visits the update's items again, which the run before it judged, and then
// the drain's.
func TestUnit_ApplyView_EachInsertedVisitsAParkedStructOnlyInTheDrainThatLandsIt(t *testing.T) {
	d := New(WithClientID(7))
	runs := recordInserted(d, passInserted)

	judgedApply(t, d, craftedUpdate(
		rootItem(ID{Client: 20}, "hidden", nil, NewContentString("now")),
		rootItem(ID{Client: 10, Clock: 1}, "hidden", nil, NewContentString("later")),
	), nil)
	require.Equal(t, 1, d.PendingStats().Items)
	assert.Equal(t, [][]string{{`20:0 string "now"`}}, *runs)

	*runs = nil
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("P"))), nil)
	require.Equal(t, 0, d.PendingStats().Items)
	assert.Equal(t, [][]string{
		{`10:0 string "P"`},
		{`10:0 string "P"`, `10:1 string "later"`},
	}, *runs)
}

// Where the update itself only parks and its drain lands an older struct, the
// one run is the drain's, and it visits what the drain landed alone.
func TestUnit_ApplyView_EachInsertedOfADrainWhoseUpdateOnlyParks(t *testing.T) {
	base := checkBase(t)
	d := ownClockParked(t, base)
	runs := recordInserted(d, passInserted)
	judgedApply(t, d, onlyParks(t, base), nil)
	require.Equal(t, 1, d.PendingStats().Items, "the update's own struct is still parked")
	assert.Equal(t, [][]string{{`4:0 string "after"`}}, *runs)
}

// A guarded landing and the drain it runs are two applies in one transaction,
// so each run visits its own structs: the landing's not the supply's, and the
// drain's not the landing's.
func TestUnit_ApplyView_EachInsertedOfAGuardedLandingAndItsDrain(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10, Clock: 1}, "hidden", strPtr("k"), NewContentAny("first", "second"))), "page")
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10, Clock: 3}, "hidden", nil, NewContentString("ordinary"))), "load")
	stats := d.PendingStats()
	require.Equal(t, 1, stats.Guarded)
	require.Equal(t, 1, stats.Items)
	// With no selector the supply, the landing and the landing's drain are
	// each judged.
	d.SetJudgedOrigins(nil)
	runs := recordInserted(d, passInserted)

	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("P"))), "load")

	assert.Equal(t, [][]string{
		{`10:0 string "P"`},
		{`10:1[k] second of [first second]`},
		{`10:3 string "ordinary"`},
	}, *runs)
}

// A landing that drops the items its check refused is tried again with the
// rest, and the second run visits none of what was dropped.
func TestUnit_ApplyView_EachInsertedOfALandingTriedAgainLeavesOutWhatWasRefused(t *testing.T) {
	p, bad := guardedPair(t, 10, "bad")
	q, good := guardedPair(t, 20, "good")
	supply, err := MergeUpdatesV1(p, q)
	require.NoError(t, err)
	d := newJudgedParkingDoc()
	judgedApply(t, d, bad, "page")
	judgedApply(t, d, good, "page")
	runs := recordInserted(d, func(v *ApplyView) error {
		var refused []ID
		v.EachInserted(func(item InsertedItem) bool {
			if item.ID.Client == 10 {
				refused = append(refused, item.ID)
			}
			return true
		})
		if len(refused) == 0 {
			return nil
		}
		return &RefusedItemsError{Items: refused, Cause: errCheckRefused}
	})

	judgedApply(t, d, supply, "load")

	assert.Equal(t, [][]string{
		{`20:1 string "good"`, `10:1 string "bad"`},
		{`20:1 string "good"`},
	}, *runs)
}

// Nothing of a refused update, or of a refused drain, is visited by a later
// apply, and a struct the refused drain parked again is visited once by the
// drain that lands it.
func TestUnit_ApplyView_EachInsertedKeepsNothingOfARefusal(t *testing.T) {
	d := New(WithClientID(7))
	refuseUpdate, refuseDrain := true, true
	runs := recordInserted(d, func(v *ApplyView) error {
		if v.Drained() && refuseDrain || !v.Drained() && refuseUpdate {
			return errCheckRefused
		}
		return nil
	})
	first := ID{Client: 10}

	err := ApplyUpdateV1(d, craftedUpdate(rootItem(first, "hidden", nil, NewContentString("refused"))), nil)
	requireCheckRefused(t, err, errCheckRefused)
	assert.Equal(t, [][]string{{`10:0 string "refused"`}}, *runs)

	*runs, refuseUpdate = nil, false
	judgedApply(t, d, craftedUpdate(&Item{ID: ID{Client: 4}, Origin: &first, Content: NewContentString("parked")}), nil)
	assert.Empty(t, *runs, "an update that only parks runs no check")
	err = ApplyUpdateV1(d, craftedUpdate(rootItem(first, "hidden", nil, NewContentString("P"))), nil)
	require.ErrorIs(t, err, ErrApplyCheckDrain)
	assert.Equal(t, [][]string{
		{`10:0 string "P"`},
		{`10:0 string "P"`, `4:0 string "parked"`},
	}, *runs)

	*runs, refuseDrain = nil, false
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10, Clock: 1}, "hidden", nil, NewContentString("Q"))), nil)
	assert.Equal(t, [][]string{
		{`10:1 string "Q"`},
		{`10:1 string "Q"`, `4:0 string "parked"`},
	}, *runs)
}

// A GC struct has no parent and holds no content, so there is nothing of it
// to judge.
func TestUnit_ApplyView_EachInsertedLeavesOutAGCStruct(t *testing.T) {
	d := New(WithClientID(7))
	runs := recordInserted(d, passInserted)
	judgedApply(t, d, craftedUpdate(
		&Item{ID: ID{Client: 10}, Content: NewContentDeleted(2), Deleted: true},
		rootItem(ID{Client: 10, Clock: 2}, "hidden", nil, NewContentString("after")),
	), nil)
	assert.Equal(t, [][]string{{`10:2 string "after"`}}, *runs)
	assert.Equal(t, uint64(7), d.StateVector().Clock(10), "the two clocks of the GC struct and the five of the text are held")
}

func TestUnit_ApplyView_EachInsertedStopsWhenVisitReturnsFalse(t *testing.T) {
	d := New(WithClientID(7))
	var visited []string
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		v.EachInserted(func(item InsertedItem) bool {
			visited = append(visited, insertedAs(item))
			return len(visited) < 2
		})
		return nil
	})
	judgedApply(t, d, craftedUpdate(
		rootItem(ID{Client: 10}, "one", nil, NewContentString("a")),
		rootItem(ID{Client: 10, Clock: 1}, "two", nil, NewContentString("b")),
		rootItem(ID{Client: 10, Clock: 2}, "three", nil, NewContentString("c")),
	), nil)
	assert.Equal(t, []string{`10:0 string "a"`, `10:1 string "b"`}, visited)
}

// A commit note and a View callback have a live view and no apply to judge, so
// they are shown nothing, also right after an apply that inserted. A view kept
// past its check panics, as its other reads do.
func TestUnit_ApplyView_EachInsertedVisitsNothingOutsideAnApplyCheck(t *testing.T) {
	d := New(WithClientID(7))
	var kept *ApplyView
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		kept = v
		assert.Len(t, eachInserted(v), 1, "the check itself")
		return nil
	})
	notes := 0
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		notes++
		assert.Empty(t, eachInserted(v), "a commit note")
		return nil
	})
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("a"))), nil)
	require.NotNil(t, kept)
	require.Equal(t, 1, notes)

	d.View(func(v *ApplyView) { assert.Empty(t, eachInserted(v), "a View callback") })
	assert.Panics(t, func() { eachInserted(kept) }, "a view kept past its check")
}
