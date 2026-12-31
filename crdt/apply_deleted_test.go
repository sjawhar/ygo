package crdt

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deletedAs is item as these tests compare it: what insertedAs shows of an
// inserted item, the clocks it covers, and whether the same apply inserted it.
func deletedAs(item DeletedItem) string {
	as := insertedAs(InsertedItem{ID: item.ID, Key: item.Key, Content: item.Content, Type: item.Type, Values: item.Values})
	as += fmt.Sprintf(" +%d", item.Len)
	if item.Inserted {
		as += " new"
	}
	return as
}

// eachDeleted is every item EachDeleted visits, sorted, since it promises no
// order.
func eachDeleted(v *ApplyView) []string {
	visited := []string{}
	v.EachDeleted(func(item DeletedItem) bool {
		visited = append(visited, deletedAs(item))
		return true
	})
	slices.Sort(visited)
	return visited
}

// eachPendingDelete is every range EachPendingDelete visits, sorted.
func eachPendingDelete(v *ApplyView) []string {
	visited := []string{}
	v.EachPendingDelete(func(id ID, length uint64) bool {
		visited = append(visited, fmt.Sprintf("%d:%d +%d", id.Client, id.Clock, length))
		return true
	})
	slices.Sort(visited)
	return visited
}

// deletionRun is what one run of the apply check is shown.
type deletionRun struct {
	drained                    bool
	inserted, deleted, pending []string
}

// recordDeletions sets d's apply check to one that records each of its runs
// and answers the run with judge.
func recordDeletions(d *Doc, judge func(v *ApplyView) error) *[]deletionRun {
	runs := []deletionRun{}
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		runs = append(runs, deletionRun{v.Drained(), eachInserted(v), eachDeleted(v), eachPendingDelete(v)})
		return judge(v)
	})
	return &runs
}

func passDeletions(*ApplyView) error { return nil }

// deletedIn is what each run of runs was shown deleted.
func deletedIn(runs []deletionRun) [][]string {
	deleted := make([][]string, 0, len(runs))
	for _, run := range runs {
		deleted = append(deleted, run.deleted)
	}
	return deleted
}

// updateDeleting is a V1 update of items that also deletes ranges.
func updateDeleting(ranges map[ClientID][]DeleteRange, items ...*Item) []byte {
	perClient := map[ClientID][]*Item{}
	for _, item := range items {
		perClient[item.ID.Client] = append(perClient[item.ID.Client], item)
	}
	deletes := newDeleteSet()
	for client, deleted := range ranges {
		for _, r := range deleted {
			deletes.add(ID{Client: client, Clock: r.Clock}, r.Len)
		}
	}
	return encodeStructStoreV1(perClient, deletes, nil)
}

// A deletion of part of a held run shows that part alone, with the content the
// commit's GC then removes. What an earlier update deleted is not shown again,
// so a resend shows nothing and a wider range shows only the rest of it.
func TestUnit_ApplyView_EachDeletedVisitsOnlyWhatAnUpdateNewlyDeletes(t *testing.T) {
	for _, f := range applyFormats {
		t.Run(f.name, func(t *testing.T) {
			d := New(WithClientID(7))
			require.NoError(t, applyIn(t, d, f.v2, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("abcdef")))))
			runs := recordDeletions(d, passDeletions)

			part := deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 2}}})
			require.NoError(t, applyIn(t, d, f.v2, part))
			want := [][]string{{`10:1 string "bc" +2`}}
			assert.Equal(t, want, deletedIn(*runs))
			assert.IsType(t, &ContentDeleted{}, d.store.Find(ID{Client: 10, Clock: 1}).Content, "the GC ran after the check")

			require.NoError(t, applyIn(t, d, f.v2, part))
			assert.Equal(t, want, deletedIn(*runs), "the same update again")

			*runs = nil
			require.NoError(t, applyIn(t, d, f.v2, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 4}}})))
			assert.Equal(t, [][]string{{`10:0 string "a" +1`, `10:3 string "d" +1`}}, deletedIn(*runs), "a range around the first")
		})
	}
}

// Ranges of one update that overlap, that are out of order, or that split what
// an earlier one of them deleted show each clock once and with its content.
func TestUnit_ApplyView_EachDeletedVisitsEachClockOnceWhereRangesOverlap(t *testing.T) {
	const text = "abcdef"
	for _, tc := range []struct {
		name   string
		ranges []DeleteRange
		want   string
	}{
		{"the second repeats the first", []DeleteRange{{Clock: 1, Len: 3}, {Clock: 1, Len: 3}}, "bcd"},
		{"the second extends the first", []DeleteRange{{Clock: 4, Len: 1}, {Clock: 4, Len: 2}}, "ef"},
		{"the second lies inside the first", []DeleteRange{{Clock: 0, Len: 6}, {Clock: 2, Len: 1}}, "abcdef"},
		{"the second begins before the first", []DeleteRange{{Clock: 3, Len: 2}, {Clock: 0, Len: 4}}, "abcde"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := New(WithClientID(7))
			judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString(text))), nil)
			shown := map[uint64]string{}
			d.SetApplyCheck(func(_ any, v *ApplyView) error {
				v.EachDeleted(func(item DeletedItem) bool {
					str := item.Content.(*ContentString).Str
					if !assert.Len(t, str, int(item.Len)) {
						return false
					}
					for i := range str {
						clock := item.ID.Clock + uint64(i)
						assert.NotContains(t, shown, clock, "a clock shown twice")
						shown[clock] = str[i : i+1]
					}
					return true
				})
				return nil
			})
			judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: tc.ranges}), nil)

			got := ""
			for clock := range uint64(len(text)) {
				if unit, deleted := shown[clock]; deleted {
					assert.Equal(t, text[clock:clock+1], unit, "clock %d", clock)
					got += unit
				}
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestUnit_ApplyView_EachDeletedKeepsContentBeforeLaterSplits(t *testing.T) {
	seed, err := hex.DecodeString("01020a00070101610204000a0004f090808000")
	require.NoError(t, err)
	for _, f := range applyFormats {
		for _, tc := range []struct {
			name   string
			update string
		}{
			{"parent only", "00010a010001"},
			{"parent then redundant child", "00010a0200010201"},
			{"redundant child then parent", "00010a0202010001"},
			{"repeated redundant child", "00010a03000102010201"},
		} {
			t.Run(f.name+"/"+tc.name, func(t *testing.T) {
				update, err := hex.DecodeString(tc.update)
				require.NoError(t, err)
				d := New(WithClientID(7))
				require.NoError(t, applyIn(t, d, f.v2, seed))
				var first, second []string
				calls := 0
				d.SetApplyCheck(func(_ any, v *ApplyView) error {
					calls++
					first, second = eachDeleted(v), eachDeleted(v)
					seen := map[ID]bool{}
					textBytes := 0
					v.EachDeleted(func(item DeletedItem) bool {
						assert.False(t, item.Inserted)
						for clock := item.ID.Clock; clock < item.ID.Clock+item.Len; clock++ {
							id := ID{Client: item.ID.Client, Clock: clock}
							assert.False(t, seen[id], "clock %v visited twice", id)
							seen[id] = true
						}
						if text, ok := item.Content.(*ContentString); ok {
							textBytes += len(text.Str)
							assert.Equal(t, "\U00010000", text.Str)
							assert.Equal(t, uint64(2), item.Len)
							require.IsType(t, &YText{}, item.Parent)
						}
						return true
					})
					assert.Len(t, seen, 3)
					assert.Equal(t, 4, textBytes)
					return nil
				})
				require.NoError(t, applyIn(t, d, f.v2, update))
				want := []string{`10:0 type +1`, "10:1 string \"\U00010000\" +2"}
				assert.Equal(t, want, first)
				assert.Equal(t, want, second, "a second walk of the same check")
				assert.Equal(t, 1, calls)
				require.NoError(t, applyIn(t, d, f.v2, update))
				assert.Equal(t, 1, calls, "a resend deletes nothing new")
			})
		}
	}
}

func TestUnit_DeletedItem_SplitCharactersAreWholeAcrossDeleteOrderings(t *testing.T) {
	for _, f := range applyFormats {
		for _, tc := range []struct {
			name    string
			text    string
			entries []rawDeleteEntry
			want    string
		}{
			{
				"parent first", "\U00010000",
				[]rawDeleteEntry{{client: 10, ranges: []DeleteRange{{Clock: 0, Len: 1}}}, {client: 20, ranges: []DeleteRange{{Clock: 1, Len: 1}}}},
				"20:0 string \"\U00010000\" +2",
			},
			{
				"child first", "\U00010000",
				[]rawDeleteEntry{{client: 20, ranges: []DeleteRange{{Clock: 1, Len: 1}}}, {client: 10, ranges: []DeleteRange{{Clock: 0, Len: 1}}}},
				"20:0 string \"\U00010000\" +2",
			},
			{
				"first half first", "\U00010000",
				[]rawDeleteEntry{{client: 20, ranges: []DeleteRange{{Clock: 0, Len: 1}}}, {client: 10, ranges: []DeleteRange{{Clock: 0, Len: 1}}}},
				"20:0 string \"\U00010000\" +2",
			},
			{
				"both boundaries split characters", "\U00010000a\U00010001",
				[]rawDeleteEntry{{client: 20, ranges: []DeleteRange{{Clock: 1, Len: 3}}}, {client: 10, ranges: []DeleteRange{{Clock: 0, Len: 1}}}},
				"20:0 string \"\U00010000a\U00010001\" +5",
			},
		} {
			for _, keyed := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/keyed=%t", f.name, tc.name, keyed), func(t *testing.T) {
					parent := rootItem(ID{Client: 10}, "hidden", nil, NewContentType(&NewYXmlElement("p").abstractType))
					child := &Item{ID: ID{Client: 20}, parentID: &ID{Client: 10}, Content: NewContentString(tc.text)}
					want := tc.want
					if keyed {
						child.ParentSub = strPtr("k")
						want = strings.Replace(want, "20:0 ", "20:0[k] ", 1)
					}
					d := New(WithClientID(7))
					require.NoError(t, applyIn(t, d, f.v2, craftedUpdate(parent, child)))
					var got []string
					apply := ApplyUpdateV1
					if f.v2 {
						apply = ApplyUpdateV2
					}
					d.SetApplyCheck(func(_ any, v *ApplyView) error {
						got = eachDeleted(v)
						v.EachDeleted(func(item DeletedItem) bool {
							assert.False(t, item.Inserted)
							if item.ID.Client == 20 {
								require.IsType(t, &YXmlElement{}, item.Parent)
								assert.Equal(t, uint64(utf16Len(tc.text)), item.Len)
							}
							return true
						})
						return nil
					})
					require.NoError(t, apply(d, encodeRawDeleteSet(tc.entries, f.v2), nil))
					assert.Equal(t, []string{`10:0 type +1`, want}, got)
				})
			}
		}
	}
}

func TestUnit_DeletedItem_OnlyOneDeletedHalfIsNotRejoined(t *testing.T) {
	for _, f := range applyFormats {
		for _, clock := range []uint64{0, 1} {
			t.Run(fmt.Sprintf("%s/clock=%d", f.name, clock), func(t *testing.T) {
				d := New(WithClientID(7))
				require.NoError(t, applyIn(t, d, f.v2, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("\U00010000")))))
				runs := recordDeletions(d, passDeletions)
				require.NoError(t, applyIn(t, d, f.v2, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: clock, Len: 1}}})))
				assert.Equal(t, [][]string{{fmt.Sprintf("10:%d string \"�\" +1", clock)}}, deletedIn(*runs))
				assert.Equal(t, "�", d.GetText("t").ToString())
			})
		}
	}
}

// A character that an earlier apply split is not given back: its halves are
// shown as U+FFFD, as the document held them, each clock once. How many items
// they come in is not promised. The commit that split them joins them again
// unless something lies between.
func TestUnit_DeletedItem_CharactersRejoinOnlyWithinTheSameApply(t *testing.T) {
	for _, f := range applyFormats {
		for _, tc := range []struct {
			name  string
			right *ID
			text  string
		}{
			{"inserted between the halves", &ID{Client: 10, Clock: 1}, "\uFFFDx\uFFFD"},
			{"inserted after both halves", nil, "\uFFFD\uFFFDx"},
		} {
			t.Run(f.name+"/"+tc.name, func(t *testing.T) {
				d := New(WithClientID(7))
				require.NoError(t, applyIn(t, d, f.v2, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString("\U00010000")))))
				d.SetApplyCheck(passEverything)
				require.NoError(t, applyIn(t, d, f.v2, craftedUpdate(&Item{
					ID: ID{Client: 20}, Origin: &ID{Client: 10}, OriginRight: tc.right, Content: NewContentString("x"),
				})))
				require.Equal(t, tc.text, d.GetText("t").ToString())

				var shown []DeletedItem
				d.SetApplyCheck(func(_ any, v *ApplyView) error {
					v.EachDeleted(func(item DeletedItem) bool {
						item.Content = item.Content.(*ContentString).Str // readable only here
						shown = append(shown, item)
						return true
					})
					return nil
				})
				require.NoError(t, applyIn(t, d, f.v2, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 2}}})))

				slices.SortFunc(shown, func(a, b DeletedItem) int { return cmp.Compare(a.ID.Clock, b.ID.Clock) })
				next, content := ID{Client: 10}, ""
				for _, item := range shown {
					assert.Equal(t, next, item.ID)
					assert.False(t, item.Inserted)
					next.Clock += item.Len
					content += item.Content.(string)
				}
				assert.Equal(t, uint64(2), next.Clock)
				assert.Equal(t, "\uFFFD\uFFFD", content)
				assert.Equal(t, "x", d.GetText("t").ToString())
			})
		}
	}
}

func TestUnit_DeletedItem_NewlyInsertedSplitCharactersKeepTheirOriginalContent(t *testing.T) {
	for _, f := range applyFormats {
		t.Run(f.name, func(t *testing.T) {
			d := New(WithClientID(7))
			runs := recordDeletions(d, passDeletions)
			parent := rootItem(ID{Client: 10}, "hidden", nil, NewContentType(&NewYXmlElement("p").abstractType))
			child := &Item{ID: ID{Client: 10, Clock: 1}, parentID: &ID{Client: 10}, Content: NewContentString("\U00010000")}
			update := updateDeleting(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}, {Clock: 2, Len: 1}}}, parent, child)
			require.NoError(t, applyIn(t, d, f.v2, update))
			require.Len(t, *runs, 1)
			assert.Equal(t, []string{`10:0 type`, "10:1 string \"\U00010000\""}, (*runs)[0].inserted)
			assert.Equal(t, []string{`10:0 type +1 new`, "10:1 string \"\U00010000\" +2 new"}, (*runs)[0].deleted)
		})
	}
}

func TestUnit_ApplyView_EachDeletedKeepsContentBeforeItsDrainSplitsIt(t *testing.T) {
	seed, err := hex.DecodeString("01020a00070101610204000a0004f090808000")
	require.NoError(t, err)
	for _, f := range applyFormats {
		t.Run(f.name, func(t *testing.T) {
			d := New(WithClientID(7))
			require.NoError(t, applyIn(t, d, f.v2, seed))
			parked := craftedUpdate(&Item{
				ID: ID{Client: 20, Clock: 1}, Origin: &ID{Client: 10, Clock: 1}, Content: NewContentString("x"),
			})
			require.NoError(t, applyIn(t, d, f.v2, parked))
			require.Equal(t, 1, d.PendingStats().Items)
			runs := recordDeletions(d, passDeletions)
			update := updateDeleting(
				map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}}},
				rootItem(ID{Client: 20}, "t", nil, NewContentString("P")),
			)
			require.NoError(t, applyIn(t, d, f.v2, update))
			deleted := []string{`10:0 type +1`, "10:1 string \"\U00010000\" +2"}
			assert.Equal(t, [][]string{
				deleted,
				append(slices.Clone(deleted), `20:1 string "x" +1 new`),
			}, deletedIn(*runs))
			require.Len(t, *runs, 2)
			assert.False(t, (*runs)[0].drained)
			assert.True(t, (*runs)[1].drained)
			assert.Zero(t, d.PendingStats().Items)
		})
	}
}

func TestUnit_ApplyView_EachDeletedLeavesOutARefusedTruncatedDelete(t *testing.T) {
	d := New(WithClientID(7))
	parent := rootItem(ID{Client: 10}, "hidden", nil, NewContentType(&NewYXmlElement("p").abstractType))
	child := &Item{ID: ID{Client: 10, Clock: 1}, parentID: &ID{Client: 10}, Content: NewContentString("abc")}
	judgedApply(t, d, craftedUpdate(parent, child), nil)
	before := EncodeStateAsUpdateV1(d, nil)
	runs := recordDeletions(d, passDeletions)
	require.ErrorIs(t, ApplyUpdateV1(d, []byte{0, 1, 10, 2, 0, 1, 2}, nil), ErrInvalidUpdate)
	assert.Empty(t, *runs)
	assert.Equal(t, before, EncodeStateAsUpdateV1(d, nil))
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}, {Clock: 2, Len: 1}}}), nil)
	assert.Equal(t, [][]string{{`10:0 type +1`, `10:1 string "a" +1`, `10:2 string "b" +1`, `10:3 string "c" +1`}}, deletedIn(*runs))
}

// Deleting an element deletes what it holds, and each of those items is shown
// under its own parent. One deleted before is not shown again.
func TestUnit_ApplyView_EachDeletedVisitsEveryLiveItemUnderADeletedElement(t *testing.T) {
	w := New(WithClientID(10))
	fragment := w.GetXmlFragment("x")
	w.Transact(func(txn *Transaction) {
		element, inner := NewYXmlElement("p"), NewYXmlText()
		fragment.InsertElement(txn, 0, element)
		element.SetAttribute(txn, "level", "1")
		element.InsertText(txn, 0, inner)
		inner.Insert(txn, 0, "abc", nil)
	})
	d := New(WithClientID(7))
	opened := d.GetXmlFragment("x")
	judgedApply(t, d, EncodeStateAsUpdateV1(w, nil), nil)
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 4, Len: 1}}}), nil)

	var visited []string
	at := map[uint64]DeletedItem{}
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		visited = eachDeleted(v)
		v.EachDeleted(func(item DeletedItem) bool {
			at[item.ID.Clock] = item
			return true
		})
		return nil
	})
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}}}), nil)

	require.Equal(t, []string{
		`10:0 type +1`,
		`10:1[level] 1 of [1] +1`,
		`10:2 type +1`,
		`10:3 string "a" +1`,
		`10:5 string "c" +1`,
	}, visited)
	assert.Same(t, opened, at[0].Parent, "the element is in the fragment")
	require.IsType(t, &YXmlElement{}, at[0].Type)
	assert.Same(t, at[0].Type, at[1].Parent, "the attribute is on the element")
	assert.Same(t, at[0].Type, at[2].Parent, "the text is in the element")
	assert.Same(t, at[2].Type, at[3].Parent, "the characters are in the text")
	assert.Same(t, at[2].Type, at[5].Parent, "the characters are in the text")
}

// A root no handle was opened for has no public type to name, as in
// abstractType.Parent, and what is deleted under it is shown all the same.
func TestUnit_DeletedItem_ParentIsNilUnderARootNoHandleWasOpenedFor(t *testing.T) {
	d := New(WithClientID(7))
	opened := d.GetText("opened")
	judgedApply(t, d, craftedUpdate(
		rootItem(ID{Client: 10}, "opened", nil, NewContentString("a")),
		rootItem(ID{Client: 20}, "hidden", nil, NewContentString("b")),
	), nil)
	parents := map[ClientID]SharedType{}
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		v.EachDeleted(func(item DeletedItem) bool {
			parents[item.ID.Client] = item.Parent
			return true
		})
		return nil
	})
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}}, 20: {{Clock: 0, Len: 1}}}), nil)
	require.Len(t, parents, 2)
	assert.Same(t, opened, parents[10])
	assert.Nil(t, parents[20])
}

// Under a key an entry is deleted by its replacement, which no delete set
// names. Values holds what a reader of the map did not see of a plain entry,
// and of an entry deleted in part it holds that part.
func TestUnit_ApplyView_EachDeletedVisitsKeyedEntriesWithEveryValue(t *testing.T) {
	k := strPtr("k")
	for _, tc := range []struct {
		name    string
		content Content
		update  []byte
		want    []string
	}{
		{
			"a newer value replaces the held one", NewContentAny("a", "b", "c"),
			craftedUpdate(&Item{ID: ID{Client: 20}, Origin: &ID{Client: 10, Clock: 2}, Content: NewContentAny("new")}),
			[]string{`10:0[k] c of [a b c] +3`},
		},
		{
			"an older value loses to the held one", NewContentAny("a", "b", "c"),
			craftedUpdate(rootItem(ID{Client: 5}, "hidden", k, NewContentAny("x", "y"))),
			[]string{`5:0[k] y of [x y] +2 new`},
		},
		{
			"one value of several is deleted", NewContentJSON("a", "b", "c"),
			deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 1}}}),
			[]string{`10:1[k] b of [b] +1`},
		},
		{
			"a type is replaced", NewContentType(&NewYXmlElement("p").abstractType),
			craftedUpdate(&Item{ID: ID{Client: 20}, Origin: &ID{Client: 10}, Content: NewContentAny("new")}),
			[]string{`10:0[k] keyed type +1`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := New(WithClientID(7))
			judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", k, tc.content)), nil)
			runs := recordDeletions(d, passDeletions)
			judgedApply(t, d, tc.update, nil)
			assert.Equal(t, [][]string{tc.want}, deletedIn(*runs))
		})
	}
}

// Content the document held and content the same update brought are told apart,
// also where one client's deleted range runs from the one into the other.
func TestUnit_DeletedItem_InsertedTellsNewContentFromHeld(t *testing.T) {
	d := New(WithClientID(7))
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("ab"))), nil)
	runs := recordDeletions(d, passDeletions)

	judgedApply(t, d, updateDeleting(
		map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 2}}},
		rootItem(ID{Client: 10}, "hidden", nil, NewContentString("abcd")),
	), nil)

	require.Len(t, *runs, 1)
	assert.Equal(t, []string{`10:2 string "cd"`}, (*runs)[0].inserted)
	assert.Equal(t, []string{`10:1 string "b" +1`, `10:2 string "c" +1 new`}, (*runs)[0].deleted)
}

// What arrives deleted, or as a GC struct, was never live here and has no
// content to show.
func TestUnit_ApplyView_EachDeletedLeavesOutWhatArrivesDeleted(t *testing.T) {
	d := New(WithClientID(7))
	runs := recordDeletions(d, passDeletions)
	judgedApply(t, d, craftedUpdate(
		rootItem(ID{Client: 10}, "hidden", nil, NewContentDeleted(3)),
		&Item{ID: ID{Client: 20}, Content: NewContentDeleted(2), Deleted: true},
	), nil)
	assert.Equal(t, [][]string{{}}, deletedIn(*runs))
	assert.Equal(t, uint64(3), d.StateVector().Clock(10))
	assert.Equal(t, uint64(2), d.StateVector().Clock(20))
}

// A parked deletion is pending until the drain that applies it, whose check is
// shown the update's deletions again and then its own.
func TestUnit_ApplyView_EachDeletedVisitsAParkedDeletionInTheDrainThatAppliesIt(t *testing.T) {
	d := New(WithClientID(7))
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 4}, "hidden", nil, NewContentString("held"))), nil)
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 1}, {Clock: 5, Len: 2}}}), nil)
	require.Equal(t, 2, d.PendingStats().DeleteRanges)
	runs := recordDeletions(d, passDeletions)

	judgedApply(t, d, updateDeleting(
		map[ClientID][]DeleteRange{4: {{Clock: 0, Len: 1}}},
		rootItem(ID{Client: 10}, "hidden", nil, NewContentString("PQ")),
	), nil)

	inserted := []string{`10:0 string "PQ"`}
	assert.Equal(t, []deletionRun{
		{false, inserted, []string{`4:0 string "h" +1`}, []string{`10:1 +1`, `10:5 +2`}},
		{true, inserted, []string{`10:1 string "Q" +1 new`, `4:0 string "h" +1`}, []string{`10:5 +2`}},
	}, *runs)
}

// waitingReplacement is a page's update that replaces the held run of client 4
// with a paste and deletes that paste again, on a document that holds the run
// and lacks the clock before the paste.
func waitingReplacement(t *testing.T) (d *Doc, update, supply []byte) {
	t.Helper()
	d = newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 4}, "hidden", nil, NewContentString("held"))), "load")
	update = updateDeleting(
		map[ClientID][]DeleteRange{4: {{Clock: 0, Len: 4}}, 10: {{Clock: 1, Len: 5}}},
		rootItem(ID{Client: 10, Clock: 1}, "hidden", nil, NewContentString("paste")),
	)
	return d, update, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("P")))
}

// landingOfWaitingReplacement is what the check of its landing is shown: the
// paste, no deletion, and the deletion of the paste, still to be applied.
var landingOfWaitingReplacement = []deletionRun{{false, []string{`10:1 string "paste"`}, []string{}, []string{`10:1 +5`}}}

// A page's deletions apply when its update arrives, though its paste waits, so
// the check of that apply alone is shown them. The landing's check runs before
// the deletion of the paste applies, and is shown it as pending.
func TestUnit_ApplyView_AWaitingReplacementShowsItsDeletionsOnArrivalAndItsOwnAsPending(t *testing.T) {
	d, update, supply := waitingReplacement(t)
	runs := recordDeletions(d, passDeletions)

	judgedApply(t, d, update, "page")
	assert.Equal(t, []deletionRun{{false, []string{}, []string{`4:0 string "held" +4`}, []string{`10:1 +5`}}}, *runs)
	stats := d.PendingStats()
	require.Equal(t, 1, stats.Guarded)
	require.Equal(t, 1, stats.DeleteRanges)

	*runs = nil
	judgedApply(t, d, supply, "load")
	assert.Equal(t, landingOfWaitingReplacement, *runs)
	assert.Equal(t, 0, d.PendingStats().DeleteRanges)
	assert.True(t, d.store.Find(ID{Client: 10, Clock: 1}).Deleted, "the landing's drain deleted the paste")
}

// A document rebuilt from the logged updates never ran the first apply. Its
// landing's check is shown the same pending deletion, once the parked update
// is loaded before the guarded one is restored.
func TestUnit_ApplyView_EachPendingDeleteOfARestoredWaitingPaste(t *testing.T) {
	d, update, supply := waitingReplacement(t)
	log := d.OpenUpdateLog()
	defer log.Close()
	judgedApply(t, d, update, "page")
	base, rows := log.Drain()
	require.Len(t, rows, 1)

	restored := newJudgedParkingDoc()
	for _, stored := range [][]byte{base, rows[0].Update, rows[0].Parked} {
		judgedApply(t, restored, stored, "load")
	}
	require.NoError(t, restored.ApplyGuardedUpdateV1(rows[0].Guarded))
	require.Equal(t, 1, restored.PendingStats().Guarded)
	runs := recordDeletions(restored, passDeletions)

	judgedApply(t, restored, supply, "load")
	assert.Equal(t, landingOfWaitingReplacement, *runs)
}

// The drain a landing runs is an apply of its own, so its check is shown none
// of what the landing deleted. Both delete clocks of one client here, the
// landing not in clock order, and the drain first right after the landing's
// last one and then apart from it.
func TestUnit_ApplyView_EachDeletedOfALandingsDrainLeavesOutTheLandings(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(
		rootItem(ID{Client: 10}, "hidden", strPtr("j"), NewContentAny("old j")),
		rootItem(ID{Client: 10, Clock: 1}, "hidden", strPtr("k"), NewContentAny("old k")),
		rootItem(ID{Client: 10, Clock: 2}, "hidden", strPtr("m"), NewContentAny("old m")),
		rootItem(ID{Client: 10, Clock: 3}, "hidden", strPtr("n"), NewContentAny("old n")),
	), "load")
	judgedApply(t, d, craftedUpdate(
		&Item{ID: ID{Client: 20, Clock: 1}, Origin: &ID{Client: 10, Clock: 2}, Content: NewContentAny("new m")},
		&Item{ID: ID{Client: 20, Clock: 2}, Origin: &ID{Client: 10}, Content: NewContentAny("new j")},
	), "page")
	judgedApply(t, d, craftedUpdate(
		&Item{ID: ID{Client: 20, Clock: 3}, Origin: &ID{Client: 10, Clock: 1}, Content: NewContentAny("new k")},
		&Item{ID: ID{Client: 20, Clock: 4}, Origin: &ID{Client: 10, Clock: 3}, Content: NewContentAny("new n")},
	), "load")
	stats := d.PendingStats()
	require.Equal(t, 2, stats.Guarded)
	require.Equal(t, 2, stats.Items)
	// With no selector the supply, the landing and the landing's drain are
	// each judged.
	d.SetJudgedOrigins(nil)
	runs := recordDeletions(d, passDeletions)

	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 20}, "hidden", nil, NewContentString("P"))), "load")

	assert.Equal(t, [][]string{
		{},
		{`10:0[j] old j of [old j] +1`, `10:2[m] old m of [old m] +1`},
		{`10:1[k] old k of [old k] +1`, `10:3[n] old n of [old n] +1`},
	}, deletedIn(*runs))
}

// A refused update deleted nothing, so the same update is shown whole when it
// comes again. A deletion a refused drain gave back is pending again, and is
// shown by the drain that applies it.
func TestUnit_ApplyView_EachDeletedKeepsNothingOfARefusal(t *testing.T) {
	d := New(WithClientID(7))
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("abcdef"))), nil)
	refuse := true
	runs := recordDeletions(d, func(*ApplyView) error {
		if refuse {
			return errCheckRefused
		}
		return nil
	})
	update := deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 2}}})
	want := [][]string{{`10:1 string "bc" +2`}}

	requireCheckRefused(t, ApplyUpdateV1(d, update, nil), errCheckRefused)
	assert.Equal(t, want, deletedIn(*runs))
	*runs, refuse = nil, false
	judgedApply(t, d, update, nil)
	assert.Equal(t, want, deletedIn(*runs), "the refused update again")

	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 6, Len: 1}}}), nil)
	refuseDrain := true
	runs = recordDeletions(d, func(v *ApplyView) error {
		if v.Drained() && refuseDrain {
			return errCheckRefused
		}
		return nil
	})
	err := ApplyUpdateV1(d, craftedUpdate(rootItem(ID{Client: 10, Clock: 6}, "hidden", nil, NewContentString("Q"))), nil)
	require.ErrorIs(t, err, ErrApplyCheckDrain)
	assert.Equal(t, [][]string{{}, {`10:6 string "Q" +1 new`}}, deletedIn(*runs))

	*runs, refuseDrain = nil, false
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10, Clock: 7}, "hidden", nil, NewContentString("R"))), nil)
	inserted := []string{`10:7 string "R"`}
	assert.Equal(t, []deletionRun{
		{false, inserted, []string{}, []string{`10:6 +1`}},
		{true, inserted, []string{`10:6 string "Q" +1`}, []string{}},
	}, *runs)
}

func TestUnit_ApplyView_EachDeletedAndEachPendingDeleteStopWhenVisitReturnsFalse(t *testing.T) {
	d := New(WithClientID(7))
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("abc"))), nil)
	deleted, pending := 0, 0
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		assert.Len(t, eachDeleted(v), 2)
		assert.Len(t, eachPendingDelete(v), 2)
		v.EachDeleted(func(DeletedItem) bool { deleted++; return false })
		v.EachPendingDelete(func(ID, uint64) bool { pending++; return false })
		return nil
	})
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{
		10: {{Clock: 0, Len: 1}, {Clock: 2, Len: 1}},
		20: {{Clock: 0, Len: 1}, {Clock: 2, Len: 1}},
	}), nil)
	assert.Equal(t, 1, deleted)
	assert.Equal(t, 1, pending)
}

// A commit note and a View callback have a live view and no apply to judge, so
// they are shown nothing, though a deletion was made and another waits. A view
// kept past its check panics, as its other reads do.
func TestUnit_ApplyView_EachDeletedAndEachPendingDeleteVisitNothingOutsideAnApplyCheck(t *testing.T) {
	d := New(WithClientID(7))
	judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "hidden", nil, NewContentString("a"))), nil)
	var kept *ApplyView
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		kept = v
		assert.Len(t, eachDeleted(v), 1, "the check itself")
		assert.Len(t, eachPendingDelete(v), 1, "the check itself")
		return nil
	})
	notes := 0
	d.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		notes++
		assert.Empty(t, eachDeleted(v), "a commit note")
		assert.Empty(t, eachPendingDelete(v), "a commit note")
		return nil
	})
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}, {Clock: 5, Len: 1}}}), nil)
	require.NotNil(t, kept)
	require.Equal(t, 1, notes)

	d.View(func(v *ApplyView) {
		assert.Empty(t, eachDeleted(v), "a View callback")
		assert.Empty(t, eachPendingDelete(v), "a View callback")
	})
	assert.Panics(t, func() { eachDeleted(kept) }, "a view kept past its check")
	assert.Panics(t, func() { eachPendingDelete(kept) }, "a view kept past its check")
}

func BenchmarkApplyUpdate_ApplyCheckManyItems(b *testing.B) {
	for _, n := range []int{1_000, 10_000} {
		items := make([]*Item, n)
		for i := range items {
			items[i] = rootItem(ID{Client: 10, Clock: uint64(i)}, "hidden", strPtr(fmt.Sprintf("k%d", i)), NewContentString("x"))
		}
		state := craftedUpdate(items...)
		deletion := deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: uint64(n)}}})
		parent := rootItem(ID{Client: 10}, "hidden", nil, NewContentType(&NewYXmlElement("p").abstractType))
		child := &Item{ID: ID{Client: 20}, parentID: &ID{Client: 10}, Content: NewContentString(strings.Repeat("\U00010000", n))}
		bisectedState := craftedUpdate(parent, child)
		ranges := make([]DeleteRange, n)
		for i := range ranges {
			ranges[i] = DeleteRange{Clock: uint64(2*i + 1), Len: 1}
		}
		bisectedDelete := encodeRawDeleteSet([]rawDeleteEntry{
			{client: 10, ranges: []DeleteRange{{Clock: 0, Len: 1}}},
			{client: 20, ranges: ranges},
		}, false)
		for _, tc := range []struct {
			name   string
			held   []byte
			update []byte
			want   int
		}{
			{"insert", nil, state, n},
			{"delete", state, deletion, n},
			{"bisected", bisectedState, bisectedDelete, 2*n + 1},
		} {
			b.Run(fmt.Sprintf("%s/items=%d", tc.name, n), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					b.StopTimer()
					d := New(WithClientID(7))
					if tc.held != nil {
						if err := ApplyUpdateV1(d, tc.held, nil); err != nil {
							b.Fatal(err)
						}
					}
					visited := 0
					d.SetApplyCheck(func(_ any, v *ApplyView) error {
						if tc.held == nil {
							v.EachInserted(func(InsertedItem) bool { visited++; return true })
						} else {
							v.EachDeleted(func(item DeletedItem) bool { visited += int(item.Len); return true })
						}
						return nil
					})
					b.StartTimer()
					if err := ApplyUpdateV1(d, tc.update, nil); err != nil {
						b.Fatal(err)
					}
					if visited != tc.want {
						b.Fatalf("visited %d clocks, want %d", visited, tc.want)
					}
				}
			})
		}
	}
}
