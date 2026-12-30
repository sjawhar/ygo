package crdt

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// allocated is what fn allocates. A test that calls it cannot be parallel, since
// the count is the process's.
func allocated(fn func()) (allocs, bytes float64) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return float64(after.Mallocs - before.Mallocs), float64(after.TotalAlloc - before.TotalAlloc)
}

// countedContent counts how often the length of a struct is read. Whatever looks at
// a struct that waits reads it.
type countedContent struct {
	Content
	reads *int
}

func (c countedContent) Len() uint64 {
	*c.reads++
	return c.Content.Len()
}

// One page can leave a document with a long queue and very many owed parts, and
// then every later frame of every client is applied beside them, under the write
// lock.
func TestUnit_StagedReplay_AKeystrokeCostsTheSameBesideWhatIsOwed(t *testing.T) {
	type cost struct {
		reads         int
		allocs, bytes float64
	}
	const behindTheQueue, another = ClientID(20), ClientID(30)
	keystroke := func(t *testing.T, writer ClientID, waiting, parts int) (c cost) {
		d := newJudgedParkingDoc()
		d.SetMaxPendingItems(waiting)
		items := []*Item{follows(ID{Client: 20}, ID{Client: 5}, "w")}
		for clock := uint64(1); len(items) < waiting; clock++ {
			items = append(items, follows(ID{Client: 20, Clock: clock}, ID{Client: 20, Clock: clock - 1}, "w"))
		}
		require.NoError(t, ApplyUpdateV1(d, craftedUpdate(items...), "page"))
		require.Equal(t, waiting, d.PendingStats().Guarded)
		for _, item := range d.guarded.clients[20] {
			item.Content = countedContent{item.Content, &c.reads}
		}
		owed := make([]OwedPart, parts)
		for i := range owed {
			owed[i] = OwedPart{ID: i, Ranges: map[ClientID][]ClockRange{20: {{uint64(waiting + 2 + 2*i), 1}}}}
		}
		d.SetStagedReplay(func(any) []OwedPart { return owed })
		text, waits := "xx", waiting
		if writer == behindTheQueue {
			text, waits = "", waiting+2
			d.SetMaxPendingItems(waits)
		}
		// The first keystroke is not counted: it fills what later ones reuse.
		for clock := range uint64(2) {
			key := rootItem(ID{Client: writer, Clock: clock}, "t", nil, NewContentString("x"))
			if writer == behindTheQueue {
				at := uint64(waiting) + clock
				key = follows(ID{Client: writer, Clock: at}, ID{Client: writer, Clock: at - 1}, "x")
			}
			update := craftedUpdate(key)
			var err error
			c.reads = 0
			c.allocs, c.bytes = allocated(func() { err = ApplyUpdateV1(d, update, "page") })
			require.NoError(t, err)
		}
		require.Equal(t, text, d.GetText("t").ToString())
		require.Equal(t, waits, d.PendingStats().Guarded)
		t.Logf("client %d, %d waiting, %d owed: %d reads, %.0f allocations, %.0f bytes", writer, waiting, parts, c.reads, c.allocs, c.bytes)
		return c
	}

	for _, writer := range []ClientID{another, behindTheQueue} {
		few := keystroke(t, writer, 100, 100)
		for _, waiting := range []int{1000, 10_000} {
			many, list := keystroke(t, writer, waiting, 100), 0.0
			if writer == behindTheQueue {
				// A park copies its client's list of pointers, so that an apply that is taken back leaves the old one.
				list = 10 * float64(waiting)
			}
			assert.Less(t, many.reads, 3*few.reads) // a search of 10,000 structs reads 14 of them, and one of 100 reads 7
			assert.Less(t, many.allocs, 1.5*few.allocs)
			assert.Less(t, many.bytes, 1.5*few.bytes+list)
		}
	}
	few, many := keystroke(t, another, 1000, 10), keystroke(t, another, 1000, 1000)
	assert.Less(t, many.reads, 150*few.reads)
	assert.Less(t, many.allocs, 1.5*few.allocs)
	assert.Less(t, many.bytes, 1.5*few.bytes)
}

// A document keeps the client of every page that has ever typed in it. Each apply reads
// all of them a few times, and what a provider relays must not add to that.
func TestUnit_StagedReplay_ARelayedKeystrokeReadsNoMoreOfManyClients(t *testing.T) {
	missing := ID{Client: 7}
	for _, row := range []struct {
		name   string
		owed   []OwedPart
		update []byte
	}{
		// The deletion answers at once whether the commit changed the document. Else that
		// question reads as many clients as the order of a map has it.
		{"of a page that is owed something", []OwedPart{{ID: 1, Ranges: map[ClientID][]ClockRange{20: {{5, 1}}}}},
			updateDeleting(map[ClientID][]DeleteRange{5: {{Clock: 0, Len: 1}}}, follows(ID{Client: 6}, ID{Client: 5}, "k"))},
		{"that must wait", nil, craftedUpdate(follows(ID{Client: 6}, missing, "k"))},
	} {
		for _, observed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, observed %t", row.name, observed), func(t *testing.T) {
				reads := func(clients int, staged bool) (n int) {
					d := newJudgedParkingDoc()
					items := make([]*Item, 0, 1+clients)
					items = append(items, rootItem(ID{Client: 5}, "t", nil, NewContentString("p")))
					for i := range clients {
						items = append(items, rootItem(ID{Client: ClientID(100 + i)}, "u", nil, NewContentString("x")))
					}
					require.NoError(t, ApplyUpdateV1(d, craftedUpdate(items...), "load"))
					for client, items := range d.store.clients {
						if client >= 100 {
							items[0].Content = countedContent{items[0].Content, &n}
						}
					}
					if observed {
						d.OnUpdate(func([]byte, any) {})
					}
					if staged {
						d.SetStagedReplay(func(any) []OwedPart { return row.owed })
					}
					n = 0
					_, _, err := ApplyUpdateV1Held(d, row.update, "page")
					require.NoError(t, err)
					return n
				}

				few, many := reads(100, true)-reads(100, false), reads(1000, true)-reads(1000, false)

				t.Logf("%d more reads beside 100 clients, %d beside 1,000", few, many)
				assert.Equal(t, few, many)
			})
		}
	}
}

// The deletions that wait between two that a frame repeats are none of the frame's.
func TestUnit_StagedReplay_DeletionsFarApartCostTheSameBesideManyBetweenThem(t *testing.T) {
	cost := func(waiting int) (bytes float64) {
		ranges := make([]DeleteRange, waiting)
		for i := range ranges {
			ranges[i] = DeleteRange{Clock: uint64(10 + 2*i), Len: 1}
		}
		ends := updateDeleting(map[ClientID][]DeleteRange{20: {ranges[0], ranges[waiting-1]}})
		for range 2 { // the first is not counted: it fills what later ones reuse
			d := newJudgedParkingDoc()
			d.SetStagedReplay(func(any) []OwedPart { return nil })
			require.NoError(t, ApplyUpdateV1(d, updateDeleting(map[ClientID][]DeleteRange{20: ranges}), "page"))
			var err error
			_, bytes = allocated(func() { err = ApplyUpdateV1(d, ends, "page") })
			require.NoError(t, err)
			require.Equal(t, waiting, d.store.pendingDsRanges)
		}
		return bytes
	}

	few, many := cost(1000), cost(10_000)

	t.Logf("%.0f bytes beside 1,000 that wait, %.0f beside 10,000", few, many)
	assert.Less(t, many, 1.5*few)
}

// A caller is told of an owed part that is complete only once no other part lacks
// room, so a transaction for it alone would do nothing.
func TestUnit_StagedReplay_APartThatIsHeldIsNotTriedWhileAnotherLacksRoom(t *testing.T) {
	r := newStagedRoom(1)
	require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(rootItem(ID{Client: 40}, "t", nil, NewContentString("h"))), "load"))
	require.NoError(t, r.page(waitingM()))
	r.taken()
	r.owed = []OwedPart{{ID: "H", Ranges: map[ClientID][]ClockRange{40: {{0, 1}}}}}
	r.land = func(any) error { return errCheckRefused }
	transactions := 0
	r.SetApplyBudget(func(origin any) ApplyBudget {
		if origin == "page" {
			transactions++
		}
		return noApplyBudget
	})

	err := r.page(fullResend())

	assert.Equal(t, map[ClientID][]ClockRange{stagedN2.Client: {{stagedN2.Clock, 2}}}, requirePartial(t, err).Rest)
	assert.Equal(t, []string{"<nil>#0"}, r.commits())
	assert.Equal(t, 1, transactions)
}

// Each owed part that a frame brings something of has a commit of its own, and that
// commit must not cost more for the other parts.
func TestUnit_StagedReplay_APartCostsTheSameBesideManyParts(t *testing.T) {
	const few, many = 100, 1000
	at := func(i int) ID { return ID{Client: 10, Clock: uint64(i)} }
	ranges := func(i int) map[ClientID][]ClockRange { return map[ClientID][]ClockRange{10: {{uint64(i), 1}}} }
	run := func(n int) []byte {
		items := make([]*Item, n)
		for i := range items {
			items[i] = follows(at(i+1), at(i), "x")
		}
		return craftedUpdate(items...)
	}
	for _, shape := range []struct {
		name string
		// room is how many more structs the queue can hold.
		room  func(n int) int
		held  func(n int) []byte
		owed  func(i int) OwedPart
		frame func(n int) []byte
		text  func(n int) int
	}{
		{"structs with room to wait", func(n int) int { return n },
			func(int) []byte { return craftedUpdate(rootItem(at(0), "t", nil, NewContentString("n"))) },
			func(i int) OwedPart { return OwedPart{ID: i, Ranges: ranges(i + 1)} }, run, func(n int) int { return n + 1 }},
		{"structs that go in as the one before arrives", func(int) int { return 0 },
			func(int) []byte { return craftedUpdate(rootItem(at(0), "t", nil, NewContentString("n"))) },
			func(i int) OwedPart { return OwedPart{ID: i, Ranges: ranges(i + 1)} }, run, func(n int) int { return n + 1 }},
		{"deletions", func(int) int { return 0 },
			func(n int) []byte {
				items := make([]*Item, n)
				for i := range items {
					items[i] = rootItem(at(i), "t", nil, NewContentString("x"))
				}
				return craftedUpdate(items...)
			},
			func(i int) OwedPart { return OwedPart{ID: i, Deletes: ranges(i)} },
			func(n int) []byte {
				return updateDeleting(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: uint64(n)}}})
			}, func(int) int { return 0 }},
	} {
		t.Run(shape.name, func(t *testing.T) {
			perPart := func(n int) (allocs, bytes float64) {
				owed := make([]OwedPart, n)
				for i := range owed {
					owed[i] = shape.owed(i)
				}
				held, frame := shape.held(n), shape.frame(n)
				for range 2 { // the first is not counted: it fills what later ones reuse
					d := newJudgedParkingDoc()
					require.NoError(t, ApplyUpdateV1(d, held, "load"))
					d.SetMaxPendingItems(1 + shape.room(n))
					require.NoError(t, ApplyUpdateV1(d, craftedUpdate(follows(ID{Client: 50}, ID{Client: 51}, "w")), "page"))
					d.SetStagedReplay(func(any) []OwedPart { return owed })
					commits := 0
					d.SetApplyCheck(func(_ any, v *ApplyView) error {
						if _, ok := v.FramePart(); ok {
							commits++
						}
						require.Empty(t, v.FrameRest().Ranges)
						return nil
					})
					var err error
					allocs, bytes = allocated(func() { err = ApplyUpdateV1(d, frame, "page") })
					require.NoError(t, err)
					require.Equal(t, n, commits)
					require.Len(t, d.GetText("t").ToString(), shape.text(n))
				}
				return allocs / float64(n), bytes / float64(n)
			}

			allocs, bytes := perPart(few)
			manyAllocs, manyBytes := perPart(many)

			t.Logf("for each part: %.0f allocations and %.0f bytes of %d, %.0f and %.0f of %d", allocs, bytes, few, manyAllocs, manyBytes, many)
			assert.Less(t, manyAllocs, 1.5*allocs)
			assert.Less(t, manyBytes, 1.5*bytes)
		})
	}
}

// One part is listed first, and each of its structs waits for a part of its own.
// So every commit makes one more struct of it ready, and each time it is read
// again. A frame of a page must not keep the document's lock for that, and what it
// has applied stands.
func TestUnit_StagedReplay_PartsThatWaitForEachOtherAreNotReadOverAndOver(t *testing.T) {
	const few, many = 100, 1000
	frame := func(n int) []byte {
		items := make([]*Item, 0, 2*n)
		for i := range uint64(n) {
			it := follows(ID{Client: 20, Clock: i}, ID{Client: 10, Clock: i}, "y")
			items = append(items, rootItem(ID{Client: 10, Clock: i}, "t", nil, NewContentString("x")), it)
		}
		return craftedUpdate(items...)
	}
	room := func(n int) *stagedRoom {
		r := newStagedRoom(1)
		require.NoError(t, r.page(craftedUpdate(follows(ID{Client: 50}, ID{Client: 51}, "w"))))
		r.owed = []OwedPart{{ID: "L", Ranges: map[ClientID][]ClockRange{20: {{0, uint64(n)}}}}}
		for i := range uint64(n) {
			r.owed = append(r.owed, OwedPart{ID: i, Ranges: map[ClientID][]ClockRange{10: {{i, 1}}}})
		}
		return r
	}
	perStruct := func(n int) (bytes float64) {
		update := frame(n)
		for range 2 { // the first is not counted: it fills what later ones reuse
			r := room(n)
			waits := 0
			r.SetCommitNote(nil)
			r.SetApplyCheck(func(_ any, v *ApplyView) error {
				kept := 0
				for _, waiting := range v.state.txn.Load().frame.waits {
					kept += len(waiting)
				}
				waits = max(waits, kept)
				return nil
			})
			_, bytes = allocated(func() { _ = r.page(update) })
			require.NotEmpty(t, r.text())
			assert.LessOrEqual(t, waits, 2*n)
		}
		return bytes / float64(2*n)
	}

	bytes, manyBytes := perStruct(few), perStruct(many)
	t.Logf("for each struct: %.0f bytes of %d, %.0f of %d", bytes, few, manyBytes, many)
	assert.Less(t, manyBytes, 2*bytes)

	r := room(few)
	require.NoError(t, r.page(frame(few)))
	assert.Empty(t, r.owed)
	assert.Len(t, r.text(), 2*few)

	r = room(many)
	resends, owed := 0, len(r.owed)
	for err := r.page(frame(many)); err != nil; err = r.page(frame(many)) {
		require.ErrorIs(t, requirePartial(t, err).Err, ErrStagedReads)
		require.Less(t, len(r.owed), owed)
		resends, owed = resends+1, len(r.owed)
	}
	t.Logf("for each frame of %d structs that wait in turn: %d resends", 2*many, resends)
	assert.Positive(t, resends)
	assert.Less(t, resends, many/10)
	assert.Empty(t, r.owed)
	assert.Len(t, r.text(), 2*many)
}

// Every message that lands leaves a slot in a full queue. Each of the first parts
// needs two, so one of them goes in after every second landing, and the others must
// not be read for it. What they wait for is in the frame's own end.
func TestUnit_StagedReplay_ANewSlotIsNotOfferedToEveryPart(t *testing.T) {
	const n = 200
	at := func(client ClientID, i int) ID { return ID{Client: client, Clock: uint64(i)} }
	waiting, frame, owed := make([]*Item, 0, n), make([]*Item, 0, 2*n+2), make([]OwedPart, 0, n+n/2)
	for i := range n / 2 {
		client := ClientID(100 + i)
		frame = append(frame, follows(at(client, 0), at(99, 0), "w"), follows(at(client, 1), at(98, 0), "w"))
		owed = append(owed, OwedPart{ID: i, Ranges: map[ClientID][]ClockRange{client: {{0, 2}}}})
	}
	for i := range n {
		waiting = append(waiting, follows(at(20, i), at(10, i), "m"))
		frame = append(frame, rootItem(at(10, i), "t", nil, NewContentString("n")))
		owed = append(owed, OwedPart{ID: n + i, Ranges: map[ClientID][]ClockRange{10: {{uint64(i), 1}}}})
	}
	frame = append(frame, rootItem(at(99, 0), "t", nil, NewContentString("e")), rootItem(at(98, 0), "t", nil, NewContentString("e")))
	d := newJudgedParkingDoc()
	d.SetMaxPendingItems(n)
	require.NoError(t, ApplyUpdateV1(d, craftedUpdate(waiting...), "page"))
	d.SetStagedReplay(func(any) []OwedPart { return owed })
	commits, first, last := 0, 0, 0
	d.SetCommitNote(func(txn *Transaction, _ *ApplyView) any {
		if txn.frame != nil {
			if last = txn.frame.reads; commits == 0 {
				first = last
			}
			commits++
		}
		return nil
	})

	require.NoError(t, ApplyUpdateV1(d, craftedUpdate(frame...), "page"))

	require.Equal(t, n+n/2+1, commits)
	require.Zero(t, d.PendingStats().Guarded)
	assert.Less(t, first-last, 4*n)
}

func TestUnit_StagedReplay_ASearchInVainCountsAgainstTheLimit(t *testing.T) {
	const n, kept = 200, 3
	at := func(client ClientID, i int) ID { return ID{Client: client, Clock: uint64(i)} }
	waiting, frame, owed := make([]*Item, 0, kept), make([]*Item, 0, 3*n), make([]OwedPart, 0, 2*n)
	apart := func(ranges int) (deletes []DeleteRange, clocks []ClockRange) {
		for i := range uint64(ranges) {
			deletes, clocks = append(deletes, DeleteRange{Clock: 2 * i, Len: 1}), append(clocks, ClockRange{2 * i, 1})
		}
		return deletes, clocks
	}
	for i := range kept {
		waiting = append(waiting, follows(at(ClientID(20+i), 0), at(99, 0), "m"))
	}
	waitingDeletes, _ := apart(kept)
	deletes := make(map[ClientID][]DeleteRange)
	// Each of the first parts needs one more place in one of the queues than there is.
	for i := range n {
		client, target := ClientID(1000+i), ClientID(5000+i)
		structs := 1 + i%2
		for j := range structs {
			frame = append(frame, follows(at(client, j), at(ClientID(98-j), 0), "w"))
		}
		part := OwedPart{ID: i, Ranges: map[ClientID][]ClockRange{client: {{0, uint64(structs)}}}}
		var clocks []ClockRange
		deletes[target], clocks = apart(3 - structs)
		part.Deletes = map[ClientID][]ClockRange{target: clocks}
		owed = append(owed, part)
	}
	for i := range n {
		frame = append(frame, rootItem(at(10, i), "t", nil, NewContentString("n")))
		owed = append(owed, OwedPart{ID: n + i, Ranges: map[ClientID][]ClockRange{10: {{uint64(i), 1}}}})
	}
	// The frame's own end brings what those parts wait for.
	for i := range n {
		frame = append(frame, rootItem(ID{Client: ClientID(5000 + i)}, "t", nil, NewContentString("xyz")))
	}
	frame = append(frame, rootItem(at(98, 0), "t", nil, NewContentString("e")), rootItem(at(97, 0), "t", nil, NewContentString("e")))
	d := newJudgedParkingDoc()
	d.SetMaxPendingItems(kept + 1)
	require.NoError(t, ApplyUpdateV1(d, updateDeleting(map[ClientID][]DeleteRange{99: waitingDeletes}, waiting...), "page"))
	d.SetStagedReplay(func(any) []OwedPart { return owed })
	commits, first, last := 0, 0, 0
	d.SetCommitNote(func(txn *Transaction, _ *ApplyView) any {
		if txn.frame != nil {
			if last = txn.frame.reads; commits == 0 {
				first = last
			}
			commits++
		}
		return nil
	})

	require.NoError(t, ApplyUpdateV1(d, updateDeleting(deletes, frame...), "page"))

	require.Equal(t, 2*n+1, commits)
	assert.Greater(t, first-last, n*n/2)
}

// A part can owe what this frame does not bring, and have only a deletion to wait.
func TestUnit_StagedReplay_APartThatWaitsForAClockIsNotTriedAgainForRoom(t *testing.T) {
	for _, limit := range []int{4, math.MaxInt} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			r := newStagedRoom(limit)
			r.owed = []OwedPart{{ID: "A", Deletes: map[ClientID][]ClockRange{20: {{0, 1}, {5, 1}}}}}
			page := func(update []byte) error {
				done := make(chan error, 1)
				go func() { done <- r.page(update) }()
				select {
				case err := <-done:
					return err
				case <-time.After(10 * time.Second):
					t.Fatal("the apply does not return")
					return nil
				}
			}
			deletion := map[ClientID][]DeleteRange{20: {{Clock: 0, Len: 1}}}

			require.ErrorIs(t, page(updateDeleting(deletion)), ErrPendingCap)
			assert.Zero(t, r.store.pendingDsRanges)

			require.NoError(t, page(updateDeleting(deletion, rootItem(stagedM, "t", nil, NewContentString("m")))))
			assert.Empty(t, r.text())
			require.Len(t, r.owed, 1)
			assert.Empty(t, r.owed[0].Ranges)
			assert.Equal(t, map[ClientID][]ClockRange{20: {{5, 1}}}, r.owed[0].Deletes)
		})
	}
}

func TestUnit_RoomNeeds_FirstIsTheFirstPartThatFitsBoth(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 364))
	for range 2000 {
		parts := make([][2]int, 1+r.IntN(20))
		needs := newRoomNeeds(len(parts))
		for i := range parts {
			parts[i] = [2]int{noRoomFits, noRoomFits}
		}
		for range 30 {
			i, need := r.IntN(len(parts)), [2]int{r.IntN(6), r.IntN(6)}
			if r.IntN(4) == 0 {
				need = [2]int{noRoomFits, noRoomFits}
			}
			parts[i] = need
			needs.set(i, need[0], need[1])
			room, deleteRoom := r.IntN(7)-1, r.IntN(7)-1
			if r.IntN(8) == 0 {
				room, deleteRoom = math.MaxInt, math.MaxInt
			}

			at, _ := needs.first(room, deleteRoom)

			require.Equal(t, slices.IndexFunc(parts, func(p [2]int) bool {
				return p[0] != noRoomFits && p[0] <= room && p[1] <= deleteRoom
			}), at)
		}
	}
}

// The owed part takes the last place, and what the frame's own part brings waits with
// all of it in the rest.
func TestUnit_StagedReplay_ADeletionOfWhatARestBringsIsInTheRest(t *testing.T) {
	r := newStagedRoom(1)
	x, y, z := ID{Client: 30}, ID{Client: 50}, ID{Client: 40}
	r.owed = []OwedPart{{ID: "Z", Ranges: map[ClientID][]ClockRange{40: {{0, 1}}}}}

	partial := requirePartial(t, r.page(updateDeleting(map[ClientID][]DeleteRange{30: {{Clock: 0, Len: 1}}},
		rootItem(x, "t", nil, NewContentString("x")), follows(y, ID{Client: 60}, "y"), follows(z, x, "z"))))

	assert.Equal(t, map[ClientID][]ClockRange{30: {{0, 1}}, 50: {{0, 1}}}, partial.Rest)
	assert.Equal(t, map[ClientID][]ClockRange{30: {{0, 1}}}, partial.Deletes)
	assert.Equal(t, 1, r.PendingStats().Guarded)
}

func TestUnit_StagedReplay_APartThatTheLastCommitCompletesIsTold(t *testing.T) {
	r := newStagedRoom(4)
	require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(follows(ID{Client: 40}, stagedN1, "a")), "load"))
	r.taken()
	r.owed = []OwedPart{{ID: "A", Ranges: map[ClientID][]ClockRange{40: {{0, 1}}}}}

	require.NoError(t, r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")))))

	assert.Empty(t, r.owed)
	assert.Equal(t, []string{"<nil>#0", "A#1"}, r.commits())
}

// The first commit's drain frees a place, and no clock that N2 waits for arrives.
func TestUnit_StagedReplay_APlaceThatADrainFreesIsOffered(t *testing.T) {
	r := newStagedRoom(2)
	require.NoError(t, r.page(waitingM()))
	require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(follows(ID{Client: 50}, stagedN1, "p")), "load"))
	r.land = func(any) error { return errCheckRefused }

	require.NoError(t, r.page(fullResend()))

	assert.Equal(t, uint64(1), r.StateVector().Clock(50))
	assert.Equal(t, 2, r.PendingStats().Guarded)
	assert.Empty(t, r.owed)
}

// What the drain of the frame's own commit lands goes to the other pages with the
// frame, also where the commit encodes no update for an observer.
func TestUnit_StagedReplay_TheRelayHasWhatTheDrainLanded(t *testing.T) {
	for _, observed := range []bool{false, true} {
		t.Run(fmt.Sprintf("observed %t", observed), func(t *testing.T) {
			r, peer := newStagedRoom(2), New(WithGC(false))
			require.NoError(t, r.page(waitingM()))
			require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(follows(ID{Client: 50}, stagedN1, "p")), "load"))
			r.land = func(any) error { return errCheckRefused }
			if observed {
				r.OnUpdate(func([]byte, any) {})
			}
			more := []*Item{follows(stagedN2, stagedM, "xy"), follows(ID{Client: 60}, stagedM, "z")}

			landed, _, err := ApplyUpdateV1Held(r.Doc, resend(nil, more...), "page")

			requirePartial(t, err)
			require.NoError(t, ApplyUpdateV1(peer, landed, nil))
			assert.Equal(t, uint64(1), peer.StateVector().Clock(50))
			assert.Equal(t, r.StateVector(), peer.StateVector())
		})
	}
}

// A page can have structs wait at every second clock and then send one array over all
// of them.
func TestUnit_StagedReplay_AnArrayCutAtEachValueCostsWhatItsLengthDoes(t *testing.T) {
	const few, many = 500, 5000
	for name, content := range map[string]func(vals ...any) Content{
		"any":  func(vals ...any) Content { return NewContentAny(vals...) },
		"json": func(vals ...any) Content { return NewContentJSON(vals...) },
	} {
		t.Run(name, func(t *testing.T) {
			perValue := func(n int) float64 {
				r := newStagedRoom(2 * n)
				absent := ID{Client: 60}
				for i := 1; i < n; i += 2 {
					require.NoError(t, r.page(craftedUpdate(&Item{ID: ID{Client: 30, Clock: uint64(i)}, Origin: &absent, Content: content("w")})))
				}
				update := craftedUpdate(&Item{ID: ID{Client: 30}, Origin: &absent, Content: content(slices.Repeat([]any{"v"}, n)...)})
				var err error
				_, bytes := allocated(func() { err = r.page(update) })
				require.NoError(t, err)
				require.Equal(t, n/2+1, r.PendingStats().Guarded, "each value joins the one that waits before it")
				return bytes / float64(n)
			}

			short, long := perValue(few), perValue(many)

			t.Logf("for each value: %.0f bytes of %d, %.0f of %d", short, few, long, many)
			assert.Less(t, long, 1.5*short)
		})
	}
}

// The oracle gives out each clock on its own.
func TestUnit_FirstOwners_GivesEachClockToTheFirstPartThatNamesIt(t *testing.T) {
	const clocks = 24
	r := rand.New(rand.NewPCG(7, 364))
	for range 5000 {
		named := make([]listedClocks, r.IntN(9))
		want := slices.Repeat([]int{-1}, clocks)
		for i := range named {
			o := listedClocks{ClockRange{r.Uint64N(clocks - 6), 1 + r.Uint64N(6)}, r.IntN(4)}
			named[i] = o
			for clock := o.Clock; clock < o.end(); clock++ {
				if want[clock] < 0 || o.owner < want[clock] {
					want[clock] = o.owner
				}
			}
		}

		owned := firstOwners(slices.Clone(named))

		got := slices.Repeat([]int{-1}, clocks)
		for i, o := range owned {
			if i > 0 {
				before := owned[i-1]
				require.True(t, before.end() < o.Clock || before.end() == o.Clock && before.owner != o.owner, "%v of %v", owned, named)
			}
			for clock := o.Clock; clock < o.end(); clock++ {
				got[clock] = o.owner
			}
		}
		require.Equal(t, want, got, "%v of %v", owned, named)
	}
}

// The queue and the parked deletions are full. Each part continues what the one
// before it had wait, so it needs no room of its own once that one waits.
func TestUnit_StagedReplay_APartJoinsWhatTheLastOneHadWait(t *testing.T) {
	clocks := func(from uint64) map[ClientID][]ClockRange { return map[ClientID][]ClockRange{20: {{from, 2}}} }
	deleting := func(n uint64) []byte { return updateDeleting(map[ClientID][]DeleteRange{20: {{Clock: 0, Len: n}}}) }
	for _, c := range []struct {
		name           string
		waiting, frame []byte
		owed           []OwedPart
		commits        []string
		text           string
		deletes        int
	}{
		{"structs", craftedUpdate(follows(stagedM, stagedN1, "ab")),
			craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")), follows(stagedM, stagedN1, "ABcdef")),
			[]OwedPart{{ID: "A", Ranges: clocks(2)}, {ID: "B", Ranges: clocks(4)}}, []string{"A#0", "B#1", "<nil>#2"}, "nabcdef", 0},
		{"deletions", deleting(2), deleting(6),
			[]OwedPart{{ID: "A", Deletes: clocks(2)}}, []string{"A#0", "<nil>#1"}, "", 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newStagedRoom(1)
			require.NoError(t, r.page(c.waiting))
			r.taken()
			r.owed = c.owed

			require.NoError(t, r.page(c.frame))

			assert.Empty(t, r.owed)
			assert.Equal(t, c.commits, r.commits())
			assert.Equal(t, c.text, r.text())
			assert.Zero(t, r.PendingStats().Guarded)
			assert.Equal(t, c.deletes, r.PendingStats().DeleteRanges)
		})
	}
}

// M's landing leaves a slot. The owed part, whose struct waits for the last of the
// frame's own end, is before that end, so the slot is the owed part's.
func TestUnit_StagedReplay_ALandingsRoomGoesToThePartsInOrder(t *testing.T) {
	last := ID{Client: 60}
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	r.taken()
	r.owed = []OwedPart{{ID: "A", Ranges: map[ClientID][]ClockRange{40: {{0, 1}}}}}

	require.NoError(t, r.page(resend(nil, follows(ID{Client: 30}, stagedM, "x"), follows(last, ID{Client: 30}, "z"), follows(ID{Client: 40}, last, "s"))))

	assert.Empty(t, r.owed)
	assert.Equal(t, []string{"<nil>#0", "A#1", "<nil>#2"}, r.commits())
	assert.Equal(t, "nmxzs", r.text())
	assert.Zero(t, r.PendingStats().Guarded)
}

// M lands and leaves a slot that B fits, and A, which is before B, goes first. The
// check of what B waits for fails, so no arrival has the frame tried again for B.
func TestUnit_StagedReplay_APartThatFitsIsTriedAfterTheOneThatWentFirst(t *testing.T) {
	r := newStagedRoom(2)
	stalled := ID{Client: 60}
	require.NoError(t, r.page(waitingM()))
	require.NoError(t, r.page(craftedUpdate(follows(stalled, stagedN1, "s"))))
	r.taken()
	r.owed = []OwedPart{
		{ID: "A", Ranges: map[ClientID][]ClockRange{40: {{0, 1}}}},
		{ID: "B", Ranges: map[ClientID][]ClockRange{50: {{0, 1}}}},
	}
	r.land = func(landing any) error {
		switch landing {
		case "M":
			return nil
		case "stalled":
			return errCheckRefused
		}
		return &HeldMessagesError{Messages: []GuardedMessage{messageOf("M", 20, ClockRange{0, 1}), messageOf("stalled", 60, ClockRange{0, 1})}}
	}

	require.NoError(t, r.page(resend(nil, follows(stalled, stagedN1, "S"),
		follows(ID{Client: 40}, stagedM, "a"), follows(ID{Client: 50}, stalled, "b"))))

	assert.Empty(t, r.owed)
	assert.Equal(t, uint64(1), r.StateVector().Clock(40))
	assert.Equal(t, uint64(0), r.StateVector().Clock(50))
	assert.Equal(t, 2, r.PendingStats().Guarded)
}

// The document holds B before the frame. It gets A behind the frame's commit, from the
// queue of what no judged origin sent, which counts for no owed part while it waits.
func TestUnit_StagedReplay_APartThatALandingCompletesIsToldBesideOneThatWasComplete(t *testing.T) {
	r := newStagedRoom(4)
	early, behind := ID{Client: 5}, ID{Client: 40}
	require.NoError(t, r.page(craftedUpdate(rootItem(early, "t", nil, NewContentString("b")))))
	require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(follows(behind, stagedN1, "a")), "load"))
	r.taken()
	r.owed = []OwedPart{
		{ID: "A", Ranges: map[ClientID][]ClockRange{40: {{0, 1}}}},
		{ID: "B", Ranges: map[ClientID][]ClockRange{5: {{0, 1}}}},
	}

	require.NoError(t, r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")))))

	assert.Empty(t, r.owed)
	assert.Equal(t, []string{"<nil>#0", "A#1", "B#2"}, r.commits())
	assert.Equal(t, uint64(1), r.StateVector().Clock(behind.Client))
}

// The queues hold M, whose landing is refused, and a, which lands behind the frame's
// first commit. That completes A, which is told once the frame leaves nothing, and
// leaves the one slot that a had.
func TestUnit_StagedReplay_ALandingThatCompletesAPartHasWhatWaitsTriedAgain(t *testing.T) {
	run := func(t *testing.T, more ...*Item) (*stagedRoom, error) {
		r := newStagedRoom(2)
		require.NoError(t, r.page(waitingM()))
		require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(follows(ID{Client: 40}, stagedN1, "a")), "load"))
		r.taken()
		r.owed = []OwedPart{{ID: "A", Ranges: map[ClientID][]ClockRange{40: {{0, 1}}}}}
		r.land = func(any) error { return errCheckRefused }
		return r, r.page(resend(nil, more...))
	}

	t.Run("which has no room for what waits", func(t *testing.T) {
		r, err := run(t, follows(ID{Client: 50}, stagedM, "b"), follows(ID{Client: 60}, stagedM, "c"))

		partial := requirePartial(t, err)
		assert.Equal(t, map[ClientID][]ClockRange{50: {{0, 1}}, 60: {{0, 1}}}, partial.Rest)
		assert.Equal(t, []string{"<nil>#0"}, r.commits())
		assert.Equal(t, 1, r.PendingStats().Guarded)
	})
	t.Run("which has room for what waits", func(t *testing.T) {
		r, err := run(t, follows(ID{Client: 50}, stagedM, "b"))

		require.NoError(t, err)
		assert.Equal(t, []string{"<nil>#0", "<nil>#1", "A#2"}, r.commits())
		assert.Equal(t, 2, r.PendingStats().Guarded)
	})
}

// The document holds a, collected, and the frame repeats it as it was. Its origin M
// waits, so it holds back b, which M waits for. The first commit leaves a out of the
// rest, and then b goes.
func TestUnit_StagedReplay_WhatFollowsAStructThatIsHeldIsTriedAfterTheNextCommit(t *testing.T) {
	r := newStagedRoom(1)
	a, b := ID{Client: 40}, ID{Client: 40, Clock: 1}
	require.NoError(t, r.page(craftedUpdate(follows(stagedM, b, "m"))))
	require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(collectedAt(a, 1)), "load"))
	r.taken()

	require.NoError(t, r.page(resend(nil, follows(a, stagedM, "a"), follows(b, stagedN1, "b"), follows(ID{Client: 50}, stagedM, "w"))))

	assert.Equal(t, []string{"<nil>#0", "<nil>#1", "<nil>#2"}, r.commits())
	assert.Equal(t, "nbmw", r.text())
	assert.Zero(t, r.PendingStats().Guarded)
}

// Two collected clocks wait for d. The first commit brings d, and they land behind
// it. The part's struct has those two and one more. As it is, that one would continue
// the collected ones, which no document takes.
func TestUnit_StagedReplay_APartsStructBeginsWhereTheDocumentEnds(t *testing.T) {
	r := newStagedRoom(1)
	d, next := ID{Client: 40}, ID{Client: 40, Clock: 1}
	require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(collectedAt(next, 2)), "load"))
	r.taken()
	r.owed = []OwedPart{{ID: "O", Ranges: map[ClientID][]ClockRange{40: {{1, 3}}}}}

	require.NoError(t, r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")), follows(d, stagedN1, "d"), follows(next, d, "xyz"))))

	assert.Equal(t, []string{"<nil>#0", "O#1"}, r.commits())
	assert.Equal(t, "nd", r.text())
	assert.Equal(t, uint64(4), r.StateVector().Clock(40))
	assert.Empty(t, r.owed)
}

// The landing refuses for good what the frame repeats, or what began to wait after
// the frame arrived. The document does not hold it, so the frame is not answered as applied,
// and what was refused does not go in as a page's own struct after all.
func TestUnit_StagedReplay_AMessageRefusedForGoodIsToldToTheFrame(t *testing.T) {
	refuse := func(any) error { return &RefusedItemsError{Items: []ID{stagedM}, Cause: errCheckRefused} }
	restM := map[ClientID][]ClockRange{20: {{0, 1}}}

	t.Run("a frame of that message alone", func(t *testing.T) {
		r := newStagedRoom(4)
		require.NoError(t, r.page(waitingM()))
		r.land = func(any) error { return errCheckRefused }
		require.NoError(t, r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")))))
		require.Equal(t, 1, r.PendingStats().Guarded)
		r.land = refuse
		r.SetGuardedRetry(func(any, uint64) bool { return true })

		partial := requirePartial(t, r.page(waitingM()))

		assert.Equal(t, restM, partial.Rest)
		require.NoError(t, partial.Err)
		assert.Zero(t, r.PendingStats().Guarded)
		assert.Equal(t, "n", r.text())
	})
	t.Run("a message that the frame brought", func(t *testing.T) {
		r := newStagedRoom(4)
		r.land = refuse
		r.owed = []OwedPart{
			{ID: "M", Ranges: map[ClientID][]ClockRange{20: {{0, 2}}}},
			{ID: "N1", Ranges: map[ClientID][]ClockRange{10: {{0, 1}}}},
		}

		partial := requirePartial(t, r.page(resend(nil, rootItem(ID{Client: 50}, "t", nil, NewContentString("c")))))

		assert.Equal(t, restM, partial.Rest)
		assert.Equal(t, "nc", r.text())
		assert.Equal(t, []string{
			`note M#0 "" owes 20:1+1 guards 20:0+1`,
			`check N1#1 "n" left=0+0`, `note N1#1 "n" owes`,
			`check landing rest "nM" frame=false`,
			`check <nil>#2 "nc" left=0+0`, `note <nil>#2 "nc" owes`,
		}, r.taken())
	})
	t.Run("a message that the frame's only commit had wait", func(t *testing.T) {
		r := newStagedRoom(4)
		require.NoError(t, r.page(waitingM()))
		a := ID{Client: 30}
		refused := false
		r.land = func(any) error {
			if refused {
				return nil
			}
			refused = true
			return &RefusedItemsError{Items: []ID{a}, Cause: errCheckRefused}
		}

		landed, _, err := ApplyUpdateV1Held(r.Doc, craftedUpdate(
			rootItem(stagedN1, "t", nil, NewContentString("n")), follows(a, stagedM, "a"),
		), "page")

		partial := requirePartial(t, err)
		assert.Equal(t, map[ClientID][]ClockRange{30: {{0, 1}}}, partial.Rest)
		require.NoError(t, partial.Err)
		assert.Equal(t, "nm", r.text())
		require.NotEmpty(t, landed, "the other pages are not sent what the frame committed")
		peer := New()
		text := peer.GetText("t")
		require.NoError(t, ApplyUpdateV1(peer, landed, nil))
		assert.Equal(t, "n", text.ToString())
	})
	// Both senders are pages that hold a, so the second frame can come from another
	// connection of the page that sent the first.
	a, end := ID{Client: 30}, ID{Client: 10, Clock: 2}
	for _, c := range []struct {
		name    string
		owed    []OwedPart
		more    []*Item
		commits []string
		text    string
	}{
		{"what another frame had wait, behind the last commit", nil, nil,
			[]string{"<nil>#0", "N#0", "<nil>#1"}, "nmxy"},
		{"what another frame had wait, before the last commit",
			[]OwedPart{{ID: "O", Ranges: map[ClientID][]ClockRange{50: {{0, 1}}, 51: {{0, 1}}}}},
			[]*Item{follows(ID{Client: 50}, end, "c"), follows(ID{Client: 51}, end, "e")},
			[]string{"<nil>#0", "N#0", "<nil>#1", "O#2"}, "nmxyce"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newStagedRoom(2)
			r.SetJudgedOrigins(func(origin any) bool { return origin == "page" || origin == "another connection" })
			require.NoError(t, r.page(waitingM()))
			r.taken()
			r.owed = c.owed
			landings := 0
			r.land = func(any) error {
				if landings++; landings == 2 {
					return &RefusedItemsError{Items: []ID{a}, Cause: errCheckRefused}
				}
				return nil
			}
			arrived := false
			r.OnUpdate(func([]byte, any) {
				if !arrived {
					arrived = true
					require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(follows(a, end, "a")), "another connection"))
					require.Equal(t, 2, r.PendingStats().Guarded)
				}
			})

			partial := requirePartial(t, r.page(resend(nil, append([]*Item{follows(stagedN2, stagedM, "xy"), follows(a, end, "a")}, c.more...)...)))

			assert.Equal(t, map[ClientID][]ClockRange{30: {{0, 1}}}, partial.Rest)
			require.NoError(t, partial.Err)
			assert.Equal(t, c.commits, r.commits())
			assert.Equal(t, c.text, r.text())
			assert.Zero(t, r.PendingStats().Guarded)
		})
	}
}

// A struct that waits names the root its sender may write. Another sender's struct
// has the clocks before it and its first, under another root, so what is left of it
// lands there.
func TestUnit_StagedReplay_WhatIsLeftOfAStructKeepsItsSendersRoots(t *testing.T) {
	for _, c := range []struct {
		name, first string
		staged      bool
	}{
		{"beside a sender of the other root", "u", false},
		{"beside a sender of the other root, in stages", "u", true},
		{"beside a sender of every root", "every", false},
		{"beside a sender of every root, in stages", "every", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := newJudgedParkingDoc()
			d.SetJudgedOrigins(func(origin any) bool { return origin != "load" })
			d.SetAllowedRoots(func(origin any) []string {
				if origin == "u" || origin == "t" {
					return []string{origin.(string)}
				}
				return nil
			})
			if c.staged {
				d.SetStagedReplay(func(any) []OwedPart { return nil })
			}
			u := d.GetText("u")
			at := ID{Client: 7, Clock: 5}
			require.NoError(t, ApplyUpdateV1(d, craftedUpdate(rootItem(at, "u", nil, NewContentString("ab"))), c.first))
			require.NoError(t, ApplyUpdateV1(d, craftedUpdate(rootItem(ID{Client: 7, Clock: 6}, "t", nil, NewContentString("Bcd"))), "t"))

			require.NoError(t, ApplyUpdateV1(d, craftedUpdate(rootItem(ID{Client: 7}, "u", nil, NewContentString("12345"))), "load"))

			assert.Contains(t, u.ToString(), "ab")
			assert.NotContains(t, u.ToString(), "cd")
			assert.Empty(t, d.GetText("t").ToString())
			assert.Zero(t, d.PendingStats().Guarded)
		})
	}
}

// commits is the part and the place of each of a frame's commits in r's trace.
func (r *stagedRoom) commits() []string {
	var parts []string
	for _, line := range r.trace {
		if note, ok := strings.CutPrefix(line, "note "); ok {
			part, _, _ := strings.Cut(note, " ")
			parts = append(parts, part)
		}
	}
	return parts
}

// Two parts whose n ranges each alternate are the worst case for finding whose each
// clock is. Moving memory shows only in the time.
func BenchmarkStagedReplay_AlternatingOwedRanges(b *testing.B) {
	for _, n := range []int{1000, 10_000, 100_000} {
		owed := []OwedPart{{ID: "A"}, {ID: "B"}}
		for i := range owed {
			ranges := make([]ClockRange, n)
			for at := range ranges {
				ranges[at] = ClockRange{uint64(4*at + 2*i), 1}
			}
			owed[i].Deletes = map[ClientID][]ClockRange{20: ranges}
		}
		for _, frame := range []struct {
			name   string
			update []byte
		}{
			{"a frame of another client", craftedUpdate(rootItem(ID{Client: 30}, "t", nil, NewContentString("x")))},
			{"a deletion across them", updateDeleting(map[ClientID][]DeleteRange{20: {{Clock: 0, Len: uint64(4 * n)}}})},
		} {
			b.Run(frame.name+"/"+strconv.Itoa(n), func(b *testing.B) {
				d := newJudgedParkingDoc()
				require.NoError(b, ApplyUpdateV1(d, craftedUpdate(collectedAt(ID{Client: 20}, uint64(4*n))), "load"))
				d.SetStagedReplay(func(any) []OwedPart { return owed })
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if err := ApplyUpdateV1(d, frame.update, "page"); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
