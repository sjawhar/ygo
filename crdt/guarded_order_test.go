package crdt

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// forgetOrder makes the next landing read the whole queue again. Its caller
// holds d's lock.
func forgetOrder(d *Doc) {
	if d.guarded != nil {
		d.guarded.order = nil
	}
}

// randomLandings lets random messages wait, brings what they wait for, and
// returns all that a caller can see of what follows: what each check is shown,
// each commit, each refusal and the document at the end. The checks answer at
// random, and other writes come between the landings. step runs, under the
// document's lock, in each check and after each commit.
func randomLandings(seed uint64, step func(*Doc)) []string {
	rng := rand.New(rand.NewPCG(seed, 1))
	d := newJudgedParkingDoc()
	d.clientID = 99 // the trace holds the encoded document
	trace := []string{}
	note := func(format string, a ...any) { trace = append(trace, fmt.Sprintf(format, a...)) }

	clients := make([]ClientID, 2+rng.IntN(5))
	for i := range clients {
		clients[i] = ClientID(10 + i)
	}
	clocks := make(map[ClientID]uint64)
	structs := 5 + rng.IntN(25)
	refs := append(make([]ID, 0, 4+structs), ID{Client: 5}, ID{Client: 5}, ID{Client: 6}, ID{Client: 7})
	var types []ID
	var now, later []*Item
	stopped := make(map[ClientID]bool)
	for range structs {
		client := clients[rng.IntN(len(clients))]
		it := &Item{ID: ID{Client: client, Clock: clocks[client]}}
		it.Content = NewContentString([]string{"a", "bcd", "\U0001F600e", "fg"}[rng.IntN(4)])
		switch kind := rng.IntN(10); {
		case kind < 2:
			it.Content = NewContentType(&NewYXmlElement("p").abstractType)
			if len(types) > 0 && kind == 0 {
				parent := types[rng.IntN(len(types))]
				it.parentID = &parent
			} else {
				it.Parent = &abstractType{name: "x"}
			}
			types = append(types, it.ID)
		case kind < 5 && len(types) > 0:
			parent := types[rng.IntN(len(types))]
			it.parentID = &parent
		default:
			origin := refs[rng.IntN(len(refs))]
			it.Origin = &origin
			if rng.IntN(4) == 0 {
				right := refs[rng.IntN(len(refs))]
				it.OriginRight = &right
			}
		}
		clocks[client] += it.Content.Len()
		refs = append(refs, ID{Client: client, Clock: clocks[client] - 1})
		stopped[client] = stopped[client] || rng.IntN(12) == 0
		if stopped[client] {
			later = append(later, it)
		} else {
			now = append(now, it)
		}
	}

	messages := make([]GuardedMessage, 1+rng.IntN(8))
	for i := range messages {
		messages[i] = GuardedMessage{ID: i, Ranges: make(map[ClientID][]ClockRange)}
	}
	for _, client := range clients {
		for at := uint64(0); at < clocks[client]; {
			length := 1 + rng.Uint64N(5)
			if rng.IntN(6) > 0 {
				m := messages[rng.IntN(len(messages))]
				m.Ranges[client] = append(m.Ranges[client], ClockRange{at, length + rng.Uint64N(2)})
			}
			at += length
		}
	}

	apply := func(name string, update []byte, origin any) {
		defer func() {
			if p := recover(); p != nil {
				note("%s: panic %v", name, p)
			}
		}()
		note("%s: %v", name, ApplyUpdateV1(d, update, origin))
	}
	p := ID{Client: 5}
	between := []func(){
		func() { apply("6", craftedUpdate(follows(ID{Client: 6}, p, "S")), "load") },
		func() { apply("7", craftedUpdate(follows(ID{Client: 7}, p, "T")), "load") },
		func() { apply("later", craftedUpdate(later...), "page") },
		func() {
			d.Transact(func(txn *Transaction) {
				if text := txn.GetText("t"); text.Len() > 0 {
					text.Delete(txn, 0, 1)
				}
			}, "delete")
		},
		func() { d.Transact(func(txn *Transaction) { txn.GetText("t").Insert(txn, 0, "w", nil) }, "insert") },
	}
	rng.Shuffle(len(between), func(i, j int) { between[i], between[j] = between[j], between[i] })

	d.SetApplyCheck(func(origin any, v *ApplyView) error {
		if _, landing := origin.(*GuardedLanding); !landing {
			return nil
		}
		var shown []string
		var ids []ID
		v.EachInserted(func(item InsertedItem) bool {
			shown = append(shown, shownAs(item))
			ids = append(ids, item.ID)
			return true
		})
		note("check %v %s", landingOf(origin), strings.Join(shown, ","))
		step(d)
		answer := rng.IntN(40)
		if landingOf(origin) == "rest" && answer < 26 {
			return &HeldMessagesError{Messages: messages}
		}
		switch {
		case answer < 24 || len(ids) == 0:
			return nil
		case answer < 32:
			return &RefusedItemsError{Items: ids[rng.IntN(len(ids)):], Cause: fmt.Errorf("refusal %d", len(trace))}
		case answer < 37:
			return &HeldMessagesError{}
		case answer < 39:
			return errCheckRefused
		}
		panic(fmt.Sprintf("panic %d", len(trace)))
	})
	d.OnGuardedRefused(func(ids []ID, cause error) { note("refused %s", refusalAs(ids, cause)) })
	d.OnGuardedCommit(func(_ []byte, origin any) {
		note("commit %v %q", landingOf(origin), d.GetText("t").ToString())
		d.mu.Lock()
		step(d)
		d.mu.Unlock()
		if len(between) > 0 && rng.IntN(3) == 0 {
			write := between[0]
			between = between[1:]
			write()
		}
	})

	apply("page", craftedUpdate(now...), "page")
	apply("5", landingSupply(), "load")
	for len(between) > 0 {
		write := between[0]
		between = between[1:]
		write()
	}
	note("again: %v", func() (err error) {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("panic %v", p)
			}
		}()
		return d.ApplyGuardedUpdateV1([]byte{0, 0})
	}())
	note("document %x", EncodeStateAsUpdateV1(d, nil))
	if d.guarded != nil {
		note("waiting %d %x", d.guarded.count, d.guarded.update())
	}
	return trace
}

// The order kept from one landing to the next is the one that reading the
// queue again before each of them gives.
func TestUnit_HeldMessagesError_AKeptOrderIsTheOneReadAgain(t *testing.T) {
	seen := make(map[string]int)
	for seed := range uint64(3000) {
		kept, again := randomLandings(seed, func(*Doc) {}), randomLandings(seed, forgetOrder)
		require.Equal(t, again, kept, "seed %d", seed)
		for _, line := range kept {
			word, _, _ := strings.Cut(line, " ")
			seen[word]++
		}
	}
	for _, word := range []string{"check", "commit", "refused", "waiting", "later:"} {
		assert.Greater(t, seen[word], 100, "the random runs hardly ever reach %q", word)
	}
}

// The document's lock is free between two landings. What another writer does
// there counts for the landings after it.
func TestUnit_HeldMessagesError_AWriteBetweenTwoLandingsCounts(t *testing.T) {
	p := ID{Client: 5}
	for _, tc := range []struct {
		name string
		// room is how many characters the check accepts.
		room    int
		waiting []byte
		between func(t *testing.T, d *Doc, room *int)
		want    []string
	}{
		{
			"a deletion makes room for the next message", 1, abc(),
			func(_ *testing.T, d *Doc, room *int) {
				d.Transact(func(txn *Transaction) { txn.GetText("t").Delete(txn, 0, 1) })
				*room++
			},
			[]string{
				"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "commit A Pa",
				"check B 20:0 b", "commit B ab", "check C 30:0 c", "refused 30:0: no room",
			},
		},
		{
			"an insertion takes the room of the next message", 3, abc(),
			func(_ *testing.T, d *Doc, room *int) {
				d.Transact(func(txn *Transaction) { txn.GetText("t").Insert(txn, 0, "ww", nil) })
				*room -= 2
			},
			[]string{
				"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "commit A Pa",
				"check B 20:0 b", "check C 30:0 c", "refused 20:0: no room", "refused 30:0: no room",
			},
		},
		{
			"a message arrives", 9, abc(),
			func(t *testing.T, d *Doc, _ *int) {
				judgedApply(t, d, craftedUpdate(follows(ID{Client: 40}, ID{Client: 41}, "d")), "page")
				judgedApply(t, d, craftedUpdate(follows(ID{Client: 41}, p, "e")), "load")
			},
			[]string{
				"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "commit A Pa",
				"check B 20:0 b", "commit B Pabe", "check C 30:0 c", "commit C Pabce", "check rest 40:0 d", "commit rest Pabced",
			},
		},
		{
			"what a message waits for is supplied", 9,
			craftedUpdate(follows(ID{Client: 10}, p, "a"), follows(ID{Client: 20}, ID{Client: 41}, "b"), follows(ID{Client: 30}, p, "c")),
			func(t *testing.T, d *Doc, _ *int) {
				judgedApply(t, d, craftedUpdate(follows(ID{Client: 41}, p, "e")), "load")
			},
			[]string{
				"check rest 10:0 a,30:0 c", "check A 10:0 a", "commit A Pa",
				"check B 20:0 b", "commit B Paeb", "check C 30:0 c", "commit C Paceb",
			},
		},
	} {
		for how, step := range map[string]func(*Doc){"kept": func(*Doc) {}, "read again": forgetOrder} {
			t.Run(tc.name+"/"+how, func(t *testing.T) {
				d := newJudgedParkingDoc()
				judgedApply(t, d, tc.waiting, "page")
				room, asked, wrote := tc.room, false, false
				trace := []string{}
				d.SetApplyCheck(func(origin any, v *ApplyView) error {
					if _, landing := origin.(*GuardedLanding); !landing {
						return nil
					}
					step(d)
					shown, size := []string{}, 0
					v.EachInserted(func(item InsertedItem) bool {
						text := item.Content.(*ContentString).Str
						shown, size = append(shown, fmt.Sprintf("%d:%d %s", item.ID.Client, item.ID.Clock, text)), size+len(text)
						return true
					})
					slices.Sort(shown)
					trace = append(trace, fmt.Sprintf("check %v %s", landingOf(origin), strings.Join(shown, ",")))
					if !asked {
						asked = true
						return &HeldMessagesError{Messages: []GuardedMessage{messageA, messageB, messageC}}
					}
					if size > room {
						return &RefusedItemsError{Cause: errors.New("no room")}
					}
					room -= size
					return nil
				})
				d.OnGuardedCommit(func(_ []byte, origin any) {
					trace = append(trace, fmt.Sprintf("commit %v %s", landingOf(origin), d.GetText("t").ToString()))
					if !wrote {
						wrote = true
						tc.between(t, d, &room)
					}
				})
				d.OnGuardedRefused(func(ids []ID, cause error) { trace = append(trace, "refused "+refusalAs(ids, cause)) })
				judgedApply(t, d, landingSupply(), "load")
				assert.Equal(t, tc.want, trace)
				assert.Zero(t, d.PendingStats().Guarded)
			})
		}
	}
}

// manyMessages is n messages of one struct each, the update that parks them,
// and the check's answer to each.
type manyMessages struct {
	name string
	of   func(n int) (parked []byte, messages []GuardedMessage)
	// refused is whether the check refuses every message.
	refused bool
	// clients is whether each message is of a client of its own. Every
	// transaction copies the document's state vector, so its bytes grow with them.
	clients bool
}

func typedMessages(n int) ([]byte, []GuardedMessage) {
	items, messages := make([]*Item, n), make([]GuardedMessage, n)
	origin := ID{Client: 5}
	for i := range items {
		id := ID{Client: 10, Clock: uint64(i)}
		items[i], messages[i] = follows(id, origin, "x"), messageOf(i, 10, ClockRange{id.Clock, 1})
		origin = id
	}
	return craftedUpdate(items...), messages
}

func chainedMessages(n int) ([]byte, []GuardedMessage) {
	items, messages := make([]*Item, n), make([]GuardedMessage, n)
	origin := ID{Client: 5}
	for i := range items {
		id := ID{Client: ClientID(10 + i)}
		items[i], messages[i] = follows(id, origin, "x"), messageOf(i, id.Client, ClockRange{0, 1})
		origin = id
	}
	return craftedUpdate(items...), messages
}

func backwards(of func(int) ([]byte, []GuardedMessage)) func(int) ([]byte, []GuardedMessage) {
	return func(n int) ([]byte, []GuardedMessage) {
		parked, messages := of(n)
		slices.Reverse(messages)
		return parked, messages
	}
}

func separateMessages(n int) ([]byte, []GuardedMessage) {
	items, messages := make([]*Item, n), make([]GuardedMessage, n)
	for i := range items {
		id := ID{Client: ClientID(10 + i)}
		items[i], messages[i] = follows(id, ID{Client: 5}, "x"), messageOf(i, id.Client, ClockRange{0, 1})
	}
	return craftedUpdate(items...), messages
}

// besideOne is n messages, each a struct of client 10, and before them one message
// whose structs each wait for one of theirs. In turn, each of theirs waits for the
// one before it of that message too, which can then only land a struct at a time.
func besideOne(inTurn, clients bool) func(int) ([]byte, []GuardedMessage) {
	return func(n int) ([]byte, []GuardedMessage) {
		items := make([]*Item, 0, 2*n)
		messages := append(make([]GuardedMessage, 0, 1+n), GuardedMessage{ID: "one", Ranges: make(map[ClientID][]ClockRange)})
		of := func(i int) ID {
			if clients {
				return ID{Client: ClientID(100_000 + i)}
			}
			return ID{Client: 9, Clock: uint64(i)}
		}
		origin := ID{Client: 5}
		for i := range n {
			id, its := ID{Client: 10, Clock: uint64(i)}, of(i)
			items = append(items, follows(id, origin, "x"), follows(its, id, "y"))
			messages = append(messages, messageOf(i, 10, ClockRange{id.Clock, 1}))
			messages[0].Ranges[its.Client] = append(messages[0].Ranges[its.Client], ClockRange{its.Clock, 1})
			if origin = id; inTurn {
				origin = its
			}
		}
		return craftedUpdate(items...), messages
	}
}

var manyMessageShapes = []manyMessages{
	{"typed by one client", typedMessages, false, false},
	{"beside one that waits for each", besideOne(false, false), false, false},
	{"beside one that waits for each, of many clients", besideOne(false, true), false, true},
	{"beside one that waits for each in turn", besideOne(true, false), false, false},
	{"each after the one before", chainedMessages, false, true},
	{"listed backwards", backwards(chainedMessages), false, true},
	{"each refused", separateMessages, true, true},
}

// waits is a document in which n messages wait for landingSupply alone.
func (m manyMessages) waits(tb testing.TB, n int) *Doc {
	parked, messages := m.of(n)
	d := newJudgedParkingDoc()
	require.NoError(tb, ApplyUpdateV1(d, parked, "page"))
	asked := false
	d.SetApplyCheck(func(origin any, _ *ApplyView) error {
		landing, ok := origin.(*GuardedLanding)
		switch {
		case !ok:
			return nil
		case !asked:
			asked = true
			return &HeldMessagesError{Messages: messages}
		case m.refused && landing.Message != nil:
			return &RefusedItemsError{Cause: errCheckRefused}
		}
		return nil
	})
	return d
}

// A page can let very many messages wait, so one message's landing or refusal
// must not cost more for the others that wait beside it. What it allocates says
// so on any machine, which a time does not.
func TestUnit_HeldMessagesError_ALandingCostsTheSameBesideManyMessages(t *testing.T) {
	const few, many = 100, 1000
	supply := landingSupply()
	for _, shape := range manyMessageShapes {
		t.Run(shape.name, func(t *testing.T) {
			perMessage := func(n int) (allocs, bytes float64) {
				// The first run is not counted: it fills what later ones reuse.
				for _, d := range []*Doc{shape.waits(t, n), shape.waits(t, n)} {
					judge := d.applyCheck
					d.SetApplyCheck(func(origin any, v *ApplyView) error {
						if d.guarded != nil && d.guarded.order != nil {
							waits := 0
							for _, waiting := range d.guarded.order.waits {
								waits += len(waiting)
							}
							assert.LessOrEqual(t, waits, 4*n)
						}
						return judge(origin, v)
					})
					var err error
					allocs, bytes = allocated(func() { err = ApplyUpdateV1(d, supply, "load") })
					require.NoError(t, err)
					require.Zero(t, d.PendingStats().Guarded)
				}
				return allocs / float64(n), bytes / float64(n)
			}
			allocs, bytes := perMessage(few)
			manyAllocs, manyBytes := perMessage(many)
			t.Logf("for each message: %.0f allocations and %.0f bytes of %d, %.0f and %.0f of %d", allocs, bytes, few, manyAllocs, manyBytes, many)
			assert.Less(t, manyAllocs, 1.5*allocs)
			if !shape.clients {
				assert.Less(t, manyBytes, 1.25*bytes)
			}
		})
	}
}

func BenchmarkGuardedLanding_ManyMessages(b *testing.B) {
	supply := landingSupply()
	for _, shape := range manyMessageShapes {
		for _, n := range []int{100, 1000, 10_000} {
			b.Run(fmt.Sprintf("%s/messages=%d", strings.ReplaceAll(shape.name, " ", "_"), n), func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					b.StopTimer()
					d := shape.waits(b, n)
					b.StartTimer()
					if err := ApplyUpdateV1(d, supply, "load"); err != nil {
						b.Fatal(err)
					}
					if d.PendingStats().Guarded != 0 {
						b.Fatal("a message still waits")
					}
				}
			})
		}
	}
}
