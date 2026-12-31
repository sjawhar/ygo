package crdt

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// typedRun is what a writer typed at once.
type typedRun struct {
	ID
	origin *ID
	text   string
}

func (r typedRun) clocks() ClockRange { return ClockRange{r.Clock, uint64(len(r.text))} }

// between is the clocks of r from from up to to, as a struct of its own.
func (r typedRun) between(from, to uint64) *Item {
	id, text := ID{r.Client, from}, r.text[from-r.Clock:to-r.Clock]
	switch {
	case from > r.Clock:
		return follows(id, ID{r.Client, from - 1}, text)
	case r.origin != nil:
		return follows(id, *r.origin, text)
	}
	return rootItem(id, "t", nil, NewContentString(text))
}

// accountPage is the origin of one frame.
type accountPage struct{ frame int }

// accountFrame is what a frame brings and deletes, one range for each writer.
type accountFrame struct{ structs, deletes map[ClientID]ClockRange }

// accountRoom gets random frames of several connections, with the frame of another
// one between the commits of the first, and looks after each frame where every struct
// and every deletion of it is. peer is sent what a provider relays, and nothing else.
type accountRoom struct {
	*stagedRoom
	t       *testing.T
	rng     *rand.Rand
	writers []ClientID
	typed   map[ClientID][]typedRun
	peer    *Doc
	send    accountSend
	// frames counts the frames, and inside is how many of them are being applied.
	frames, inside int
	// outer is the frame that is being applied, and commits what each has committed.
	outer   accountFrame
	commits map[any]int
	// broken is the ways in which the last frame broke the rule.
	broken []string
	log    []string
	seen   map[string]int
}

// accountSend applies update and returns what a provider relays to the other pages.
type accountSend func(d *Doc, update []byte, origin any) (relay []byte, err error)

func newAccountRoom(t *testing.T, seed uint64, seen map[string]int, send accountSend) *accountRoom {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 7364))
	r := &accountRoom{
		stagedRoom: newStagedRoom(1 + rng.IntN(5)), t: t, rng: rng, send: send, seen: seen,
		writers: []ClientID{10, 20, 30, 40}[:2+rng.IntN(3)],
		typed:   map[ClientID][]typedRun{}, commits: map[any]int{}, peer: New(WithGC(false)),
	}
	r.peer.GetText("t")
	var ends []ID
	for range 5 + rng.IntN(10) {
		writer := r.writers[rng.IntN(len(r.writers))]
		run := typedRun{ID: ID{writer, r.typedEnd(writer)}, text: "abc"[:1+rng.IntN(3)]}
		if len(ends) > 0 && rng.IntN(5) > 0 {
			run.origin = &ends[rng.IntN(len(ends))]
		}
		r.typed[writer] = append(r.typed[writer], run)
		ends = append(slices.Clone(ends), ID{writer, run.clocks().end() - 1})
	}
	r.SetJudgedOrigins(func(origin any) bool { _, ok := origin.(*accountPage); return ok })
	r.SetApplyCheck(r.answer)
	if rng.IntN(2) == 0 {
		r.SetGuardedRetry(func(any, uint64) bool { return rng.IntN(2) == 0 })
	}
	r.OnGuardedRefused(func([]ID, error) { seen["messages refused as they landed"]++ })
	r.OnGuardedCommit(func(update []byte, _ any) { r.relay(update) })
	committed := func(origin any) {
		r.commits[origin]++
		if r.inside == 1 && rng.IntN(3) == 0 {
			seen["frames between two commits"]++
			r.frame(r.between(r.outer))
		}
	}
	if seed%2 == 0 {
		r.OnUpdate(func(_ []byte, origin any) { committed(origin) })
		return r
	}
	// With no observer of updates a commit encodes none, and the relay is encoded apart.
	r.OnAfterTransaction(func(txn *Transaction) {
		if txn.changesDoc() {
			committed(txn.Origin)
		}
	})
	return r
}

func (r *accountRoom) typedEnd(writer ClientID) uint64 {
	runs := r.typed[writer]
	if len(runs) == 0 {
		return 0
	}
	return runs[len(runs)-1].clocks().end()
}

func (r *accountRoom) logf(format string, args ...any) {
	r.log = append(r.log, fmt.Sprintf(format, args...))
}

// answer is the apply check. It refuses a page's part now and then, and lets half of
// the landings stand.
func (r *accountRoom) answer(origin any, _ *ApplyView) error {
	landing, ok := origin.(*GuardedLanding)
	if !ok {
		if r.rng.IntN(20) == 0 {
			r.logf("  a part is refused")
			return errCheckRefused
		}
		return nil
	}
	clients := clientsSorted(landing.source.clients)
	items := landing.source.clients[clients[r.rng.IntN(len(clients))]]
	of := clocksIn(items[r.rng.IntN(len(items))])
	id := ID{items[0].ID.Client, of.Clock + r.rng.Uint64N(of.Len)}
	switch r.rng.IntN(8) {
	case 0, 1:
		r.logf("  a landing: %v is refused for good", id)
		return &RefusedItemsError{Items: []ID{id}, Cause: errCheckRefused}
	case 2:
		r.logf("  a landing does not stand")
		return errCheckRefused
	case 3:
		r.logf("  a landing is asked for by message, from %v", id)
		return &HeldMessagesError{Messages: []GuardedMessage{messageOf(id, id.Client, ClockRange{id.Clock, 1 + r.rng.Uint64N(3)})}}
	}
	r.logf("  a landing stands")
	return nil
}

// random is a frame of a page that knows about what the document has, and more.
func (r *accountRoom) random() accountFrame {
	f := accountFrame{map[ClientID]ClockRange{}, map[ClientID]ClockRange{}}
	some := func(from, end uint64) ClockRange {
		if r.rng.IntN(2) == 0 {
			end = from + 1 + r.rng.Uint64N(end-from)
		}
		return ClockRange{from, end - from}
	}
	for _, writer := range r.writers {
		end := r.typedEnd(writer)
		if end == 0 {
			continue
		}
		if r.rng.IntN(4) > 0 {
			from := r.store.NextClock(writer)
			if r.rng.IntN(4) == 0 {
				from = r.rng.Uint64N(end)
			}
			if from < end {
				f.structs[writer] = some(from, end)
			}
		}
		switch brings := f.structs[writer]; {
		case r.rng.IntN(3) == 0:
			f.deletes[writer] = some(r.rng.Uint64N(end), end)
		case brings.Len > 0 && r.rng.IntN(3) == 0:
			f.deletes[writer] = some(brings.Clock, brings.end())
		}
	}
	return f
}

// owe has the caller store that a page still has some of what the document lacks.
func (r *accountRoom) owe() {
	writer := r.writers[r.rng.IntN(len(r.writers))]
	from, end := r.store.NextClock(writer), r.typedEnd(writer)
	if from >= end {
		return
	}
	from += r.rng.Uint64N(end - from)
	part := OwedPart{ID: fmt.Sprint("owed ", len(r.log)), Ranges: map[ClientID][]ClockRange{writer: {{from, 1 + r.rng.Uint64N(end-from)}}}}
	r.logf("the caller is owed %v", part.Ranges)
	r.owed = append(r.owed, part)
}

// between is a frame of another connection, with some of what of brings.
func (r *accountRoom) between(of accountFrame) accountFrame {
	if r.rng.IntN(3) == 0 {
		return r.random()
	}
	f := accountFrame{map[ClientID]ClockRange{}, map[ClientID]ClockRange{}}
	for _, writer := range r.writers {
		if clocks := of.structs[writer]; clocks.Len > 0 && r.rng.IntN(2) == 0 {
			skip := r.rng.Uint64N(clocks.Len)
			f.structs[writer] = ClockRange{clocks.Clock + skip, clocks.Len - skip}
		}
	}
	return f
}

func (r *accountRoom) encode(f accountFrame) []byte {
	var items []*Item
	deletes := map[ClientID][]DeleteRange{}
	for _, writer := range r.writers {
		brings := f.structs[writer]
		for _, run := range r.typed[writer] {
			for from, end := max(run.Clock, brings.Clock), min(run.clocks().end(), brings.end()); from < end; {
				to := end
				if r.rng.IntN(3) == 0 {
					to = from + 1 + r.rng.Uint64N(end-from)
				}
				items = append(items, run.between(from, to))
				from = to
			}
		}
		if clocks := f.deletes[writer]; clocks.Len > 0 {
			deletes[writer] = []DeleteRange{DeleteRange(clocks)}
		}
	}
	return updateDeleting(deletes, items...)
}

func (r *accountRoom) relay(update []byte) {
	if len(update) > 0 {
		require.NoError(r.t, ApplyUpdateV1(r.peer, update, nil))
	}
}

// frame sends f and looks where the document and the answer have it.
func (r *accountRoom) frame(f accountFrame) {
	r.frames++
	origin, name, outer := &accountPage{r.frames}, r.name, r.outer
	r.logf("frame %d of %d brings %v and deletes %v", r.frames, r.inside, f.structs, f.deletes)
	update := r.encode(f)
	r.name, r.outer = fmt.Sprint("frame ", r.frames), f
	r.inside++
	relay, err := r.send(r.Doc, update, origin)
	r.inside--
	r.name, r.outer = name, outer
	r.logf("frame %d: %v", origin.frame, err)
	r.relay(relay)
	r.account(f, origin, err)
	if r.inside == 0 {
		r.comparePeer()
	}
}

func (r *accountRoom) breaks(how string, id ID) {
	if !slices.Contains(r.broken, how) {
		r.broken = append(r.broken, how)
		r.logf("  BROKEN: %s: %v", how, id)
	}
}

func (r *accountRoom) account(f accountFrame, origin any, err error) {
	var partial *PartialApplyError
	switch {
	case errors.As(err, &partial):
		r.seen["frames that leave a rest"]++
	case err != nil && !errors.Is(err, ErrApplyCheckDrain):
		if r.commits[origin] > 0 {
			r.breaks("a frame is refused whole after a commit", ID{})
		}
		return
	default:
		partial = &PartialApplyError{}
	}
	if r.commits[origin] > 1 {
		r.seen["frames of several commits"]++
	}
	answer := "a frame is answered as applied"
	if err != nil {
		answer = "a frame leaves a rest"
	}
	look := func(what string, clocks map[ClientID]ClockRange, named map[ClientID][]ClockRange, keeps func(ID) bool) {
		for _, writer := range r.writers {
			for clock := clocks[writer].Clock; clock < clocks[writer].end(); clock++ {
				id := ID{writer, clock}
				switch kept, isNamed := keeps(id), covered(named[writer], clock); {
				case !kept && !isNamed:
					r.breaks(answer+", and "+what+" of it is nowhere", id)
				case kept && isNamed:
					r.breaks(answer+", and "+what+" of it is named and kept", id)
				}
			}
		}
	}
	// A struct that waits can begin with clocks that the store has.
	look("a struct", f.structs, partial.Rest, func(id ID) bool {
		return id.Clock < r.store.NextClock(id.Client) || r.Doc.guarded != nil && covered(clocksOf(r.Doc.guarded.clients[id.Client]), id.Clock)
	})
	look("a deletion", f.deletes, partial.Deletes, func(id ID) bool {
		return deletedAt(r.Doc, id) || covered(clockRangesOf(r.store.pendingDs.clients[id.Client]), id.Clock)
	})
}

// comparePeer looks for what the document has and no provider has relayed.
func (r *accountRoom) comparePeer() {
	for _, writer := range r.writers {
		for clock := range r.store.NextClock(writer) {
			switch id := (ID{writer, clock}); {
			case clock >= r.peer.store.NextClock(writer):
				r.breaks("a struct that the document has is not relayed", id)
			case deletedAt(r.Doc, id) && !deletedAt(r.peer, id):
				r.breaks("a deletion that the document has made is not relayed", id)
			}
		}
	}
}

func covered(ranges []ClockRange, clock uint64) bool {
	return slices.ContainsFunc(ranges, func(r ClockRange) bool { return r.Clock <= clock && clock < r.end() })
}

func deletedAt(d *Doc, id ID) bool {
	return slices.ContainsFunc(d.store.clients[id.Client], func(it *Item) bool {
		return it.Deleted && covered([]ClockRange{clocksIn(it)}, id.Clock)
	})
}

// searchAccounts sends random frames to many rooms, and fails with the first seed of
// each way in which one breaks the rule that SetStagedReplay states.
func searchAccounts(t *testing.T, send accountSend) {
	t.Helper()
	const rooms = 2000
	broken, seen := map[string]int{}, map[string]int{
		"frames that leave a rest": 0, "frames of several commits": 0,
		"frames between two commits": 0, "messages refused as they landed": 0,
	}
	for seed := range uint64(rooms) {
		r := newAccountRoom(t, seed, seen, send)
		for range 4 + r.rng.IntN(9) {
			if r.rng.IntN(4) == 0 {
				r.owe()
			}
			if r.frame(r.random()); len(r.broken) > 0 {
				break
			}
		}
		for _, how := range r.broken {
			if broken[how]++; broken[how] == 1 {
				t.Errorf("seed %d, a queue of %d: %s\n%s", seed, r.maxPendingItemsLimit(), how, strings.Join(r.log, "\n"))
			}
		}
	}
	t.Logf("%d rooms: %v", rooms, seen)
	for how, n := range broken {
		t.Errorf("%d of %d rooms: %s", n, rooms, how)
	}
	for what, n := range seen {
		require.Greater(t, n, rooms/20, "the search has too few %s", what)
	}
}

func TestUnit_StagedReplay_EachStructOfAFrameIsInOnePlace(t *testing.T) {
	searchAccounts(t, func(d *Doc, update []byte, origin any) ([]byte, error) {
		landed, held, err := ApplyUpdateV1Held(d, update, origin)
		switch {
		case err != nil && !errors.Is(err, ErrApplyCheckDrain):
			return landed, err
		case held:
			return nil, err
		}
		return update, err
	})
}
