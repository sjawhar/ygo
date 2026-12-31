package crdt

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stagedRoom is a document that replays in stages, with a caller that records
// what is owed as a commit note's reader does.
type stagedRoom struct {
	*Doc
	// name is what the rest of a frame's own message is stored under.
	name  string
	trace []string
	owed  []OwedPart
	// judge answers the check of a page's part.
	judge func(part FramePart) error
	// land answers the check of a landing.
	land func(landing any) error
	// guarded is the most structs that waited in the guarded queue at once.
	guarded int
	// rest is what the last check of a page's part read.
	rest OwedPart
}

// newStagedRoom is a room whose queues hold limit structs.
func newStagedRoom(limit int) *stagedRoom {
	r := &stagedRoom{Doc: newJudgedParkingDoc(), name: "N"}
	r.SetMaxPendingItems(limit)
	text := r.GetText("t")
	r.SetStagedReplay(func(any) []OwedPart {
		return slices.Clone(r.owed)
	})
	r.SetApplyCheck(func(origin any, v *ApplyView) error {
		r.guarded = max(r.guarded, r.guardedCount())
		part, ok := v.FramePart()
		if _, landing := origin.(*GuardedLanding); landing {
			r.trace = append(r.trace, fmt.Sprintf("check landing %v %q frame=%t", landingOf(origin), v.TextString(text), ok))
			if r.land != nil {
				return r.land(landingOf(origin))
			}
			return nil
		}
		r.rest = v.FrameRest()
		r.trace = append(r.trace, fmt.Sprintf("check %v#%d %q left=%d+%d", part.ID, part.Index, v.TextString(text), part.Ranges, part.Deletes))
		if r.judge != nil {
			return r.judge(part)
		}
		return nil
	})
	r.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		r.guarded = max(r.guarded, r.guardedCount())
		part, ok := v.FramePart()
		if !ok {
			return nil
		}
		rest := v.FrameRest()
		if rest.ID == nil {
			rest.ID = r.name
		}
		as := fmt.Sprintf("note %v#%d %q owes%s", part.ID, part.Index, v.TextString(text), owedAs(rest))
		if len(part.Guarded) > 0 {
			as += " guards" + rangesAs(part.Guarded)
		}
		r.trace = append(r.trace, as)
		at := slices.IndexFunc(r.owed, func(p OwedPart) bool { return p.ID == rest.ID })
		switch {
		case part.Ranges+part.Deletes == 0 && at >= 0:
			r.owed = slices.Delete(r.owed, at, at+1)
		case part.Ranges+part.Deletes == 0:
		case at >= 0:
			r.owed[at] = rest
		default:
			r.owed = append(r.owed, rest)
		}
		return nil
	})
	return r
}

func owedAs(rest OwedPart) string {
	as := rangesAs(rest.Ranges)
	if len(rest.Deletes) > 0 {
		as += " deletes" + rangesAs(rest.Deletes)
	}
	return as
}

func (r *stagedRoom) page(update []byte) error { return ApplyUpdateV1(r.Doc, update, "page") }

// pageIn is page with the V1 update sent in V2 form where v2 is set.
func (r *stagedRoom) pageIn(t *testing.T, v2 bool, update []byte) error {
	t.Helper()
	if !v2 {
		return r.page(update)
	}
	converted, err := UpdateV1ToV2(update)
	require.NoError(t, err)
	return ApplyUpdateV2(r.Doc, converted, "page")
}

func (r *stagedRoom) text() string { return r.GetText("t").ToString() }

// taken is the trace since the last call.
func (r *stagedRoom) taken() []string {
	trace := r.trace
	r.trace = nil
	return trace
}

func requirePartial(t *testing.T, err error) *PartialApplyError {
	t.Helper()
	var partial *PartialApplyError
	require.ErrorAs(t, err, &partial)
	require.NotErrorIs(t, err, ErrPendingCap)
	require.NotErrorIs(t, err, ErrInvalidUpdate)
	return partial
}

// The message M of these frames is client 20's "m", which waits for N1. N2
// waits for M. A resend carries M as "M", so a text that shows "M" has lost the
// bytes that arrived first.
var (
	stagedN1 = ID{Client: 10}
	stagedM  = ID{Client: 20}
	stagedN2 = ID{Client: 10, Clock: 1}
)

func waitingM() []byte { return craftedUpdate(follows(stagedM, stagedN1, "m")) }

// resend is a frame of N1, M and more, which deletes ranges.
func resend(ranges map[ClientID][]DeleteRange, more ...*Item) []byte {
	return updateDeleting(ranges, append([]*Item{
		rootItem(stagedN1, "t", nil, NewContentString("n")),
		follows(stagedM, stagedN1, "M"),
	}, more...)...)
}

func fullResend() []byte { return resend(nil, follows(stagedN2, stagedM, "xy")) }

func collectedAt(id ID, n uint64) *Item {
	return &Item{ID: id, Content: NewContentDeleted(n), Deleted: true}
}

// owingRoom is a room with room for one waiting struct that has applied N1 and
// M and is owed what update has past them.
func owingRoom(t *testing.T, update []byte) *stagedRoom {
	t.Helper()
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	r.land = func(any) error { return errCheckRefused }
	requirePartial(t, r.page(update))
	r.land = nil
	require.NoError(t, ApplyUpdateV1(r.Doc, waitingM(), "load"))
	require.Equal(t, "nm", r.text())
	require.Len(t, r.owed, 1)
	r.taken()
	return r
}

// The queue has room for M alone. The frame's first part supplies what M waits
// for, M lands as its own message with the bytes that arrived first, and the
// frame's second part then goes under the frame's own identity.
func TestUnit_StagedReplay_AFullResendPassesAnExactlyFullQueue(t *testing.T) {
	for _, f := range applyFormats {
		t.Run(f.name, func(t *testing.T) {
			r := newStagedRoom(1)
			require.NoError(t, r.page(waitingM()))
			r.taken()

			var err error
			if f.v2 {
				converted, convertErr := UpdateV1ToV2(fullResend())
				require.NoError(t, convertErr)
				err = ApplyUpdateV2(r.Doc, converted, "page")
			} else {
				err = r.page(fullResend())
			}

			require.NoError(t, err)
			assert.Equal(t, []string{
				`check <nil>#0 "n" left=1+0`, `note <nil>#0 "n" owes 10:1+2`,
				`check landing rest "nm" frame=false`,
				`check <nil>#1 "nmxy" left=0+0`, `note <nil>#1 "nmxy" owes`,
			}, r.taken())
			assert.Equal(t, "nmxy", r.text())
			assert.Empty(t, r.owed)
			assert.Equal(t, 1, r.guarded)
			assert.Zero(t, r.PendingStats().Guarded)
		})
	}
}

// Without the setting the page's own copy of M goes in with the frame, in one
// commit that is of no part.
func TestUnit_Doc_SetStagedReplay_NilAppliesAFrameWhole(t *testing.T) {
	r := newStagedRoom(1)
	r.SetStagedReplay(nil)
	require.NoError(t, r.page(waitingM()))
	r.taken()

	require.NoError(t, r.page(fullResend()))

	assert.Equal(t, []string{`check <nil>#0 "nMxy" left=0+0`}, r.taken())
}

// N1 stands whatever becomes of M, and the caller is told what the document does
// not keep. The frame is tried no further where M goes on waiting. A refusal gives M's
// place to N2.
func TestUnit_StagedReplay_ALandingThatDoesNotStandLeavesAPartialApply(t *testing.T) {
	errPanic := errors.New("the landing's check panics")
	restN2 := map[ClientID][]ClockRange{10: {{1, 2}}}
	for _, c := range []struct {
		name     string
		land     func(any) error
		rest     map[ClientID][]ClockRange
		panicked any
		owed     string
		more     []string
	}{
		{"fails", func(any) error { return errCheckRefused }, restN2, nil, " 10:1+2", nil},
		{"held", func(any) error {
			return &HeldMessagesError{Messages: []GuardedMessage{messageOf("M", 20, ClockRange{0, 1})}}
		}, restN2, nil, " 10:1+2", nil},
		{"panics", func(any) error { panic(errPanic) }, restN2, errPanic, " 10:1+2", nil},
		{"refused", func(any) error {
			return &RefusedItemsError{Items: []ID{stagedM}, Cause: errCheckRefused}
		}, map[ClientID][]ClockRange{20: {{0, 1}}}, nil, "", []string{`note <nil>#1 "n" owes guards 10:1+2`}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newStagedRoom(1)
			require.NoError(t, r.page(waitingM()))
			r.taken()
			r.land = c.land

			partial := requirePartial(t, r.page(fullResend()))

			assert.Equal(t, c.rest, partial.Rest)
			assert.Empty(t, partial.Deletes)
			require.NoError(t, partial.Err)
			assert.Equal(t, c.panicked, partial.Panic)
			assert.Equal(t, append([]string{`check <nil>#0 "n" left=1+0`, `note <nil>#0 "n" owes 10:1+2`}, c.more...),
				slices.DeleteFunc(r.taken(), func(line string) bool {
					return line == `check landing rest "nm" frame=false` || line == `check landing M "nm" frame=false`
				}))
			assert.Equal(t, "n", r.text())
			owed := ""
			for _, part := range r.owed {
				owed += owedAs(part)
			}
			assert.Equal(t, c.owed, owed)
			assert.Equal(t, 1, r.PendingStats().Guarded)
			assert.LessOrEqual(t, r.guarded, 1)
		})
	}
}

// While M waits, a resend brings nothing that can go, and is the cap's to
// refuse. Once M is in, the resend completes the message it is of.
func TestUnit_StagedReplay_AResendCompletesWhatIsOwed(t *testing.T) {
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	r.land = func(any) error { return errCheckRefused }
	requirePartial(t, r.page(fullResend()))
	r.land, r.name = nil, "a later message"
	r.taken()

	require.ErrorIs(t, r.page(fullResend()), ErrPendingCap)
	assert.Empty(t, r.taken())
	assert.Equal(t, "n", r.text())

	require.NoError(t, ApplyUpdateV1(r.Doc, waitingM(), "load"))
	r.taken()
	require.NoError(t, r.page(fullResend()))
	assert.Equal(t, []string{`check N#0 "nmxy" left=0+0`, `note N#0 "nmxy" owes`}, r.taken())
	assert.Empty(t, r.owed)
}

// A frame is staged only for a message that it repeats. One without M is the
// cap's to refuse, and changes nothing.
func TestUnit_StagedReplay_AFrameWithoutTheWaitingMessageMeetsTheCap(t *testing.T) {
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	r.taken()

	err := r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")), follows(stagedN2, stagedM, "xy")))

	require.ErrorIs(t, err, ErrPendingCap)
	assert.Empty(t, r.taken())
	assert.Empty(t, r.text())
	assert.Empty(t, r.owed)
	assert.Equal(t, 1, r.PendingStats().Guarded)
}

// The check is where the caller reserves its room for the rest. Its error is the
// frame's while nothing has gone, and a partial apply's after that.
func TestUnit_StagedReplay_ACheckThatHasNoRoomForTheRest(t *testing.T) {
	noRoom := fmt.Errorf("no room for the rest: %w", ErrPendingCap)
	at := func(index int) func(FramePart) error {
		return func(part FramePart) error {
			if part.Index == index {
				return noRoom
			}
			return nil
		}
	}

	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	r.judge = at(0)
	err := r.page(fullResend())
	require.ErrorIs(t, err, ErrPendingCap)
	var partial *PartialApplyError
	require.NotErrorAs(t, err, &partial)
	assert.Empty(t, r.text())
	assert.Empty(t, r.owed)
	assert.Equal(t, 1, r.PendingStats().Guarded)

	r.judge = at(1)
	partial = requirePartial(t, r.page(fullResend()))
	require.ErrorIs(t, partial.Err, ErrPendingCap)
	assert.Equal(t, map[ClientID][]ClockRange{10: {{1, 2}}}, partial.Rest)
	assert.Equal(t, "nm", r.text())
	require.Len(t, r.owed, 1)
	assert.Equal(t, " 10:1+2", owedAs(r.owed[0]))
}

// The counts are the rest's, known in the check, and the note then reads a rest
// of that size.
func TestUnit_ApplyView_FramePartCountsWhatFrameRestReturns(t *testing.T) {
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	r.land = func(any) error { return errCheckRefused }
	var part FramePart
	r.judge = func(p FramePart) error {
		part = p
		return nil
	}

	requirePartial(t, r.page(resend(map[ClientID][]DeleteRange{10: {{Clock: 3, Len: 2}}},
		follows(stagedN2, stagedM, "xy"), collectedAt(ID{Client: 10, Clock: 3}, 2), follows(ID{Client: 30}, stagedM, "w"))))

	assert.Equal(t, FramePart{Ranges: 2, Deletes: 1}, part)
	require.Len(t, r.owed, 1)
	assert.Equal(t, " 10:1+4 30:0+1 deletes 10:3+2", owedAs(r.owed[0]))
	assert.Equal(t, OwedPart{Ranges: r.owed[0].Ranges, Deletes: r.owed[0].Deletes}, r.rest)
}

// A frame goes on for as long as the messages it repeats keep landing, and its
// structs take no more of the queue than there is.
func TestUnit_StagedReplay_GoesOnAsLongAsClocksArrive(t *testing.T) {
	second, third := ID{Client: 20, Clock: 1}, ID{Client: 10, Clock: 2}
	r := newStagedRoom(2)
	require.NoError(t, r.page(craftedUpdate(follows(stagedM, stagedN1, "m"), follows(second, stagedN2, "p"))))

	require.NoError(t, r.page(resend(nil, follows(stagedN2, stagedM, "x"), follows(second, stagedN2, "P"), follows(third, second, "z"))))

	assert.Equal(t, "nmxpz", r.text())
	assert.Empty(t, r.owed)
	assert.Equal(t, 2, r.guarded)
	assert.Zero(t, r.PendingStats().Guarded)
}

// The clocks that a message is owed are its own whatever a resend carries for
// them: other structs, other or longer text, another place or no content. Clocks
// that it is not owed are the new message's.
func TestUnit_StagedReplay_OwedClocksKeepTheirMessage(t *testing.T) {
	whole := func(text string) []string {
		return []string{fmt.Sprintf("check N#0 %q left=0+0", text), fmt.Sprintf("note N#0 %q owes", text)}
	}
	for _, c := range []struct {
		name    string
		deletes map[ClientID][]DeleteRange
		again   []*Item
		trace   []string
	}{
		{"split", nil, []*Item{follows(stagedN2, stagedM, "x"), follows(ID{Client: 10, Clock: 2}, stagedN2, "y")}, whole("nmxy")},
		{"longer text and a new edit", nil, []*Item{follows(stagedN2, stagedM, "\u20ac\u20ac\u20ac")}, append(whole("nm\u20ac\u20ac"),
			"check <nil>#1 \"nm\u20ac\u20ac\u20ac\" left=0+0", "note <nil>#1 \"nm\u20ac\u20ac\u20ac\" owes")},
		{"another place", nil, []*Item{follows(stagedN2, stagedN1, "xy")}, whole("nxym")},
		{"collected", map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 2}}}, []*Item{collectedAt(stagedN2, 2)}, whole("nm")},
		{"collected without a deletion", nil, []*Item{collectedAt(stagedN2, 2)}, whole("nm")},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := owingRoom(t, fullResend())
			r.name = "a new edit"

			require.NoError(t, r.page(resend(c.deletes, c.again...)))

			assert.Equal(t, c.trace, r.taken())
			assert.Empty(t, r.owed)
		})
	}
}

// What a changed resend leaves out stays owed to the message that brought the
// clocks first.
func TestUnit_ApplyView_FrameRestKeepsTheFirstOwnerAfterAChangedResend(t *testing.T) {
	r := owingRoom(t, resend(nil, follows(stagedN2, stagedM, "wxyz")))
	r.name = "a new edit"

	require.NoError(t, r.page(resend(nil, follows(stagedN2, stagedM, "\u20ac\u20ac"))))

	require.Len(t, r.owed, 1)
	assert.Equal(t, "N", r.owed[0].ID)
	assert.Equal(t, " 10:3+2", owedAs(r.owed[0]))
	assert.Equal(t, r.owed[0], r.rest)

	require.NoError(t, r.page(resend(nil, follows(stagedN2, stagedM, "\u20ac\u20ac!!"))))
	assert.Empty(t, r.owed)
	assert.Equal(t, "nm\u20ac\u20ac!!", r.text())
}

// Two records can name one clock. It is the first one's, and the second is owed
// only what the first does not name.
func TestUnit_StagedReplay_AClockOwedTwiceIsTheFirstOwners(t *testing.T) {
	r := newStagedRoom(1)
	abc := rootItem(stagedN1, "t", nil, NewContentString("abc"))
	require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(abc), "load"))
	r.owed = []OwedPart{
		{ID: "A", Ranges: map[ClientID][]ClockRange{10: {{3, 1}}}, Deletes: map[ClientID][]ClockRange{10: {{0, 2}}}},
		{ID: "B", Ranges: map[ClientID][]ClockRange{10: {{3, 2}}}, Deletes: map[ClientID][]ClockRange{10: {{1, 2}}}},
	}

	require.NoError(t, r.page(updateDeleting(map[ClientID][]DeleteRange{10: {{Len: 1}, {Clock: 2, Len: 1}}}, abc)))

	assert.Equal(t, []string{
		`check A#0 "bc" left=1+1`, `note A#0 "bc" owes 10:3+1 deletes 10:1+1`,
		`check B#1 "b" left=1+0`, `note B#1 "b" owes 10:4+1`,
	}, r.taken())

	require.NoError(t, r.page(updateDeleting(map[ClientID][]DeleteRange{10: {{Len: 3}}},
		abc, follows(ID{Client: 10, Clock: 3}, ID{Client: 10, Clock: 2}, "de"))))

	assert.Equal(t, []string{
		`check A#0 "d" left=0+0`, `note A#0 "d" owes`,
		`check B#1 "de" left=0+0`, `note B#1 "de" owes`,
	}, r.taken())
	assert.Empty(t, r.owed)
}

// The part that goes first can collect the type that a later part's struct is in.
// That struct was decoded before, and must not enter the type that is gone. Where
// the struct still waits, the type has no root above it any more, and the sender
// keeps an edit that its roots allow.
func TestUnit_StagedReplay_AParentCollectedByAnEarlierPart(t *testing.T) {
	outer, inner, sibling := ID{Client: 10}, ID{Client: 10, Clock: 1}, ID{Client: 10, Clock: 2}
	waiting := ID{Client: 30, Clock: 1}
	element := func() Content { return NewContentType(&NewYXmlElement("p").abstractType) }
	for _, c := range []struct {
		name string
		item *Item
	}{
		{"it goes in", &Item{ID: ID{Client: 30}, parentID: &outer, Content: NewContentString("c")}},
		{"it waits and names the type", &Item{ID: waiting, parentID: &inner, Content: NewContentString("c")}},
		{"it waits and names a sibling in the type", follows(waiting, sibling, "c")},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newStagedRoom(1)
			WithGC(true)(r.Doc)
			r.SetAllowedRoots(func(any) []string { return []string{"x"} })
			require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(
				rootItem(outer, "x", nil, element()),
				&Item{ID: inner, parentID: &outer, Content: element()},
				&Item{ID: sibling, parentID: &inner, Content: element()},
			), "load"))
			r.owed = []OwedPart{{ID: "A", Deletes: map[ClientID][]ClockRange{10: {{0, 1}}}}}

			require.NoError(t, r.page(updateDeleting(map[ClientID][]DeleteRange{10: {{Len: 1}}}, c.item)))

			assert.Empty(t, r.owed)
			if c.item.ID == waiting {
				require.Equal(t, 1, r.PendingStats().Guarded)
				require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(rootItem(ID{Client: 30}, "x", nil, element())), "load"))
			}
			stored := r.store.Find(c.item.ID)
			require.NotNil(t, stored)
			assert.True(t, isGCStruct(stored))
			assert.Zero(t, r.PendingStats().Guarded)
		})
	}
}

// What is left of a frame goes under the root that the document has by then, so a
// caller that opens the root reads it, and so does one that loads the state.
func TestUnit_StagedReplay_ARootThatTheFrameNamedFirst(t *testing.T) {
	x, u := ID{Client: 30}, ID{Client: 30, Clock: 1}
	// The struct of the new root waits with x for M, so N1 goes before it.
	frame := resend(nil, follows(x, stagedM, "x"), rootItem(u, "u", nil, NewContentString("rstu")))
	for _, c := range []struct {
		name string
		room func(*testing.T) *stagedRoom
		// between runs once, after the first commit of the frame.
		between func(*testing.T, *stagedRoom)
	}{
		{"the frame is taken back for a retry", func(t *testing.T) *stagedRoom {
			r := stalledRoom(t)
			r.land = nil
			r.SetGuardedRetry(func(any, uint64) bool { return true })
			return r
		}, nil},
		{"a caller opens the root between two commits", func(t *testing.T) *stagedRoom {
			r := newStagedRoom(1)
			require.NoError(t, r.page(waitingM()))
			return r
		}, func(_ *testing.T, r *stagedRoom) { r.GetText("u") }},
		{"half of the struct begins to wait between two commits", func(t *testing.T) *stagedRoom {
			r := newStagedRoom(2)
			require.NoError(t, r.page(waitingM()))
			return r
		}, func(t *testing.T, r *stagedRoom) {
			r.GetText("u")
			require.NoError(t, r.page(craftedUpdate(follows(ID{Client: 30, Clock: 3}, ID{Client: 30, Clock: 2}, "tu"))))
			require.Equal(t, 2, r.PendingStats().Guarded)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := c.room(t)
			var between []string
			r.OnUpdate(func([]byte, any) {
				if c.between != nil && between == nil {
					between = append(between, r.text())
					c.between(t, r)
				}
			})

			require.NoError(t, r.page(frame))

			if c.between != nil {
				require.Equal(t, []string{"n"}, between)
			}
			assert.Equal(t, "nmx", r.text())
			assert.Equal(t, "rstu", r.GetText("u").ToString())
			require.NoError(t, r.page(craftedUpdate(follows(ID{Client: 40}, ID{Client: 30, Clock: 4}, "v"))))
			assert.Equal(t, "rstuv", r.GetText("u").ToString())
			loaded := New()
			require.NoError(t, ApplyUpdateV1(loaded, EncodeStateAsUpdateV1(r.Doc, nil), "load"))
			assert.Equal(t, "rstuv", loaded.GetText("u").ToString())
			assert.Zero(t, r.PendingStats().Guarded)
		})
	}
}

// A retried frame is charged for the root that it names, as one that goes in at
// once is.
func TestUnit_Doc_SetGuardedRetry_ChargesTheNameOfANewRoot(t *testing.T) {
	root := strings.Repeat("u", 100)
	frame := resend(nil, rootItem(ID{Client: 30}, root, nil, NewContentString("r")))
	for _, retry := range []bool{false, true} {
		r := stalledRoom(t)
		r.land = nil
		r.SetMaxPendingItems(2)
		r.SetGuardedRetry(func(any, uint64) bool { return retry })
		charged := 0
		r.SetApplyReport(func(origin any, report ApplyReport) {
			if origin == "page" {
				charged = report.Bytes
			}
		})

		require.NoError(t, r.page(frame))

		assert.Equal(t, len(root)+1, charged, "retry=%t", retry)
	}
}

// A character that starts in a waiting message and ends past it has no message
// of its own, and half of it would be U+FFFD for good.
func TestUnit_StagedReplay_RefusesACharacterOnAMessagesBoundary(t *testing.T) {
	r := newStagedRoom(4)
	require.NoError(t, r.page(waitingM()))
	r.taken()

	err := r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")), follows(stagedM, stagedN1, "\U0001F600")))

	require.ErrorIs(t, err, ErrInvalidUpdate)
	assert.Empty(t, r.taken())
	assert.Empty(t, r.text())
	assert.Equal(t, 1, r.PendingStats().Guarded)
}

// A resend of everything repeats old deletions with new ones. Each goes with the
// message that brought it first.
func TestUnit_StagedReplay_ADeletionGoesWithTheMessageThatBroughtItFirst(t *testing.T) {
	x, xy := map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 1}}}, map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 2}}}
	r := owingRoom(t, resend(x, follows(stagedN2, stagedM, "xy")))
	assert.Equal(t, " 10:1+2 deletes 10:1+1", owedAs(r.owed[0]))
	r.name = "a new edit"

	require.NoError(t, r.page(resend(xy, follows(stagedN2, stagedM, "xy"))))

	assert.Equal(t, []string{
		`check N#0 "nmy" left=0+0`, `note N#0 "nmy" owes`,
		`check <nil>#1 "nm" left=0+0`, `note <nil>#1 "nm" owes`,
	}, r.taken())
	assert.Empty(t, r.owed)
}

// While N2 still waits for M, a new edit goes in without it. The frame repeats
// N2's deletion too, and that is no part of the new edit, whose own "z" waits for
// N2 and is owed apart from it.
func TestUnit_StagedReplay_ANewEditPassesAnOwedMessageThatIsStuck(t *testing.T) {
	x := map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 1}}}
	n2 := follows(stagedN2, stagedM, "xy")
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	r.land = func(any) error { return errCheckRefused }
	requirePartial(t, r.page(resend(x, n2)))
	r.name = "a new edit"
	r.taken()

	partial := requirePartial(t, r.page(resend(x, follows(stagedN2, stagedM, "xyz"), rootItem(ID{Client: 30}, "t", nil, NewContentString("q")))))

	assert.Equal(t, []string{`check <nil>#0 "nq" left=1+0`, `note <nil>#0 "nq" owes 10:3+1`}, r.taken())
	assert.Equal(t, map[ClientID][]ClockRange{10: {{1, 3}}}, partial.Rest)
	assert.Equal(t, map[ClientID][]ClockRange{10: {{1, 1}}}, partial.Deletes)
	require.Len(t, r.owed, 2)
	assert.Equal(t, " 10:1+2 deletes 10:1+1", owedAs(r.owed[0]))
	assert.Equal(t, " 10:3+1", owedAs(r.owed[1]))
	assert.Zero(t, r.PendingStats().DeleteRanges)
}

// A deletion of M that waits for M is its own sender's. The frame that repeats
// it neither owes it nor makes it: the landing's drain does.
func TestUnit_StagedReplay_AQueuedDeletionStaysWithItsOwner(t *testing.T) {
	ofM := map[ClientID][]DeleteRange{20: {{Len: 1}}}
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	require.NoError(t, r.page(deleteSetUpdate(ofM)))
	r.taken()

	require.NoError(t, r.page(resend(ofM, follows(stagedN2, stagedM, "xy"))))

	assert.Equal(t, []string{
		`check <nil>#0 "n" left=1+0`, `note <nil>#0 "n" owes 10:1+2`,
		`check landing rest "nm" frame=false`,
		`check <nil>#1 "nxy" left=0+0`, `note <nil>#1 "nxy" owes`,
	}, r.taken())
	assert.Zero(t, r.PendingStats().DeleteRanges)
}

// Part A commits a deletion that waits, which no drain of this apply takes up
// again, and the frame's own message follows it.
func TestUnit_ApplyUpdateV1With_StagedReplayEndsWithoutAPendingRetry(t *testing.T) {
	r := newStagedRoom(1)
	r.owed = []OwedPart{{ID: "A", Deletes: map[ClientID][]ClockRange{40: {{0, 1}}}}}

	require.NoError(t, ApplyUpdateV1With(r.Doc, updateDeleting(map[ClientID][]DeleteRange{40: {{Len: 1}}},
		rootItem(stagedN1, "t", nil, NewContentString("n"))), "page", WithoutPendingRetry()))

	assert.Equal(t, []string{`note A#0 "" owes`, `check <nil>#1 "n" left=0+0`, `note <nil>#1 "n" owes`}, r.taken())
	assert.Empty(t, r.owed)
	assert.Equal(t, 1, r.PendingStats().DeleteRanges)
}

// What the document came to hold by another way is owed no longer, and the
// caller is told by a commit that changes nothing.
func TestUnit_StagedReplay_TellsOfWhatArrivedAnotherWay(t *testing.T) {
	r := owingRoom(t, fullResend())
	require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(follows(stagedN2, stagedM, "xy")), "load"))
	r.taken()
	r.name = "a new edit"
	log := r.OpenUpdateLog()
	defer log.Close()

	require.NoError(t, r.page(craftedUpdate(follows(ID{Client: 30}, ID{Client: 10, Clock: 2}, "q"))))

	assert.Equal(t, []string{
		`check <nil>#0 "nmxyq" left=0+0`, `note <nil>#0 "nmxyq" owes`,
		`note N#1 "nmxyq" owes`,
	}, r.taken())
	assert.Empty(t, r.owed)
	_, rows := log.Drain()
	require.Len(t, rows, 2)
	assert.Equal(t, craftedUpdate(), rows[1].Update)
	assert.Nil(t, rows[1].Guarded)
}

// A client that types on after a message that waits sends both as one struct. The
// new clocks join the slot of that message, behind the bytes that arrived first.
func TestUnit_StagedReplay_ANewEndJoinsTheStructThatWaits(t *testing.T) {
	base, at := ID{Client: 7}, ID{Client: 7, Clock: 1}
	n := rootItem(base, "t", nil, NewContentString("n"))
	waiting := craftedUpdate(follows(at, base, "ab"))
	for _, c := range []struct {
		name string
		// limit is what the queue may hold. The cap counts the new end of a frame
		// that all waits before it can join.
		limit int
		again *Item
		// bytes is what the frame is charged, which leaves out what waited.
		bytes int
		trace []string
	}{
		{"the message and more", 2, follows(at, base, "ABcd"), 2, []string{`note <nil>#0 "" owes guards 7:3+2`}},
		{"with what it waits for", 1, rootItem(base, "t", nil, NewContentString("nABcd")), 3, []string{
			`check <nil>#0 "n" left=0+0`, `note <nil>#0 "n" owes guards 7:3+2`,
			`check landing rest "nabcd" frame=false`,
		}},
	} {
		for _, f := range applyFormats {
			t.Run(c.name+" "+f.name, func(t *testing.T) {
				r := newStagedRoom(c.limit)
				log := r.OpenUpdateLog()
				defer log.Close()
				var charged []int
				r.SetApplyReport(func(origin any, report ApplyReport) {
					if origin == "page" {
						charged = append(charged, report.Bytes)
					}
				})
				require.NoError(t, r.pageIn(t, f.v2, waiting))
				r.taken()

				require.NoError(t, r.pageIn(t, f.v2, craftedUpdate(c.again)))

				assert.Equal(t, c.trace, r.taken())
				assert.Equal(t, 1, r.guarded)
				assert.Equal(t, []int{2, c.bytes}, charged)
				_, rows := log.Drain()
				restored := newStagedRoom(1)
				for _, row := range rows[:2] {
					require.NoError(t, restored.ApplyGuardedUpdateV1(row.Guarded))
				}
				require.NoError(t, ApplyUpdateV1(restored.Doc, craftedUpdate(n), "load"))
				assert.Equal(t, "nabcd", restored.text())
			})
		}
	}
}

// However often a client types on after a message that waits, it takes no room from
// what else waits. In a full queue its longer struct is refused as any other is,
// and goes in once the message has landed.
func TestUnit_StagedReplay_ANewEndTakesNoRoomFromWhatElseWaits(t *testing.T) {
	base, at, absent := ID{Client: 7}, ID{Client: 7, Clock: 1}, ID{Client: 9}
	for _, f := range applyFormats {
		t.Run(f.name, func(t *testing.T) {
			r := newStagedRoom(2)
			page := func(item *Item) error { return r.pageIn(t, f.v2, craftedUpdate(item)) }
			for _, typed := range []string{"ab", "ABcd", "ABCDef"} {
				require.NoError(t, page(follows(at, base, typed)))
				assert.Equal(t, 1, r.PendingStats().Guarded)
			}
			require.NoError(t, page(follows(ID{Client: 8}, absent, "o")))
			require.Equal(t, 2, r.PendingStats().Guarded)
			r.taken()

			require.ErrorIs(t, page(follows(ID{Client: 6}, absent, "p")), ErrPendingCap)
			require.ErrorIs(t, page(follows(at, base, "ABCDEFgh")), ErrPendingCap)

			assert.Empty(t, r.taken())
			assert.Empty(t, r.owed)
			assert.Equal(t, 2, r.PendingStats().Guarded)

			require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(rootItem(base, "t", nil, NewContentString("n"))), "load"))
			assert.Equal(t, "nabcdef", r.text())
			require.NoError(t, page(rootItem(base, "t", nil, NewContentString("NABCDEFgh"))))
			assert.Equal(t, "nabcdefgh", r.text())
			assert.Equal(t, 1, r.PendingStats().Guarded)
		})
	}
}

// A relay gets what each commit left although the frame did not go in whole, and
// a peer that holds all of a frame needs none of it.
func TestUnit_ApplyUpdateV1Held_RelaysThePartsOfAStagedReplay(t *testing.T) {
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	r.land = func(any) error { return errCheckRefused }

	landed, held, err := ApplyUpdateV1Held(r.Doc, fullResend(), "page")

	requirePartial(t, err)
	assert.False(t, held)
	peer := New()
	require.NoError(t, ApplyUpdateV1(peer, landed, nil))
	assert.Equal(t, "n", peer.GetText("t").ToString())

	r.land = nil
	require.NoError(t, ApplyUpdateV1(r.Doc, waitingM(), "load"))
	landed, held, err = ApplyUpdateV1Held(r.Doc, fullResend(), "page")
	require.NoError(t, err)
	assert.False(t, held)
	assert.Nil(t, landed)

	landed, held, err = ApplyUpdateV1Held(r.Doc, fullResend(), "page")
	require.NoError(t, err)
	assert.True(t, held)
	assert.Nil(t, landed)
}

// The budget and the allowed roots are the frame's, so no part of a frame that
// passes them goes in.
func TestUnit_StagedReplay_AFrameOverItsBudgetGoesNoPartOfTheWay(t *testing.T) {
	for _, c := range []struct {
		name   string
		limit  func(*Doc)
		frame  []byte
		refuse error
	}{
		{"structs", func(d *Doc) {
			d.SetApplyBudget(func(any) ApplyBudget { return ApplyBudget{Decoded: -1, Structs: 1, Bytes: -1, Split: -1} })
		}, fullResend(), ErrApplyBudget},
		{"roots", func(d *Doc) {
			d.SetAllowedRoots(func(any) []string { return []string{"t"} })
		}, resend(nil, follows(stagedN2, stagedM, "xy"), rootItem(ID{Client: 10, Clock: 3}, "x", nil, NewContentString("z"))), ErrRootNotAllowed},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newStagedRoom(1)
			require.NoError(t, r.page(waitingM()))
			r.taken()
			c.limit(r.Doc)

			require.ErrorIs(t, r.page(c.frame), c.refuse)

			assert.Empty(t, r.taken())
			assert.Empty(t, r.text())
			assert.Equal(t, 1, r.PendingStats().Guarded)
		})
	}
}

// A frame that goes in parts is decoded once, also where it is taken back for a
// retry of the queue.
func TestUnit_StagedReplay_DecodesAFrameOnce(t *testing.T) {
	var reports []ApplyReport
	record := func(r *stagedRoom) {
		reports = nil
		r.SetApplyReport(func(origin any, report ApplyReport) {
			if origin == "page" {
				reports = append(reports, report)
			}
		})
	}
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	record(r)
	require.NoError(t, r.page(fullResend()))
	require.Len(t, reports, 2)
	assert.Positive(t, reports[0].Decoded)
	assert.Zero(t, reports[1].Decoded)
	assert.Equal(t, []int{1, 2}, []int{reports[0].Bytes, reports[1].Bytes})

	r = stalledRoom(t)
	r.land = nil
	r.SetGuardedRetry(func(any, uint64) bool { return true })
	record(r)
	require.NoError(t, r.page(fullResend()))
	require.Len(t, reports, 1)
	assert.Positive(t, reports[0].Decoded)
}

// The parts of a frame share what it is allowed. A part that passes it stays with
// the sender, and what went before it stands.
func TestUnit_StagedReplay_PartsShareTheFramesAllowance(t *testing.T) {
	text := rootItem(stagedN1, "t", nil, NewContentString("abcdefgh"))
	for _, c := range []struct {
		name        string
		allow       func(d *Doc, n int)
		owed        OwedPart
		frame       []byte
		needs       int
		all, part   string
		rest, still map[ClientID][]ClockRange
		refuse      error
	}{
		{"splits", func(d *Doc, n int) {
			d.SetApplyBudget(func(any) ApplyBudget { return ApplyBudget{Decoded: -1, Structs: -1, Bytes: -1, Split: n} })
		}, OwedPart{ID: "A", Deletes: map[ClientID][]ClockRange{10: {{1, 1}}}},
			updateDeleting(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 1}, {Clock: 4, Len: 1}}}, text),
			4, "acdfgh", "acdefgh", map[ClientID][]ClockRange{}, map[ClientID][]ClockRange{10: {{4, 1}}}, ErrApplyBudget},
		{"scans", func(d *Doc, n int) {
			d.SetIntegrateScanBudget(func(any) int { return n })
		}, OwedPart{ID: "A", Ranges: map[ClientID][]ClockRange{30: {{0, 1}}}},
			craftedUpdate(rootItem(ID{Client: 30}, "t", nil, NewContentString("x")), rootItem(ID{Client: 40}, "t", nil, NewContentString("y"))),
			3, "abcdefghxy", "abcdefghx", map[ClientID][]ClockRange{40: {{0, 1}}}, map[ClientID][]ClockRange{}, ErrIntegrateScanBudget},
	} {
		t.Run(c.name, func(t *testing.T) {
			room := func(allowed int) *stagedRoom {
				r := newStagedRoom(1)
				require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(text), "load"))
				r.owed = []OwedPart{c.owed}
				c.allow(r.Doc, allowed)
				return r
			}

			r := room(c.needs)
			require.NoError(t, r.page(c.frame))
			assert.Equal(t, c.all, r.text())

			r = room(c.needs - 1)
			partial := requirePartial(t, r.page(c.frame))
			require.ErrorIs(t, partial.Err, c.refuse)
			assert.Equal(t, c.rest, partial.Rest)
			assert.Equal(t, c.still, partial.Deletes)
			assert.Equal(t, c.part, r.text())
			assert.Empty(t, r.owed)
		})
	}
}

// stalledRoom is a room for one waiting struct that has N1, and in which M waits
// all the same: the check does not let it land.
func stalledRoom(t *testing.T) *stagedRoom {
	t.Helper()
	r := newStagedRoom(1)
	require.NoError(t, r.page(waitingM()))
	r.land = func(any) error { return errCheckRefused }
	require.NoError(t, r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")))))
	require.Equal(t, 1, r.PendingStats().Guarded)
	r.taken()
	return r
}

// landings is how many checks of a landing trace has.
func landings(trace []string) int {
	n := 0
	for _, line := range trace {
		if strings.HasPrefix(line, "check landing") {
			n++
		}
	}
	return n
}

// N1 is in, so no part of the frame can go before M. M is offered once more, with
// the bytes that arrived first and its own check, and then the frame goes in.
func TestUnit_Doc_SetGuardedRetry_LandsTheWaitingMessageBeforeTheFrame(t *testing.T) {
	r := stalledRoom(t)
	r.land = nil
	var asked []any
	r.SetGuardedRetry(func(origin any, progress uint64) bool {
		asked = append(asked, origin, progress)
		return true
	})

	require.NoError(t, r.page(fullResend()))

	assert.Equal(t, []any{"page", uint64(0)}, asked)
	assert.Equal(t, []string{
		`check landing rest "nm" frame=false`,
		`check <nil>#0 "nmxy" left=0+0`, `note <nil>#0 "nmxy" owes`,
	}, r.taken())
	assert.Equal(t, "nmxy", r.text())
	assert.Empty(t, r.owed)
	assert.Equal(t, 1, r.guarded)
	assert.Zero(t, r.PendingStats().Guarded)
}

// Where M does not land, nothing of the frame has gone and M still waits, so a
// later connection can bring both in.
func TestUnit_Doc_SetGuardedRetry_ALandingThatDoesNotStandChangesNothing(t *testing.T) {
	errPanic := errors.New("the landing's check panics")
	for _, c := range []struct {
		name     string
		land     func(any) error
		panicked any
	}{
		{"fails", func(any) error { return errCheckRefused }, nil},
		{"held", func(any) error {
			return &HeldMessagesError{Messages: []GuardedMessage{messageOf("M", 20, ClockRange{0, 1})}}
		}, nil},
		{"panics", func(any) error { panic(errPanic) }, errPanic},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := stalledRoom(t)
			r.land = c.land
			asked := 0
			r.SetGuardedRetry(func(any, uint64) bool {
				asked++
				return true
			})

			if c.panicked != nil {
				assert.PanicsWithValue(t, c.panicked, func() { _ = r.page(fullResend()) })
			} else {
				require.ErrorIs(t, r.page(fullResend()), ErrPendingCap)
			}

			assert.Equal(t, 1, asked)
			assert.Positive(t, landings(r.taken()))
			assert.Equal(t, "n", r.text())
			assert.Empty(t, r.owed)
			assert.Equal(t, 1, r.PendingStats().Guarded)

			r.land = nil
			require.NoError(t, r.page(fullResend()))
			assert.Equal(t, "nmxy", r.text())
		})
	}
}

// A refusal for good is no hold. M's clocks are gone, and the call does not judge
// the frame's copy of them as the frame's own.
func TestUnit_Doc_SetGuardedRetry_ARefusedMessageIsNotTheFrames(t *testing.T) {
	r := stalledRoom(t)
	r.land = func(any) error { return &RefusedItemsError{Items: []ID{stagedM}, Cause: errCheckRefused} }
	r.SetGuardedRetry(func(any, uint64) bool { return true })

	partial := requirePartial(t, r.page(fullResend()))

	assert.Equal(t, map[ClientID][]ClockRange{20: {{0, 1}}}, partial.Rest)
	assert.Equal(t, "n", r.text())
	assert.Equal(t, 1, r.PendingStats().Guarded, "N2 has the room that M had")
}

// A caller that waits for progress offers M once however often the frame comes
// again. A change of the text is no progress. A struct that leaves the queue is.
func TestUnit_Doc_SetGuardedRetry_ProgressIsWhatLeavesTheQueue(t *testing.T) {
	other := ID{Client: 40}
	r := newStagedRoom(2)
	require.NoError(t, r.page(craftedUpdate(follows(stagedM, stagedN1, "m"), follows(other, ID{Client: 50}, "k"))))
	r.land = func(any) error { return errCheckRefused }
	require.NoError(t, r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")))))
	last, tried := uint64(0), false
	r.SetGuardedRetry(func(_ any, progress uint64) bool {
		again := !tried || progress != last
		last, tried = progress, true
		return again
	})
	offered := func() int {
		r.taken()
		require.ErrorIs(t, r.page(fullResend()), ErrPendingCap)
		return landings(r.taken())
	}

	assert.Equal(t, 1, offered())
	assert.Zero(t, offered())

	require.NoError(t, r.page(craftedUpdate(rootItem(ID{Client: 30}, "t", nil, NewContentString("q")))))
	assert.Zero(t, offered())

	require.NoError(t, ApplyUpdateV1(r.Doc, craftedUpdate(rootItem(other, "t", nil, NewContentString("k"))), "load"))
	r.SetMaxPendingItems(1)
	assert.Equal(t, 1, offered())
	assert.Zero(t, offered())
}

// The room that the rest of the frame has makes no difference. A message that still
// lacks something is not stalled, and an offer cannot land it.
func TestUnit_Doc_SetGuardedRetry_IsAskedForAFrameThatRepeatsAStalledMessage(t *testing.T) {
	lacking := craftedUpdate(follows(ID{Client: 40}, ID{Client: 50}, "k"))
	for _, c := range []struct {
		name   string
		set    func(*stagedRoom)
		origin any
		frame  []byte
		err    error
		text   string
		asked  int
	}{
		{"no retry", func(r *stagedRoom) { r.SetGuardedRetry(nil) }, "page", fullResend(), ErrPendingCap, "n", 0},
		{"no staged replay", func(r *stagedRoom) { r.SetStagedReplay(nil) }, "page", fullResend(), nil, "nMxy", 0},
		{"an origin that is not judged", func(*stagedRoom) {}, "load", fullResend(), nil, "nMxy", 0},
		{"no room", func(*stagedRoom) {}, "page", fullResend(), ErrPendingCap, "n", 1},
		{"room", func(r *stagedRoom) { r.SetMaxPendingItems(2) }, "page", fullResend(), nil, "n", 1},
		{"all of it waits in a full queue", func(r *stagedRoom) {
			r.SetMaxPendingItems(2)
			require.NoError(t, r.page(fullResend()))
			require.Equal(t, 2, r.PendingStats().Guarded)
		}, "page", fullResend(), nil, "n", 1},
		{"it repeats nothing", func(*stagedRoom) {}, "page", craftedUpdate(follows(ID{Client: 30}, stagedN1, "q")), nil, "nq", 0},
		{"it repeats a message that lacks something", func(r *stagedRoom) {
			r.SetMaxPendingItems(3)
			require.NoError(t, r.page(lacking))
			require.Equal(t, 2, r.PendingStats().Guarded)
		}, "page", lacking, nil, "n", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := stalledRoom(t)
			asked := 0
			r.SetGuardedRetry(func(any, uint64) bool {
				asked++
				return true
			})
			c.set(r)
			r.taken()
			asked = 0

			require.ErrorIs(t, ApplyUpdateV1(r.Doc, c.frame, c.origin), c.err)

			assert.Equal(t, c.asked, asked)
			assert.Equal(t, c.asked, landings(r.taken()))
			assert.Equal(t, c.text, r.text())
		})
	}
}

// One offer lands all that the frame repeats, and the apply reports the frame as in.
func TestUnit_Doc_SetGuardedRetry_LandsWhatTheFrameRepeatsWhereItHasRoom(t *testing.T) {
	for _, c := range []struct {
		name  string
		waits bool
	}{{"the rest is new", false}, {"the rest waits too", true}} {
		t.Run(c.name, func(t *testing.T) {
			r := stalledRoom(t)
			r.SetMaxPendingItems(2)
			if c.waits {
				require.NoError(t, r.page(fullResend()))
				require.Equal(t, 2, r.PendingStats().Guarded)
				r.taken()
			}
			r.land = nil
			asked := 0
			r.SetGuardedRetry(func(any, uint64) bool {
				asked++
				return true
			})

			require.NoError(t, r.page(fullResend()))

			assert.Equal(t, 1, asked)
			assert.Equal(t, 1, landings(r.taken()))
			assert.Equal(t, "nmxy", r.text())
			assert.Zero(t, r.PendingStats().Guarded)
		})
	}
}

// The offer is of the whole queue, as a restore's is. What still lacks something
// goes on waiting.
func TestUnit_Doc_SetGuardedRetry_OffersEveryMessageThatIsReady(t *testing.T) {
	r := newStagedRoom(3)
	require.NoError(t, r.page(waitingM()))
	require.NoError(t, r.page(craftedUpdate(follows(ID{Client: 30}, stagedN1, "k"))))
	require.NoError(t, r.page(craftedUpdate(follows(ID{Client: 40}, ID{Client: 50}, "l"))))
	r.land = func(any) error { return errCheckRefused }
	require.NoError(t, r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")))))
	require.Equal(t, 3, r.PendingStats().Guarded)
	r.taken()
	r.land = nil
	r.SetGuardedRetry(func(any, uint64) bool { return true })

	require.NoError(t, r.page(waitingM()))

	assert.Equal(t, "nmk", r.text())
	assert.Equal(t, 1, landings(r.taken()))
	assert.Equal(t, 1, r.PendingStats().Guarded)
}

// The frame has room for its "xy" to wait, and its "q" waits for nothing. Neither
// goes in, and the frame is not checked.
func TestUnit_Doc_SetGuardedRetry_APanicOfTheLandingKeepsAllOfTheFrameOut(t *testing.T) {
	errPanic := errors.New("the landing's check panics")
	r := stalledRoom(t)
	r.SetMaxPendingItems(2)
	r.land = func(any) error { panic(errPanic) }
	r.SetGuardedRetry(func(any, uint64) bool { return true })
	frame := resend(nil, follows(stagedN2, stagedM, "xy"), follows(ID{Client: 30}, stagedN1, "q"))

	assert.PanicsWithValue(t, errPanic, func() { _ = r.page(frame) })

	assert.Equal(t, []string{`check landing rest "nm" frame=false`}, r.taken())
	assert.Equal(t, "n", r.text())
	assert.Equal(t, 1, r.PendingStats().Guarded)
}

// A callback that panics refuses its frame, and leaves the document as it was and
// in use.
func TestUnit_StagedReplay_ACallbackThatPanicsRefusesTheFrame(t *testing.T) {
	for _, c := range []struct {
		name string
		set  func(*stagedRoom)
	}{
		{"owed", func(r *stagedRoom) { r.SetStagedReplay(func(any) []OwedPart { panic("the record is gone") }) }},
		{"retry", func(r *stagedRoom) { r.SetGuardedRetry(func(any, uint64) bool { panic("the record is gone") }) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := stalledRoom(t)
			r.land = nil
			c.set(r)

			err := r.page(fullResend())

			require.ErrorIs(t, err, ErrInvalidUpdate)
			require.NotErrorIs(t, err, ErrPendingCap)
			assert.Empty(t, r.taken())
			assert.Equal(t, "n", r.text())
			assert.Equal(t, 1, r.PendingStats().Guarded)

			r.SetStagedReplay(func(any) []OwedPart { return nil })
			r.SetGuardedRetry(func(any, uint64) bool { return true })
			require.NoError(t, r.page(fullResend()))
			assert.Equal(t, "nmxy", r.text())
		})
	}
}

func TestUnit_ApplyView_AFramesPartEndsWithItsCallback(t *testing.T) {
	r := newStagedRoom(1)
	var kept *ApplyView
	r.SetCommitNote(func(_ *Transaction, v *ApplyView) any {
		kept = v
		return nil
	})
	require.NoError(t, r.page(craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")))))

	assert.Panics(t, func() { kept.FramePart() })
	assert.Panics(t, func() { kept.FrameRest() })
	r.View(func(v *ApplyView) {
		_, ok := v.FramePart()
		assert.False(t, ok)
	})
}

func TestUnit_PartialApplyError_SaysWhyTheRestIsNotKept(t *testing.T) {
	require.ErrorContains(t, &PartialApplyError{Err: errCheckRefused}, errCheckRefused.Error())
	require.ErrorContains(t, &PartialApplyError{Err: errCheckRefused, Panic: "boom"}, "boom")
}
