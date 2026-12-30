package crdt

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// follows is a string struct that waits for the struct at origin.
func follows(id, origin ID, value string) *Item {
	return &Item{ID: id, Origin: &origin, Content: NewContentString(value)}
}

// landingSupply brings {5 0}, the "P" of text "t" that these guarded structs
// wait for.
func landingSupply(more ...*Item) []byte {
	return craftedUpdate(append([]*Item{rootItem(ID{Client: 5}, "t", nil, NewContentString("P"))}, more...)...)
}

func messageOf(id any, client ClientID, ranges ...ClockRange) GuardedMessage {
	return GuardedMessage{ID: id, Ranges: map[ClientID][]ClockRange{client: ranges}}
}

// landingOf is the message a landing is of, "rest" for one of everything that
// is ready.
func landingOf(origin any) any {
	if message := origin.(*GuardedLanding).Message; message != nil {
		return message.ID
	}
	return "rest"
}

// refusalAs is a refusal as these tests compare it.
func refusalAs(ids []ID, cause error) string {
	ids = slices.SortedFunc(slices.Values(ids), func(a, b ID) int {
		return cmp.Or(cmp.Compare(a.Client, b.Client), cmp.Compare(a.Clock, b.Clock))
	})
	names := make([]string, 0, len(ids))
	for _, id := range ids {
		names = append(names, fmt.Sprintf("%d:%d", id.Client, id.Clock))
	}
	var refused *RefusedItemsError
	if errors.As(cause, &refused) {
		cause = refused.Cause
	}
	return fmt.Sprintf("%s: %v", strings.Join(names, ","), cause)
}

// traceLandings records each landing's check with what it was shown, each
// landing's commit with the text it left, and each refusal. judge answers the
// checks.
func traceLandings(d *Doc, judge func(landing any) error) *[]string {
	trace := []string{}
	d.SetApplyCheck(func(origin any, v *ApplyView) error {
		if _, landing := origin.(*GuardedLanding); !landing {
			return nil
		}
		shown := []string{}
		v.EachInserted(func(item InsertedItem) bool {
			as := fmt.Sprintf("%d:%d type", item.ID.Client, item.ID.Clock)
			if text, ok := item.Content.(*ContentString); ok {
				as = fmt.Sprintf("%d:%d %s", item.ID.Client, item.ID.Clock, text.Str)
			}
			shown = append(shown, as)
			return true
		})
		slices.Sort(shown)
		trace = append(trace, fmt.Sprintf("check %v %s", landingOf(origin), strings.Join(shown, ",")))
		return judge(landingOf(origin))
	})
	d.OnGuardedCommit(func(_ []byte, origin any) {
		trace = append(trace, fmt.Sprintf("commit %v %s", landingOf(origin), d.GetText("t").ToString()))
	})
	d.OnGuardedRefused(func(ids []ID, cause error) {
		trace = append(trace, "refused "+refusalAs(ids, cause))
	})
	return &trace
}

// askFor answers the first landing of everything that is ready by asking for
// messages, and every other landing with what answers holds for it.
func askFor(answers map[any]error, messages ...GuardedMessage) func(any) error {
	asked := false
	return func(landing any) error {
		if landing == "rest" && !asked {
			asked = true
			return &HeldMessagesError{Messages: messages}
		}
		return answers[landing]
	}
}

// abc is three structs of three clients, each waiting for the supply alone.
func abc() []byte {
	p := ID{Client: 5}
	return craftedUpdate(follows(ID{Client: 10}, p, "a"), follows(ID{Client: 20}, p, "b"), follows(ID{Client: 30}, p, "c"))
}

var (
	messageA = messageOf("A", 10, ClockRange{0, 1})
	messageB = messageOf("B", 20, ClockRange{0, 1})
	messageC = messageOf("C", 30, ClockRange{0, 1})
)

func TestUnit_HeldMessagesError_EachMessageLandsInACommitOfItsOwn(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, abc(), "page")
	trace := traceLandings(d, askFor(nil, messageB, messageA, messageC))
	log := d.OpenUpdateLog()
	defer log.Close()
	replica := New(WithClientID(8))
	d.OnUpdate(func(update []byte, _ any) { judgedApply(t, replica, update, nil) })

	judgedApply(t, d, landingSupply(), "load")

	assert.Equal(t, []string{
		"check rest 10:0 a,20:0 b,30:0 c",
		"check B 20:0 b", "commit B Pb",
		"check A 10:0 a", "commit A Pab",
		"check C 30:0 c", "commit C Pabc",
	}, *trace)
	assert.Equal(t, "Pabc", replica.GetText("t").ToString())
	assert.Zero(t, d.PendingStats().Guarded)
	_, rows := log.Drain()
	assert.Len(t, rows, 4)
}

// A held message is offered again after each other message lands, and is
// still guarded, not refused, once it is the only one left. An empty guarded
// update asks for one more pass.
func TestUnit_HeldMessagesError_AHeldMessageIsRetriedAndStaysGuarded(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, abc(), "page")
	hold := true
	trace := traceLandings(d, func(landing any) error {
		switch {
		case landing == "rest":
			return &HeldMessagesError{Messages: []GuardedMessage{messageA, messageB, messageC}}
		case landing == "B" && hold:
			return &HeldMessagesError{}
		}
		return nil
	})
	judgedApply(t, d, landingSupply(), "load")
	assert.Equal(t, []string{
		"check rest 10:0 a,20:0 b,30:0 c",
		"check A 10:0 a", "commit A Pa",
		"check B 20:0 b", "check C 30:0 c", "commit C Pac",
		"check B 20:0 b",
	}, *trace)
	require.Equal(t, 1, d.PendingStats().Guarded)

	*trace = nil
	d.Transact(func(txn *Transaction) { txn.GetMap("other").Set(txn, "k", 1) })
	require.Empty(t, *trace, "an unrelated commit does not retry it")
	hold = false
	require.NoError(t, d.ApplyGuardedUpdateV1([]byte{0, 0}))
	assert.Equal(t, []string{"check rest 20:0 b", "check B 20:0 b", "commit B Pabc"}, *trace)
	assert.Zero(t, d.PendingStats().Guarded)
}

// A pass that only holds commits nothing: no observer, commit note or log row
// tells of it, and it ends.
func TestUnit_HeldMessagesError_HoldingEverythingCommitsNothing(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, abc(), "page")
	held := &HeldMessagesError{}
	trace := traceLandings(d, askFor(map[any]error{"A": held, "B": held, "C": held}, messageA, messageB, messageC))
	log := d.OpenUpdateLog()
	defer log.Close()
	var updates, transactions []any
	d.OnUpdate(func(_ []byte, origin any) { updates = append(updates, origin) })
	d.OnAfterTransaction(func(txn *Transaction) { transactions = append(transactions, txn.Origin) })
	notes := recordCommitFacts(d)

	judgedApply(t, d, landingSupply(), "load")

	assert.Equal(t, []string{"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "check B 20:0 b", "check C 30:0 c"}, *trace)
	assert.Equal(t, []any{"load"}, updates)
	assert.Equal(t, []any{"load"}, transactions)
	assert.Equal(t, []commitFactsRead{{[]string{`5:0 string "P" +1`}, []string{}}}, *notes)
	_, rows := log.Drain()
	assert.Len(t, rows, 1)
	assert.Equal(t, 3, d.PendingStats().Guarded)
	assert.Equal(t, "P", d.GetText("t").ToString())
}

func TestUnit_HeldMessagesError_StructsOfNoMessageLandLastTogether(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, abc(), "page")
	trace := traceLandings(d, askFor(nil, messageB))
	judgedApply(t, d, landingSupply(), "load")
	assert.Equal(t, []string{
		"check rest 10:0 a,20:0 b,30:0 c",
		"check B 20:0 b", "commit B Pb",
		"check rest 10:0 a,30:0 c", "commit rest Pabc",
	}, *trace)
}

// A list that names nothing the landing would land leaves it guarded.
func TestUnit_HeldMessagesError_NamingNothingReadyHoldsTheLanding(t *testing.T) {
	for name, messages := range map[string][]GuardedMessage{
		"no message": nil, "another client": {messageOf("X", 99, ClockRange{0, 5})}, "no clock": {messageOf("X", 10, ClockRange{0, 0})},
	} {
		t.Run(name, func(t *testing.T) {
			d := newJudgedParkingDoc()
			judgedApply(t, d, abc(), "page")
			trace := traceLandings(d, askFor(nil, messages...))
			judgedApply(t, d, landingSupply(), "load")
			assert.Equal(t, []string{"check rest 10:0 a,20:0 b,30:0 c"}, *trace)
			assert.Equal(t, 3, d.PendingStats().Guarded)
		})
	}
}

// Of a message in several structs and clients, the check names one item and
// all are refused. Each refusal is reported once with its own cause, and the
// message neither names lands.
func TestUnit_HeldMessagesError_ARefusalTakesTheWholeMessage(t *testing.T) {
	d := newJudgedParkingDoc()
	p := ID{Client: 5}
	judgedApply(t, d, craftedUpdate(
		follows(ID{Client: 10}, p, "a"), follows(ID{Client: 10, Clock: 1}, ID{Client: 10}, "x"),
		follows(ID{Client: 20}, p, "b"), follows(ID{Client: 30}, p, "c"), follows(ID{Client: 40}, p, "d"),
	), "page")
	a := GuardedMessage{ID: "A", Ranges: map[ClientID][]ClockRange{10: {{0, 2}}, 40: {{0, 1}}}}
	trace := traceLandings(d, askFor(map[any]error{
		"A": &RefusedItemsError{Items: []ID{{Client: 10, Clock: 1}}, Cause: errors.New("one")},
		"B": &RefusedItemsError{Cause: errors.New("two")},
	}, a, messageB, messageC))
	judgedApply(t, d, landingSupply(), "load")
	assert.Equal(t, []string{
		"check rest 10:0 a,10:1 x,20:0 b,30:0 c,40:0 d",
		"check A 10:0 a,10:1 x,40:0 d", "check B 20:0 b", "check C 30:0 c", "commit C Pc",
		"refused 10:0,10:1,40:0: one", "refused 20:0: two",
	}, *trace)
	assert.Zero(t, d.PendingStats().Guarded)
}

// What a refused message contains is refused with it, also where another
// message wrote it. Message B names one clock of the text, whose struct is then
// refused as its two parts.
func TestUnit_HeldMessagesError_ARefusalTakesTheMessagesChildren(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(
		rootItem(ID{Client: 10, Clock: 1}, "x", nil, NewContentType(&NewYXmlElement("p").abstractType)),
		&Item{ID: ID{Client: 20}, parentID: &ID{Client: 10, Clock: 1}, Content: NewContentString("in")},
		follows(ID{Client: 30}, ID{Client: 5}, "c"),
	), "page")
	trace := traceLandings(d, askFor(
		map[any]error{"A": &RefusedItemsError{Cause: errors.New("one")}},
		messageOf("A", 10, ClockRange{1, 1}), messageB, messageC,
	))
	judgedApply(t, d, landingSupply(rootItem(ID{Client: 10}, "t", nil, NewContentString("s"))), "load")
	assert.Equal(t, []string{
		"check rest 10:1 type,20:0 in,30:0 c", "check A 10:1 type", "check C 30:0 c", "commit C Pcs",
		"refused 10:1,20:0,20:1: one",
	}, *trace)
	assert.Zero(t, d.PendingStats().Guarded)
}

// Without messages a check can refuse items for as long as it finds some, and
// what is left still lands in the same commit.
func TestUnit_GuardedLanding_EachRefusalIsReportedWithItsOwnCause(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, abc(), "page")
	refusals := []error{
		&RefusedItemsError{Items: []ID{{Client: 10}}, Cause: errors.New("one")},
		&RefusedItemsError{Items: []ID{{Client: 20}}, Cause: errors.New("two")},
		nil,
	}
	trace := traceLandings(d, func(any) error {
		answer := refusals[0]
		refusals = refusals[1:]
		return answer
	})
	judgedApply(t, d, landingSupply(), "load")
	assert.Equal(t, []string{
		"check rest 10:0 a,20:0 b,30:0 c", "check rest 20:0 b,30:0 c", "check rest 30:0 c", "commit rest Pc",
		"refused 10:0: one", "refused 20:0: two",
	}, *trace)
	assert.Zero(t, d.PendingStats().Guarded)
}

// A check that fails without refusing keeps its message guarded, and the
// others go on.
func TestUnit_HeldMessagesError_AFailedMessageDoesNotStopTheOthers(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, abc(), "page")
	trace := traceLandings(d, askFor(map[any]error{"A": errCheckRefused}, messageA, messageB, messageC))
	judgedApply(t, d, landingSupply(), "load")
	assert.Equal(t, []string{
		"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "check B 20:0 b", "commit B Pb", "check C 30:0 c", "commit C Pbc",
	}, *trace)
	assert.Equal(t, 1, d.PendingStats().Guarded)
}

// A message that waits for a later one lands after it. One that can go only in
// part goes once no whole one can, and its rest is still that message's.
func TestUnit_HeldMessagesError_MessagesLandInTheOrderTheyDependOn(t *testing.T) {
	d := newJudgedParkingDoc()
	p := ID{Client: 5}
	judgedApply(t, d, craftedUpdate(
		follows(ID{Client: 10}, p, "a"), follows(ID{Client: 20}, ID{Client: 10}, "b"),
		follows(ID{Client: 10, Clock: 1}, ID{Client: 20}, "c"), follows(ID{Client: 30}, p, "d"),
	), "page")
	trace := traceLandings(d, askFor(nil, messageOf("A", 10, ClockRange{0, 2}), messageC, messageB))
	judgedApply(t, d, landingSupply(), "load")
	assert.Equal(t, []string{
		"check rest 10:0 a,10:1 c,20:0 b,30:0 d",
		"check C 30:0 d", "commit C Pd",
		"check A 10:0 a", "commit A Pad",
		"check B 20:0 b", "commit B Pabd",
		"check A 10:1 c", "commit A Pabcd",
	}, *trace)
}

// A message holds exactly the clocks it names, also inside a struct and inside
// a character, and the first message listed holds a clock that two name.
func TestUnit_HeldMessagesError_RangesCutAStruct(t *testing.T) {
	for _, tc := range []struct {
		name, text string
		messages   []GuardedMessage
		want       []string
	}{
		{
			"the later part is listed first", "abcd",
			[]GuardedMessage{messageOf("B", 10, ClockRange{2, 2}), messageOf("A", 10, ClockRange{0, 2})},
			[]string{"check rest 10:0 abcd", "check A 10:0 ab", "commit A Pab", "check B 10:2 cd", "commit B Pabcd"},
		},
		{
			"overlapping, unordered and unbounded ranges", "abcd",
			[]GuardedMessage{
				messageOf("A", 10, ClockRange{2, 1}, ClockRange{0, 0}, ClockRange{0, 2}),
				messageOf("B", 10, ClockRange{math.MaxUint64, 9}, ClockRange{1, math.MaxUint64}),
			},
			[]string{"check rest 10:0 abcd", "check A 10:0 abc", "commit A Pabc", "check B 10:3 d", "commit B Pabcd"},
		},
		{
			"inside a character", "a\U00010000b",
			[]GuardedMessage{messageOf("A", 10, ClockRange{0, 2}), messageOf("B", 10, ClockRange{2, 2})},
			[]string{
				"check rest 10:0 a\U00010000b", "check A 10:0 a\uFFFD", "commit A Pa\uFFFD",
				"check B 10:2 \uFFFDb", "commit B Pa\uFFFD\uFFFDb",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newJudgedParkingDoc()
			judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, ID{Client: 5}, tc.text)), "page")
			trace := traceLandings(d, askFor(nil, tc.messages...))
			judgedApply(t, d, landingSupply(), "load")
			assert.Equal(t, tc.want, *trace)
			assert.Zero(t, d.PendingStats().Guarded)
		})
	}
}

// Naming a boundary inside a struct changes it only once a part lands alone:
// messages that were all held land whole when they land together.
func TestUnit_HeldMessagesError_AHeldCutLeavesTheStructWhole(t *testing.T) {
	const text = "a\U00010000b"
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, ID{Client: 5}, text)), "page")
	trace := traceLandings(d, askFor(
		map[any]error{"A": &HeldMessagesError{}},
		messageOf("A", 10, ClockRange{0, 2}), messageOf("B", 10, ClockRange{2, 2}),
	))
	judgedApply(t, d, landingSupply(), "load")
	require.Equal(t, []string{"check rest 10:0 " + text, "check A 10:0 a\uFFFD"}, *trace)
	require.Equal(t, 1, d.PendingStats().Guarded)

	require.NoError(t, d.ApplyGuardedUpdateV1([]byte{0, 0}))
	assert.Equal(t, "P"+text, d.GetText("t").ToString())
}

// The same holds where another message landed between the hold and the retry.
func TestUnit_HeldMessagesError_AnotherLandingLeavesAHeldStructWhole(t *testing.T) {
	const text = "a\U00010000b"
	d := newJudgedParkingDoc()
	p := ID{Client: 5}
	judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, p, text), follows(ID{Client: 30}, p, "c")), "page")
	trace := traceLandings(d, askFor(
		map[any]error{"A": &HeldMessagesError{}},
		messageOf("A", 10, ClockRange{0, 2}), messageOf("B", 10, ClockRange{2, 2}), messageC,
	))
	judgedApply(t, d, landingSupply(), "load")
	require.Equal(t, []string{
		"check rest 10:0 " + text + ",30:0 c", "check A 10:0 a\uFFFD", "check C 30:0 c", "commit C Pc", "check A 10:0 a\uFFFD",
	}, *trace)
	require.Equal(t, 1, d.PendingStats().Guarded)

	require.NoError(t, d.ApplyGuardedUpdateV1([]byte{0, 0}))
	assert.Equal(t, "P"+text+"c", d.GetText("t").ToString())
	assert.Zero(t, d.PendingStats().Guarded)
}

// A refused part leaves the other part of its struct guarded, and an ID that
// is reported names the first clock refused.
func TestUnit_HeldMessagesError_ARefusedPartLeavesTheOtherPartGuarded(t *testing.T) {
	refusal := &RefusedItemsError{Cause: errors.New("one")}
	a, b := messageOf("A", 10, ClockRange{0, 2}), messageOf("B", 10, ClockRange{2, 2})
	park := func(t *testing.T, judge func(any) error) (*Doc, *[]string) {
		d := newJudgedParkingDoc()
		judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, ID{Client: 5}, "abcd")), "page")
		trace := traceLandings(d, judge)
		judgedApply(t, d, landingSupply(), "load")
		return d, trace
	}
	t.Run("the first part", func(t *testing.T) {
		d, trace := park(t, askFor(map[any]error{"A": refusal}, a, b))
		assert.Equal(t, []string{"check rest 10:0 abcd", "check A 10:0 ab", "refused 10:0: one"}, *trace)
		require.Equal(t, 1, d.PendingStats().Guarded)
		assert.Equal(t, ID{Client: 10, Clock: 2}, d.guarded.clients[10][0].ID)
	})
	t.Run("the second part", func(t *testing.T) {
		d, trace := park(t, askFor(map[any]error{"B": refusal}, a, b))
		assert.Equal(t, []string{
			"check rest 10:0 abcd", "check A 10:0 ab", "commit A Pab", "check B 10:2 cd", "refused 10:2: one",
		}, *trace)
		assert.Zero(t, d.PendingStats().Guarded)
	})
	t.Run("the second part of no message", func(t *testing.T) {
		hold := &HeldMessagesError{Messages: []GuardedMessage{a}}
		answers := []error{hold, nil, &RefusedItemsError{Items: []ID{{Client: 10, Clock: 2}}, Cause: errors.New("one")}}
		d, trace := park(t, func(any) error {
			answer := answers[0]
			answers = answers[1:]
			return answer
		})
		assert.Equal(t, []string{
			"check rest 10:0 abcd", "check A 10:0 ab", "commit A Pab", "check rest 10:2 cd", "refused 10:2: one",
		}, *trace)
		assert.Zero(t, d.PendingStats().Guarded)
	})
}

// The library keeps its own copy of the messages: neither the error's owner nor
// a reader of the landing's origin can change what a later landing holds.
func TestUnit_GuardedMessage_IsTheLibrarysOwnCopy(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, abc(), "page")
	messages := []GuardedMessage{messageOf("A", 10, ClockRange{0, 1}), messageOf("B", 20, ClockRange{0, 1}), messageOf("C", 30, ClockRange{0, 1})}
	named := map[any]map[ClientID][]ClockRange{}
	asked := false
	d.SetApplyCheck(func(origin any, _ *ApplyView) error {
		if !asked {
			asked = true
			return &HeldMessagesError{Messages: messages}
		}
		message := origin.(*GuardedLanding).Message
		named[message.ID] = map[ClientID][]ClockRange{}
		for client, ranges := range message.Ranges {
			named[message.ID][client] = slices.Clone(ranges)
			ranges[0] = ClockRange{7, 7}
		}
		clear(message.Ranges)
		for _, m := range messages {
			for _, ranges := range m.Ranges {
				ranges[0] = ClockRange{9, 9}
			}
			clear(m.Ranges)
		}
		return nil
	})
	judgedApply(t, d, landingSupply(), "load")
	assert.Equal(t, map[any]map[ClientID][]ClockRange{"A": {10: {{0, 1}}}, "B": {20: {{0, 1}}}, "C": {30: {{0, 1}}}}, named)
	assert.Equal(t, "Pabc", d.GetText("t").ToString())
}

// An observer of one message's landing can bring what another was to land. The
// rest of the list goes on.
func TestUnit_HeldMessagesError_AnObserversCommitDoesNotEndTheList(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, abc(), "page")
	trace := traceLandings(d, askFor(nil, messageA, messageB, messageC))
	d.OnGuardedCommit(func(_ []byte, origin any) {
		if landingOf(origin) == "A" {
			judgedApply(t, d, craftedUpdate(follows(ID{Client: 20}, ID{Client: 5}, "b")), "load")
		}
	})
	judgedApply(t, d, landingSupply(), "load")
	assert.Equal(t, []string{
		"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "commit A Pa", "check C 30:0 c", "commit C Pabc",
	}, *trace)
	assert.Zero(t, d.PendingStats().Guarded)
}

func TestUnit_ApplyGuardedUpdate_RestoredStructsLandByMessage(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, landingSupply(), "load")
	trace := traceLandings(d, askFor(nil, messageC, messageA, messageB))
	require.NoError(t, d.ApplyGuardedUpdateV1(abc()))
	assert.Equal(t, []string{
		"check rest 10:0 a,20:0 b,30:0 c", "check C 30:0 c", "commit C Pc",
		"check A 10:0 a", "commit A Pac", "check B 20:0 b", "commit B Pabc",
	}, *trace)
}

// A panic in one message's check or observer reaches the caller, after the
// other messages have landed and every refusal was reported.
func TestUnit_HeldMessagesError_APanicDoesNotStrandTheOtherMessages(t *testing.T) {
	t.Run("in the check", func(t *testing.T) {
		d := newJudgedParkingDoc()
		judgedApply(t, d, abc(), "page")
		answer := askFor(nil, messageA, messageB, messageC)
		trace := traceLandings(d, func(landing any) error {
			if landing == "A" {
				panic("in the check")
			}
			return answer(landing)
		})
		assert.PanicsWithValue(t, "in the check", func() { judgedApply(t, d, landingSupply(), "load") })
		assert.Equal(t, []string{
			"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "check B 20:0 b", "commit B Pb", "check C 30:0 c", "commit C Pbc",
		}, *trace)
		assert.Equal(t, 1, d.PendingStats().Guarded)
	})
	t.Run("in an observer", func(t *testing.T) {
		d := newJudgedParkingDoc()
		judgedApply(t, d, abc(), "page")
		trace := traceLandings(d, askFor(
			map[any]error{"A": &RefusedItemsError{Cause: errors.New("one")}}, messageA, messageB, messageC,
		))
		d.OnGuardedCommit(func(_ []byte, origin any) {
			if landingOf(origin) == "B" {
				panic("in the observer")
			}
		})
		assert.PanicsWithValue(t, "in the observer", func() { judgedApply(t, d, landingSupply(), "load") })
		assert.Equal(t, []string{
			"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "check B 20:0 b", "commit B Pb", "refused 10:0: one",
			"check C 30:0 c", "commit C Pbc",
		}, *trace)
		assert.Zero(t, d.PendingStats().Guarded)
	})
}

// A landing's scans are its own. Those of the attempts taken back before it in
// the same transaction do not count against its bound.
func TestUnit_HeldMessagesError_EachAttemptHasItsOwnScanAllowance(t *testing.T) {
	d := newJudgedParkingDoc()
	d.SetMaxIntegrateScan(9)
	judgedApply(t, d, abc(), "page")
	trace := traceLandings(d, askFor(nil, messageA, messageB, messageC))
	p := ID{Client: 5}
	judgedApply(t, d, landingSupply(follows(ID{Client: 6}, p, "y"), follows(ID{Client: 7}, p, "z")), "load")
	assert.Equal(t, []string{
		"check rest 10:0 a,20:0 b,30:0 c", "check A 10:0 a", "commit A Pyza",
		"check B 20:0 b", "commit B Pyzab", "check C 30:0 c", "commit C Pyzabc",
	}, *trace)
}

// A later message's deletion can wait for an earlier message's text. The
// commit that lands the text applies it, and its facts show both.
func TestUnit_HeldMessagesError_ALaterMessagesDeletionIsAFactOfTheCommitItWaitedFor(t *testing.T) {
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, ID{Client: 5}, "abc")), "page")
	judgedApply(t, d, updateDeleting(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 2}}}, follows(ID{Client: 20}, ID{Client: 10}, "b")), "page")
	trace := traceLandings(d, askFor(nil, messageOf("A", 10, ClockRange{0, 3}), messageB))
	notes := recordCommitFacts(d)
	judgedApply(t, d, landingSupply(), "load")
	assert.Equal(t, []string{
		"check rest 10:0 abc,20:0 b", "check A 10:0 abc", "commit A Pa", "check B 20:0 b", "commit B Pab",
	}, *trace)
	assert.Equal(t, []commitFactsRead{
		{[]string{`5:0 string "P" +1`}, []string{}},
		{[]string{`10:0 string "abc" +3`}, []string{`10:1 string "bc" +2 new`}},
		{[]string{`20:0 string "b" +1`}, []string{}},
	}, *notes)
}

// Only a landing can be held. A page's apply that its check answers this way
// is refused as by any other error.
func TestUnit_HeldMessagesError_RefusesAnApplyThatIsNoLanding(t *testing.T) {
	d := newJudgedParkingDoc()
	held := &HeldMessagesError{Messages: []GuardedMessage{messageA}}
	d.SetApplyCheck(func(any, *ApplyView) error { return held })
	requireCheckRefused(t, ApplyUpdateV1(d, landingSupply(), "page"), held)
	require.ErrorIs(t, held, ErrApplyCheck)
	assert.Contains(t, held.Error(), "1 message")
	assert.Zero(t, d.PendingStats().Guarded)
}

func BenchmarkGuardedLanding_ManyMessages(b *testing.B) {
	for _, n := range []int{100, 1000} {
		for _, reversed := range []bool{false, true} {
			b.Run(fmt.Sprintf("messages=%d/reversed=%t", n, reversed), func(b *testing.B) {
				items := make([]*Item, n)
				messages := make([]GuardedMessage, n)
				origin := ID{Client: 5}
				for i := range items {
					id := ID{Client: ClientID(10 + i)}
					items[i] = follows(id, origin, "x")
					messages[i] = messageOf(i, id.Client, ClockRange{0, 1})
					origin = id
				}
				if reversed {
					slices.Reverse(messages)
				}
				parked, supply := craftedUpdate(items...), landingSupply()
				b.ReportAllocs()
				for range b.N {
					b.StopTimer()
					d := newJudgedParkingDoc()
					if err := ApplyUpdateV1(d, parked, "page"); err != nil {
						b.Fatal(err)
					}
					answer := askFor(nil, messages...)
					d.SetApplyCheck(func(origin any, _ *ApplyView) error { return answer(landingOf(origin)) })
					b.StartTimer()
					if err := ApplyUpdateV1(d, supply, "load"); err != nil {
						b.Fatal(err)
					}
					if d.PendingStats().Guarded != 0 {
						b.Fatal("a message did not land")
					}
				}
			})
		}
	}
}
