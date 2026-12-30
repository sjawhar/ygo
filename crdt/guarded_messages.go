package crdt

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
)

// GuardedMessage names guarded structs that an apply check wants landed in a
// commit of their own: those in Ranges, by client. ID is the caller's, and the
// library only hands it back.
//
// Ranges may be unordered and may end inside a struct, which is then cut at
// exactly the clock named, as a Yjs split cuts it: inside a supplementary
// character it leaves U+FFFD on each side. A struct is cut only once a part of
// it lands or is refused without the rest.
type GuardedMessage struct {
	ID     any
	Ranges map[ClientID][]ClockRange
}

// HeldMessagesError is what an apply check returns for a guarded landing that
// it neither accepts nor refuses. Nothing of the landing is committed, and its
// structs stay guarded.
//
// For a landing of everything that is ready, Messages is what to land instead,
// one message at a time. Each has a check and a commit of its own, whose
// GuardedLanding.Message names it. The next is always the first listed that can
// land whole, else the first that can land in part, whose rest stays that
// message's. What no message names lands last, as one more landing of
// everything that is ready. A clock that two messages name is the first one's.
// Where Messages names nothing of the landing, all of it stays guarded.
//
// For a landing of one message, it holds that message back, and Messages is not
// read. The message is offered again after another has landed or been refused.
// Once nothing else can land it stays guarded, until another update supplies a
// clock that a guarded struct waits for, a sender repeats it (SetGuardedRetry),
// or ApplyGuardedUpdateV1 is called, which an empty update is enough for. The
// messages are then asked for again.
//
// For any other apply it is a refusal, as any other error is. It wraps
// ErrApplyCheck.
type HeldMessagesError struct {
	Messages []GuardedMessage
}

// Error says how many messages were asked for.
func (e *HeldMessagesError) Error() string {
	return fmt.Sprintf("crdt: apply check holds the landing and names %d messages", len(e.Messages))
}

// Unwrap lets errors.Is find ErrApplyCheck.
func (e *HeldMessagesError) Unwrap() error { return ErrApplyCheck }

// heldMessage is a message whose turn to land has not come, or not for all of
// it.
type heldMessage struct {
	GuardedMessage
	// clocks is what the message holds: its Ranges, in order, without the
	// clocks of the messages listed before it.
	clocks map[ClientID][]ClockRange
	// held lasts until another message lands or is refused, and failed as long
	// as the list.
	held, failed bool
}

func (m GuardedMessage) clone() GuardedMessage {
	return GuardedMessage{ID: m.ID, Ranges: cloneRanges(m.Ranges)}
}

func cloneRanges(ranges map[ClientID][]ClockRange) map[ClientID][]ClockRange {
	own := make(map[ClientID][]ClockRange, len(ranges))
	for client, clocks := range ranges {
		own[client] = slices.Clone(clocks)
	}
	return own
}

// forOrigin is a landing's Message, a copy because observers are given it.
func (m *heldMessage) forOrigin() *GuardedMessage {
	if m == nil {
		return nil
	}
	own := m.clone()
	return &own
}

// claim adds messages to q's list and reports whether one of them holds a
// struct of attempt. A message that adds no clock to the list is left out.
func (q *guardedQueue) claim(messages []GuardedMessage, attempt *guardedQueue) bool {
	claimed := false
	taken := q.claimedClocks()
	for _, message := range messages {
		m := &heldMessage{GuardedMessage: message.clone(), clocks: make(map[ClientID][]ClockRange)}
		for client, ranges := range m.Ranges {
			clocks := subtractRanges(mergeRanges(clampRanges(ranges)), taken[client])
			if len(clocks) == 0 {
				continue
			}
			m.clocks[client] = clocks
			taken[client] = mergeRanges(slices.Concat(taken[client], clocks))
			claimed = claimed || attempt.overlaps(client, clocks)
		}
		if len(m.clocks) > 0 {
			q.messages = append(q.messages, m)
		}
	}
	return claimed
}

func (q *guardedQueue) claimedClocks() map[ClientID][]ClockRange {
	taken := make(map[ClientID][]ClockRange)
	for _, m := range q.messages {
		for client, clocks := range m.clocks {
			taken[client] = append(taken[client], clocks...)
		}
	}
	for client, clocks := range taken {
		taken[client] = mergeRanges(clocks)
	}
	return taken
}

// clampRanges keeps ranges, which a caller gave, within the clocks a struct can
// have, so that adding a length to a clock cannot overflow.
func clampRanges(ranges []ClockRange) []ClockRange {
	clamped := make([]ClockRange, 0, len(ranges))
	for _, r := range ranges {
		if r.Clock <= maxSafeInteger {
			clamped = append(clamped, ClockRange{r.Clock, min(r.Len, maxSafeInteger+1-r.Clock)})
		}
	}
	return clamped
}

// subtractRanges is ranges without the clocks of taken. Both are as mergeRanges
// returns them.
func subtractRanges(ranges, taken []ClockRange) []ClockRange {
	var left []ClockRange
	at := 0
	for _, r := range ranges {
		start, end := r.Clock, r.Clock+r.Len
		for at < len(taken) && taken[at].Clock+taken[at].Len <= start {
			at++
		}
		for k := at; k < len(taken) && taken[k].Clock < end; k++ {
			if taken[k].Clock > start {
				left = append(left, ClockRange{start, taken[k].Clock - start})
			}
			start = taken[k].Clock + taken[k].Len
		}
		if start < end {
			left = append(left, ClockRange{start, end - start})
		}
	}
	return left
}

func (q *guardedQueue) overlaps(client ClientID, clocks []ClockRange) bool {
	items := q.clients[client]
	for _, r := range clocks {
		i := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock+items[i].Content.Len() > r.Clock })
		if i < len(items) && items[i].ID.Clock < r.Clock+r.Len {
			return true
		}
	}
	return false
}

// forLanding is q without what s holds, cut where its messages begin and end,
// so that each struct is one message's or no message's.
func (q *guardedQueue) forLanding(s *StructStore) *guardedQueue {
	if q == nil {
		return nil
	}
	if len(q.messages) == 0 {
		return q.withoutHeld(s)
	}
	edges := make(map[ClientID][]uint64, len(q.clients))
	for client := range q.clients {
		edges[client] = []uint64{s.NextClock(client)}
	}
	for _, m := range q.messages {
		for client, clocks := range m.clocks {
			for _, r := range clocks {
				edges[client] = append(edges[client], r.Clock, r.Clock+r.Len)
			}
		}
	}
	return q.cutAt(edges).withoutHeld(s)
}

// cutAt is q with each struct cut at the clocks of edges that are inside it. It
// changes no struct of q.
func (q *guardedQueue) cutAt(edges map[ClientID][]uint64) *guardedQueue {
	cut := &guardedQueue{clients: maps.Clone(q.clients), messages: q.messages}
	for client, at := range edges {
		if items := q.clients[client]; len(items) > 0 {
			slices.Sort(at)
			cut.clients[client] = cutItems(items, at)
		}
	}
	for _, items := range cut.clients {
		cut.count += len(items)
	}
	return cut
}

func cutItems(items []*Item, edges []uint64) []*Item {
	cut := make([]*Item, 0, len(items))
	at := 0
	for _, it := range items {
		for at < len(edges) && edges[at] <= it.ID.Clock {
			at++
		}
		end := it.ID.Clock + it.Content.Len()
		if at < len(edges) && edges[at] < end {
			part := *it
			part.Content = it.Content.Copy()
			it = &part
		}
		for ; at < len(edges) && edges[at] < end; at++ {
			if edges[at] > it.ID.Clock {
				right := splitCutItem(it, edges[at]-it.ID.Clock)
				cut = append(cut, it)
				it = right
			}
		}
		cut = append(cut, it)
	}
	return cut
}

// nextLanding is what of q lands next, and the message it is of, nil for what
// no message names. ready is nil when nothing can land. q is as forLanding
// returns it.
func (q *guardedQueue) nextLanding(s *StructStore) (message *heldMessage, ready *guardedQueue) {
	if q == nil {
		return nil, nil
	}
	for _, m := range q.messages {
		if m.held || m.failed {
			continue
		}
		part, blocked := q.named(m).partitionReady(s)
		if part != nil && blocked == nil {
			return m, part
		}
		if ready == nil {
			message, ready = m, part
		}
	}
	if ready == nil {
		message = nil
		ready, _ = q.unnamed().partitionReady(s)
	}
	return message, ready
}

// named is the structs of q that m holds.
func (q *guardedQueue) named(m *heldMessage) *guardedQueue {
	named := &guardedQueue{clients: make(map[ClientID][]*Item)}
	for client, clocks := range m.clocks {
		items := q.clients[client]
		for _, r := range clocks {
			from := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock >= r.Clock })
			to := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock >= r.Clock+r.Len })
			if from < to {
				named.clients[client] = append(named.clients[client], items[from:to]...)
				named.count += to - from
			}
		}
	}
	return named
}

// unnamed is the structs of q that no message holds.
func (q *guardedQueue) unnamed() *guardedQueue {
	if len(q.messages) == 0 {
		return q
	}
	taken := q.claimedClocks()
	unnamed := &guardedQueue{clients: make(map[ClientID][]*Item)}
	for client, items := range q.clients {
		at := 0
		for _, it := range items {
			for at < len(taken[client]) && taken[client][at].Clock+taken[client][at].Len <= it.ID.Clock {
				at++
			}
			if at == len(taken[client]) || it.ID.Clock < taken[client][at].Clock {
				unnamed.clients[client] = append(unnamed.clients[client], it)
				unnamed.count++
			}
		}
	}
	return unnamed
}

// after is q without ready, which holds the first structs of each of its
// clients in q: a struct can land only after its client's earlier clocks.
func (q *guardedQueue) after(ready *guardedQueue) *guardedQueue {
	if q.count == ready.count {
		return nil
	}
	rest := &guardedQueue{clients: maps.Clone(q.clients), count: q.count - ready.count, messages: q.messages}
	for client, landing := range ready.clients {
		if items := q.clients[client]; len(items) > len(landing) {
			rest.clients[client] = items[len(landing):]
		} else {
			delete(rest.clients, client)
		}
	}
	return rest
}

// landed reports whether s holds every struct of q.
func (q *guardedQueue) landed(s *StructStore) bool {
	for client, items := range q.clients {
		last := items[len(items)-1]
		if last.ID.Clock+last.Content.Len() > s.NextClock(client) {
			return false
		}
	}
	return true
}

// refused is the structs of q that err refuses, and those they contain: all of
// message, or the items that err or a parked struct's roots name. It is none
// where err refuses nothing.
func (q *guardedQueue) refused(err error, landing *GuardedLanding, message *heldMessage, s *StructStore) []*Item {
	ids := landing.refusedRoots
	if len(ids) == 0 {
		var refusal *RefusedItemsError
		if !errors.As(err, &refusal) || refusal == nil {
			return nil
		}
		ids = refusal.Items
	}
	if message != nil {
		ids = slices.Clip(ids)
		for _, items := range q.named(message).clients {
			for _, it := range items {
				ids = append(ids, it.ID)
			}
		}
	}
	return q.withContained(ids, landing.parents, s)
}

// offerHeldAgain ends the hold of every message, for a list that has moved on.
func (q *guardedQueue) offerHeldAgain() {
	if q == nil {
		return
	}
	for _, m := range q.messages {
		m.held = false
	}
}

// continueList makes q ready for the next landing of its messages' list, or
// ends the list where nothing of it can land.
func (q *guardedQueue) continueList(s *StructStore) {
	if q == nil || len(q.messages) == 0 {
		return
	}
	if _, ready := q.forLanding(s).nextLanding(s); ready != nil {
		q.force = true
	} else {
		q.messages = nil
	}
}
