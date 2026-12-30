package crdt

import (
	"cmp"
	"slices"
	"sort"
)

// messageOrder is which message of a queue's list can land next. It is kept
// from one landing to the next, because reading the queue again for each costs
// as much as the queue is long, and a page can make it very long.
//
// It holds only while the list's own landings and refusals are all that has
// changed: another apply that changes the queue makes a new queue, without an
// order, and one that gives the store a struct moves StructStore.appended on.
// An order that no longer holds is made again from the whole queue.
type messageOrder struct {
	appended uint64
	// pieces is the structs of the queue, cut where messages begin and end, so
	// that each is one message's or no message's.
	pieces *guardedQueue
	owners map[ClientID][]ownedClocks
	// whole holds the messages that can land whole, and part those that can
	// land in part, by their place in the list. An entry of an earlier turn, or
	// of a message that is held or failed, is passed over.
	whole, part waiterQueue[messageTurn]
	// waits holds, by the client whose clock is missing, the messages that
	// could land, or land more, once it has that clock.
	waits map[ClientID]waiterQueue[messageTurn]
	held  []*heldMessage
	// contained is made at the first refusal.
	contained *containment
}

// messageTurn is a message as of its turn: placing it again ends the turn.
type messageTurn struct {
	*heldMessage
	turn int
}

func (t messageTurn) offered() bool { return t.turn == t.heldMessage.turn && !t.held && !t.failed }

type ownedClocks struct {
	ClockRange
	message *heldMessage
}

func newMessageOrder(q *guardedQueue, s *StructStore) *messageOrder {
	o := &messageOrder{
		appended: s.appended,
		pieces:   &guardedQueue{},
		owners:   make(map[ClientID][]ownedClocks),
		waits:    make(map[ClientID]waiterQueue[messageTurn]),
	}
	edges := make(map[ClientID][]uint64, len(q.clients))
	for client := range q.clients {
		edges[client] = []uint64{s.NextClock(client)}
	}
	for _, m := range q.messages {
		for client, clocks := range m.clocks {
			for _, r := range clocks {
				edges[client] = append(edges[client], r.Clock, r.Clock+r.Len)
				o.owners[client] = append(o.owners[client], ownedClocks{r, m})
			}
		}
	}
	for _, owned := range o.owners {
		slices.SortFunc(owned, func(a, b ownedClocks) int { return cmp.Compare(a.Clock, b.Clock) })
	}
	if pieces := q.cutAt(edges).withoutHeld(s); pieces != nil {
		o.pieces = pieces
	}
	for at, m := range q.messages {
		m.at = at
		o.place(m, s)
		if m.held {
			o.held = append(o.held, m)
		}
	}
	return o
}

func (o *messageOrder) current(s *StructStore) bool { return o != nil && o.appended == s.appended }

// place finds out how much of m can land, and what the rest of it waits for.
func (o *messageOrder) place(m *heldMessage, s *StructStore) {
	m.turn++
	m.lands = nil
	ready, blocked := o.pieces.named(m).partitionReady(s)
	switch {
	case ready == nil:
	case blocked == nil:
		m.lands = &o.whole
	default:
		m.lands = &o.part
	}
	o.offer(m)
	if blocked == nil {
		return
	}
	// The first struct of a client waits for one clock at a time. What of m can
	// land does not count as missing, or its place would depend on itself.
	next := func(client ClientID) uint64 {
		if ready != nil && len(ready.clients[client]) > 0 {
			last := ready.clients[client][len(ready.clients[client])-1]
			return last.ID.Clock + last.Content.Len()
		}
		return s.NextClock(client)
	}
	for _, items := range blocked.clients {
		client, clock, _ := unmetDep(items[0], next)
		waits := o.waits[client]
		waits.push(waiter[messageTurn]{clock: clock, of: messageTurn{m, m.turn}})
		o.waits[client] = waits
	}
}

func (o *messageOrder) offer(m *heldMessage) {
	if m.lands != nil {
		m.lands.push(waiter[messageTurn]{clock: uint64(m.at), of: messageTurn{m, m.turn}})
	}
}

// next is the first message listed that can land whole, else the first that can
// land in part, with what of it lands.
func (o *messageOrder) next(s *StructStore) (*heldMessage, *guardedQueue) {
	for _, offers := range []*waiterQueue[messageTurn]{&o.whole, &o.part} {
		for len(*offers) > 0 {
			if first := (*offers)[0].of; first.offered() {
				ready, _ := o.pieces.named(first.heldMessage).partitionReady(s)
				return first.heldMessage, ready
			}
			offers.pop()
		}
	}
	return nil, nil
}

// landed takes ready, which the store now holds, out of the order.
func (o *messageOrder) landed(message *heldMessage, ready *guardedQueue, s *StructStore) {
	for client, landing := range ready.clients {
		o.pieces.set(client, o.pieces.clients[client][len(landing):])
	}
	for client := range ready.clients {
		now := s.NextClock(client)
		for {
			waits := o.waits[client]
			if len(waits) == 0 || waits[0].clock > now {
				break
			}
			woken := waits.pop().of
			o.waits[client] = waits
			if woken.turn == woken.heldMessage.turn {
				o.place(woken.heldMessage, s)
			}
		}
	}
	if message != nil {
		o.place(message, s)
	}
	o.appended = s.appended
}

// dropped takes parts, which a refusal took from the queue, out of the order.
func (o *messageOrder) dropped(parts []*Item, s *StructStore) {
	owners := make(map[*heldMessage]struct{})
	for _, it := range parts {
		owned := o.owners[it.ID.Client]
		i := sort.Search(len(owned), func(i int) bool { return owned[i].Clock+owned[i].Len > it.ID.Clock })
		if i < len(owned) && owned[i].Clock <= it.ID.Clock {
			owners[owned[i].message] = struct{}{}
		}
	}
	o.pieces.cutOut(parts, s)
	o.contained.drop(parts)
	for m := range owners {
		o.place(m, s)
	}
}

func (o *messageOrder) hold(m *heldMessage) {
	m.held = true
	o.held = append(o.held, m)
}

func (o *messageOrder) offerHeldAgain() {
	for _, m := range o.held {
		m.held = false
		o.offer(m)
	}
	o.held = nil
}

func (o *messageOrder) containment(s *StructStore) *containment {
	if o.contained == nil {
		o.contained = newContainment(o.pieces, s)
	}
	return o.contained
}

// containment is which structs of a queue contain which others. Origins inherit
// a parent's identity; they are not themselves containment edges, so a valid
// sibling of a refused child is retained.
type containment struct {
	queue    *guardedQueue
	children map[*Item][]*Item
	// heirs are the structs that have their parent from another struct of the
	// queue, by that one. Once it is refused their parent is not known, and
	// lost holds them.
	heirs map[*Item][]*Item
	lost  map[*Item]bool
}

func newContainment(q *guardedQueue, s *StructStore) *containment {
	c := &containment{queue: q, children: make(map[*Item][]*Item), heirs: make(map[*Item][]*Item), lost: make(map[*Item]bool)}
	memo := make(map[*Item]*ID)
	for _, items := range q.clients {
		for _, it := range items {
			if id := guardedParent(it, q, s, memo); id != nil {
				if parent := q.find(*id); parent != nil {
					c.children[parent] = append(c.children[parent], it)
				}
			}
			if ref := inheritsFrom(it); ref != nil {
				if from := q.find(*ref); from != nil && from != it {
					c.heirs[from] = append(c.heirs[from], it)
				}
			}
		}
	}
	return c
}

// inheritsFrom is the struct whose parent it has, nil where it names its own.
func inheritsFrom(it *Item) *ID {
	if it.Parent != nil || it.parentID != nil {
		return nil
	}
	if it.Origin != nil {
		return it.Origin
	}
	return it.OriginRight
}

// of is the structs of the queue that ids name, with everything they contain.
// parents is what an apply of some of them found, which goes first.
func (c *containment) of(ids []ID, parents map[ID]ID) []*Item {
	found := make(map[*Item]bool)
	var all []*Item
	add := func(it *Item) {
		if it != nil && !found[it] {
			found[it] = true
			all = append(all, it)
		}
	}
	for _, id := range ids {
		add(c.queue.find(id))
	}
	applied := make(map[*Item][]*Item)
	for id, parent := range parents {
		if p := c.queue.find(parent); p != nil {
			applied[p] = append(applied[p], c.queue.find(id))
		}
	}
	for at := 0; at < len(all); at++ {
		for _, it := range c.children[all[at]] {
			if _, known := parents[it.ID]; !known && !c.lost[it] && c.queue.find(it.ID) == it {
				add(it)
			}
		}
		for _, it := range applied[all[at]] {
			add(it)
		}
	}
	return all
}

func (c *containment) drop(parts []*Item) {
	if c == nil {
		return
	}
	left := slices.Clone(parts)
	for len(left) > 0 {
		from := left[len(left)-1]
		left = left[:len(left)-1]
		for _, it := range c.heirs[from] {
			if !c.lost[it] {
				c.lost[it] = true
				left = append(left, it)
			}
		}
	}
}
