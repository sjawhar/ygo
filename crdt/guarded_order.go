package crdt

import (
	"cmp"
	"maps"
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
	// rest is the pieces that are no message's. They land once no message can.
	rest *heldMessage
	// whole holds the messages that can land whole, and part those that can
	// land in part, by their place in the list. An entry of an earlier turn, or
	// of a message that is held or failed, is passed over.
	whole, part waiterQueue[messageTurn]
	// waits holds, by the client whose clock is missing, the messages that
	// could land more once the store has it.
	waits map[ClientID]waiterQueue[*heldMessage]
	held  []*heldMessage
	// contained is made at the first refusal.
	contained *containment
}

// messageTurn is a message as of its turn: another place to land ends the turn.
type messageTurn struct {
	*heldMessage
	turn int
}

func (t messageTurn) offered() bool { return t.turn == t.heldMessage.turn && !t.held && !t.failed }

type ownedClocks struct {
	ClockRange
	message *heldMessage
}

// messageFront is how far a message can land: ready counts the structs at the
// front of each client's that can, and blocked all the others. waits holds, by
// the client whose clock is missing, the clients whose next struct waits for it.
// A landing moves the front on from where it stood, so that however many land
// beside a message, each of its structs is read a few times and not once for each.
type messageFront struct {
	items   map[ClientID][]*Item
	ready   map[ClientID]int
	blocked int
	waits   map[ClientID]waiterQueue[ClientID]
}

func newMessageOrder(q *guardedQueue, s *StructStore) *messageOrder {
	o := &messageOrder{
		appended: s.appended,
		pieces:   &guardedQueue{},
		owners:   make(map[ClientID][]ownedClocks),
		rest:     &heldMessage{},
		waits:    make(map[ClientID]waiterQueue[*heldMessage]),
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
		o.place(m, o.pieces.named(m), s)
		if m.held {
			o.held = append(o.held, m)
		}
	}
	o.place(o.rest, o.pieces.unnamed(q.claimedClocks()), s)
	return o
}

func (o *messageOrder) current(s *StructStore) bool { return o != nil && o.appended == s.appended }

// place finds out how much of m, whose structs are pieces, can land.
func (o *messageOrder) place(m *heldMessage, pieces *guardedQueue, s *StructStore) {
	m.front = &messageFront{
		items: pieces.clients, blocked: pieces.count,
		ready: make(map[ClientID]int), waits: make(map[ClientID]waiterQueue[ClientID]),
	}
	o.advance(m, slices.Collect(maps.Keys(pieces.clients)), s)
}

// advance finds out how much more of m can land, where the next structs of
// clients can have become ready.
func (o *messageOrder) advance(m *heldMessage, clients []ClientID, s *StructStore) {
	f := m.front
	next := func(client ClientID) uint64 { return f.next(client, s) }
	for len(clients) > 0 {
		client := clients[len(clients)-1]
		clients = clients[:len(clients)-1]
		items, from := f.items[client], f.ready[client]
		at := from
		for ; at < len(items); at++ {
			dep, clock, unmet := unmetDep(items[at], next)
			if unmet {
				addWaiter(f.waits, dep, clock, client)
				addWaiter(o.waits, dep, clock, m)
				break
			}
			f.ready[client] = at + 1
		}
		if at > from {
			f.blocked -= at - from
			clients = append(clients, f.woken(client, s)...)
		}
	}
	var lands *waiterQueue[messageTurn]
	switch {
	case m == o.rest || len(f.ready) == 0:
	case f.blocked == 0:
		lands = &o.whole
	default:
		lands = &o.part
	}
	if lands != m.lands {
		m.lands = lands
		m.turn++
		o.offer(m)
	}
}

func addWaiter[T any](waits map[ClientID]waiterQueue[T], client ClientID, clock uint64, of T) {
	queue := waits[client]
	queue.push(waiter[T]{clock: clock, of: of})
	waits[client] = queue
}

// next is the next clock of client once what is ready has landed.
func (f *messageFront) next(client ClientID, s *StructStore) uint64 {
	if n := f.ready[client]; n > 0 {
		return max(clocksIn(f.items[client][n-1]).end(), s.NextClock(client))
	}
	return s.NextClock(client)
}

// woken takes out of waits the clients that wait for a clock that client has now.
func (f *messageFront) woken(client ClientID, s *StructStore) (woken []ClientID) {
	waits, now := f.waits[client], f.next(client, s)
	for len(waits) > 0 && waits[0].clock <= now {
		woken = append(woken, waits.pop().of)
	}
	f.waits[client] = waits
	return woken
}

// landing is what can land, nil where nothing can.
func (f *messageFront) landing() *guardedQueue {
	if len(f.ready) == 0 {
		return nil
	}
	ready := &guardedQueue{clients: make(map[ClientID][]*Item, len(f.ready))}
	for client, n := range f.ready {
		ready.clients[client] = f.items[client][:n:n]
		ready.count += n
	}
	return ready
}

// cut takes gone, structs of client in order, out of what cannot land yet, and
// reports whether the first of those was one. It is not ok, and changes nothing,
// where a struct that can land is among gone.
func (f *messageFront) cut(client ClientID, gone []*Item) (first, ok bool) {
	items := f.items[client]
	place := func(it *Item) int {
		return sort.Search(len(items), func(i int) bool { return items[i].ID.Clock >= it.ID.Clock })
	}
	from, to := place(gone[0]), place(gone[len(gone)-1])+1
	if from < f.ready[client] || to > len(items) {
		return false, false
	}
	left := items[from:from]
	for _, it := range items[from:to] {
		if len(gone) > 0 && gone[0] == it {
			gone = gone[1:]
			f.blocked--
		} else {
			left = append(left, it)
		}
	}
	f.items[client] = append(items[:from+len(left)], items[to:]...)
	return from == f.ready[client], true
}

func (o *messageOrder) offer(m *heldMessage) {
	if m.lands != nil {
		m.lands.push(waiter[messageTurn]{clock: uint64(m.at), of: messageTurn{m, m.turn}})
	}
}

// next is the first message listed that can land whole, else the first that can
// land in part, with what of it lands, and else what can land of the rest.
func (o *messageOrder) next() (*heldMessage, *guardedQueue) {
	for _, offers := range []*waiterQueue[messageTurn]{&o.whole, &o.part} {
		for len(*offers) > 0 {
			if first := (*offers)[0].of; first.offered() {
				return first.heldMessage, first.front.landing()
			}
			offers.pop()
		}
	}
	return nil, o.rest.front.landing()
}

// landed takes ready, which the store now holds, out of the order. It is all
// that could land of message, or of the rest where message is nil.
func (o *messageOrder) landed(message *heldMessage, ready *guardedQueue, s *StructStore) {
	if message == nil {
		message = o.rest
	}
	for client, landing := range ready.clients {
		o.pieces.set(client, o.pieces.clients[client][len(landing):])
		message.front.items[client] = message.front.items[client][len(landing):]
		delete(message.front.ready, client)
	}
	o.advance(message, nil, s)
	for client := range ready.clients {
		waits, now := o.waits[client], s.NextClock(client)
		for len(waits) > 0 && waits[0].clock <= now {
			woken := waits.pop().of
			o.waits[client] = waits
			o.advance(woken, woken.front.woken(client, s), s)
			waits = o.waits[client]
		}
	}
	o.appended = s.appended
}

// dropped takes parts, pieces that a refusal took from the queue, out of the
// order.
func (o *messageOrder) dropped(parts []*Item, s *StructStore) {
	gone := make(map[*heldMessage]map[ClientID][]*Item)
	for _, it := range parts {
		m := o.owner(it.ID)
		if gone[m] == nil {
			gone[m] = make(map[ClientID][]*Item)
		}
		gone[m][it.ID.Client] = append(gone[m][it.ID.Client], it)
	}
	o.pieces.cutOut(parts, s)
	o.contained.drop(parts)
	for m, clients := range gone {
		var next []ClientID
		blocked := true
		for client, items := range clients {
			slices.SortFunc(items, func(a, b *Item) int { return cmp.Compare(a.ID.Clock, b.ID.Clock) })
			first, ok := m.front.cut(client, items)
			if first {
				next = append(next, client)
			}
			blocked = blocked && ok
		}
		switch {
		case blocked:
			o.advance(m, next, s)
		case m == o.rest:
			o.place(m, o.pieces.unnamed(o.claimed()), s)
		default:
			o.place(m, o.pieces.named(m), s)
		}
	}
}

// owner is the message that id is a clock of, else the rest.
func (o *messageOrder) owner(id ID) *heldMessage {
	owned := o.owners[id.Client]
	i := sort.Search(len(owned), func(i int) bool { return owned[i].end() > id.Clock })
	if i < len(owned) && owned[i].Clock <= id.Clock {
		return owned[i].message
	}
	return o.rest
}

func (o *messageOrder) claimed() map[ClientID][]ClockRange {
	claimed := make(map[ClientID][]ClockRange, len(o.owners))
	for client, owned := range o.owners {
		for _, r := range owned {
			claimed[client] = append(claimed[client], r.ClockRange)
		}
	}
	return claimed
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
