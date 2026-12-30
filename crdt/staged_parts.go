package crdt

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"sort"
)

// stagedPart is one message that a frame brings something of: an owed part, or
// the frame's own message.
type stagedPart struct {
	OwedPart
	own bool
	// given is the part's place in stagedFrame.given, whose length is that of the
	// frame's own message, and at its place in stagedFrame.parts.
	given, at int
	// items is the part's structs of the frame that no commit of the frame was
	// given, without those that waited when they were last read.
	items map[ClientID][]*Item
	// brings is the frame's deletions that are the part's, and order their clients
	// in the frame's order.
	brings map[ClientID][]ClockRange
	order  []ClientID
	// plan is what the transaction that looked last knew of the part, and size how
	// many structs and ranges it reads to know it.
	plan   *stagedPlan
	looked int
	size   int
	// due is whether the part is in stagedFrame.due, and waits the clocks for
	// which it is in stagedFrame.waits, or was until they arrived.
	due   bool
	waits map[ID]bool
	// told is whether a commit of the frame left nothing of the part.
	told bool
}

// owedAt is clocks that an owed part names, by its place in stagedFrame.given.
type owedAt struct {
	ClockRange
	part int
}

// stagedPiece is what one part has of a struct or a deletion that several share.
type stagedPiece struct {
	ClockRange
	part *stagedPart
}

// spanOf is the clocks from the start of ranges, which are in order, to their end.
func spanOf(ranges []ClockRange) ClockRange {
	return ClockRange{ranges[0].Clock, ranges[len(ranges)-1].end() - ranges[0].Clock}
}

// divide asks the caller for the owed parts, and gives each part what the frame
// brings of it. The document can be owed very many parts, so one that the frame
// brings nothing of gets no stagedPart.
func (f *stagedFrame) divide(txn *Transaction, deletes DeleteSet, lists ...[]*Item) error {
	items := make(map[ClientID][]*Item)
	for _, list := range lists {
		for _, item := range list {
			items[item.ID.Client] = append(items[item.ID.Client], item)
		}
	}
	f.structs, f.carried = make(map[ClientID][]ClockRange), make(map[ClientID][]ClockRange)
	for client, run := range items {
		f.structs[client] = clocksOf(run)
		f.carried[client] = mergeRanges(f.structs[client])
	}
	f.given = askCaller("SetStagedReplay", f.owed, txn.Origin)
	parts := make(map[int]*stagedPart)
	part := func(given int) *stagedPart {
		p := parts[given]
		if p == nil {
			p = &stagedPart{given: given, items: make(map[ClientID][]*Item), brings: make(map[ClientID][]ClockRange)}
			if given < len(f.given) {
				p.OwedPart = f.given[given]
			}
			parts[given] = p
		}
		return p
	}
	own := part(len(f.given))
	own.own = true
	if err := f.divideStructs(txn.doc, items, own, part); err != nil {
		return err
	}
	f.divideDeletes(deletes, own, part)
	delete(parts, own.given)
	f.leaveToFirst(parts, rangesOfPart)
	f.leaveToFirst(parts, deletesOfPart)
	for _, p := range parts {
		f.parts = append(f.parts, p)
	}
	slices.SortFunc(f.parts, func(a, b *stagedPart) int { return cmp.Compare(a.given, b.given) })
	f.parts = append(f.parts, own)
	for at, p := range f.parts {
		p.at = at
		p.size = countRanges(p.brings) + countRanges(p.Ranges) + countRanges(p.Deletes)
		for _, items := range p.items {
			p.size += len(items)
		}
		f.reads += stagedLooks * p.size
	}
	f.reads += stagedReadsAtLeast
	return nil
}

func rangesOfPart(p *OwedPart) *map[ClientID][]ClockRange  { return &p.Ranges }
func deletesOfPart(p *OwedPart) *map[ClientID][]ClockRange { return &p.Deletes }

// named is what the owed parts name of kind that overlaps spans.
func (f *stagedFrame) named(kind func(*OwedPart) *map[ClientID][]ClockRange, spans map[ClientID]ClockRange) map[ClientID][]owedAt {
	named := make(map[ClientID][]owedAt)
	if len(spans) == 0 {
		return named
	}
	for given := range f.given {
		clocks := *kind(&f.given[given])
		name := func(client ClientID, span ClockRange) {
			for _, r := range clocks[client] {
				if r = clampRange(r); r.Len > 0 && r.Clock < span.end() && span.Clock < r.end() {
					named[client] = append(named[client], owedAt{r, given})
				}
			}
		}
		if len(spans) < len(clocks) {
			for client, span := range spans {
				name(client, span)
			}
			continue
		}
		for client := range clocks {
			if span, near := spans[client]; near {
				name(client, span)
			}
		}
	}
	return named
}

// firstOwners is named in order and without overlaps. A clock that several parts
// name is the first part's.
func firstOwners(named []owedAt) []owedAt {
	slices.SortFunc(named, func(a, b owedAt) int {
		return cmp.Or(cmp.Compare(a.Clock, b.Clock), cmp.Compare(a.part, b.part))
	})
	owned := make([]owedAt, 0, len(named))
	var open waiterQueue[ClockRange] // what starts at or before at, the first part on top
	at := uint64(0)
	for next := 0; ; {
		for len(open) > 0 && open[0].of.end() <= at {
			open.pop()
		}
		if len(open) == 0 {
			if next == len(named) {
				return owned
			}
			at = named[next].Clock
		}
		for ; next < len(named) && named[next].Clock <= at; next++ {
			open.push(waiter[ClockRange]{uint64(named[next].part), named[next].ClockRange})
		}
		part, end := int(open[0].clock), open[0].of.end()
		if next < len(named) {
			end = min(end, named[next].Clock)
		}
		if n := len(owned); n > 0 && owned[n-1].part == part && owned[n-1].end() == at {
			owned[n-1].Len += end - at
		} else {
			owned = append(owned, owedAt{ClockRange{at, end - at}, part})
		}
		at = end
	}
}

// leaveToFirst takes from each of parts the clocks of kind that an earlier part
// names too.
func (f *stagedFrame) leaveToFirst(parts map[int]*stagedPart, kind func(*OwedPart) *map[ClientID][]ClockRange) {
	spans := make(map[ClientID]ClockRange)
	for _, part := range parts {
		for client := range *kind(&part.OwedPart) {
			spans[client] = ClockRange{0, maxSafeInteger + 1}
		}
		*kind(&part.OwedPart) = make(map[ClientID][]ClockRange)
	}
	for client, named := range f.named(kind, spans) {
		for _, o := range firstOwners(named) {
			if part := parts[o.part]; part != nil {
				clocks := *kind(&part.OwedPart)
				clocks[client] = append(clocks[client], o.ClockRange)
			}
		}
	}
}

// divideStructs gives each part its structs of the frame, cut where a part's
// clocks or a waiting struct begin and end. It gives nobody the structs that wait.
func (f *stagedFrame) divideStructs(d *Doc, all map[ClientID][]*Item, own *stagedPart, part func(int) *stagedPart) error {
	const queue = -1
	f.parked = make(map[ClientID][]ClockRange)
	f.queued, f.repeats, f.shared = make(map[ClientID][]ClockRange), make(map[ClientID][]ClockRange), make(map[ClientID][]stagedPiece)
	spans := make(map[ClientID]ClockRange, len(all))
	for client, carried := range f.carried {
		if len(carried) > 0 {
			spans[client] = spanOf(carried)
		}
	}
	named := f.named(rangesOfPart, spans)
	for client, items := range all {
		below := []ClockRange{{0, d.store.NextClock(client)}}
		waiting := subtractRanges(d.waitingNear(client, spans[client]), below)
		if repeated := intersectRanges(f.carried[client], waiting); len(repeated) > 0 {
			f.queued[client] = repeated
		}
		var owners []owedAt
		for _, r := range waiting {
			owners = append(owners, owedAt{r, queue})
		}
		taken := mergeRanges(slices.Concat(below, waiting))
		for _, o := range firstOwners(named[client]) {
			for _, r := range clocksOutside(o.ClockRange, taken) {
				owners = append(owners, owedAt{r, o.part})
			}
		}
		if len(owners) == 0 {
			own.items[client] = items
			continue
		}
		slices.SortFunc(owners, func(a, b owedAt) int { return cmp.Compare(a.Clock, b.Clock) })
		edges := make([]uint64, 0, 2*len(owners))
		for _, o := range owners {
			edges = append(edges, o.Clock, o.end())
		}
		wholes := f.structs[client]
		for _, whole := range wholes {
			if len(clocksNear(whole, waiting)) > 0 {
				f.repeats[client] = append(f.repeats[client], whole)
			}
		}
		for _, item := range items {
			if splitsPair(item, edges) {
				return wrapUpdateErr(errSplitPair)
			}
		}
		for _, item := range cutItems(items, edges) {
			clocks := clocksIn(item)
			for len(owners) > 0 && owners[0].end() <= clocks.Clock {
				owners = owners[1:]
			}
			to := own
			if len(owners) > 0 && owners[0].Clock <= clocks.Clock {
				to = nil
				if owners[0].part != queue {
					to = part(owners[0].part)
				}
			}
			if to != nil {
				to.items[client] = append(to.items[client], item)
			}
			for len(wholes) > 1 && wholes[0].end() <= clocks.Clock {
				wholes = wholes[1:]
			}
			if wholes[0].Len > clocks.Len {
				f.shared[client] = append(f.shared[client], stagedPiece{clocks, to})
			}
		}
	}
	return nil
}

func (f *stagedFrame) divideDeletes(deletes DeleteSet, own *stagedPart, part func(int) *stagedPart) {
	f.sharedDeletes = make(map[ClientID][]stagedPiece)
	if len(deletes.clients) == 0 {
		return
	}
	merged, spans := make(map[ClientID][]ClockRange), make(map[ClientID]ClockRange)
	for client, ranges := range deletes.clients {
		if merged[client] = mergeRanges(clockRangesOf(ranges)); len(merged[client]) > 0 {
			spans[client] = spanOf(merged[client])
		}
	}
	named := f.named(deletesOfPart, spans)
	for _, client := range deletes.orderedClients() {
		owners := firstOwners(named[client])
		for _, whole := range merged[client] {
			var pieces []stagedPiece
			give := func(from, to uint64, p *stagedPart) {
				if from == to {
					return
				}
				if len(p.brings[client]) == 0 {
					p.order = append(p.order, client)
				}
				r := ClockRange{from, to - from}
				p.brings[client] = append(p.brings[client], r)
				pieces = append(pieces, stagedPiece{r, p})
			}
			for len(owners) > 0 && owners[0].end() <= whole.Clock {
				owners = owners[1:]
			}
			at := whole.Clock
			for _, o := range owners {
				if o.Clock >= whole.end() {
					break
				}
				start, end := max(o.Clock, at), min(o.end(), whole.end())
				give(at, start, own)
				give(start, end, part(o.part))
				at = end
			}
			give(at, whole.end(), own)
			if len(pieces) > 1 {
				f.sharedDeletes[client] = append(f.sharedDeletes[client], pieces...)
			}
		}
	}
}

// keepRest leaves p what plan, which has committed, left of it. What the commit
// was given does not go in again, also where a landing has refused it since.
func (p *stagedPart) keepRest(plan *stagedPlan) {
	p.items, p.brings = make(map[ClientID][]*Item), plan.rest
	if plan.left != nil {
		p.items = maps.Clone(plan.left.clients)
	}
	if !p.own {
		p.Deletes = plan.owes
	}
}

// refresh readies p's structs for another transaction. It drops what a commit has
// stored, which is the document's now, and what waits in the queue, which is the
// message's that brought it. Every other struct looks for its parent again. A
// commit can have collected the one that the decoder found. A root that the
// decoder made is gone from a document that took the frame back, and is another
// once a caller has opened it.
func (p *stagedPart) refresh(d *Doc) error {
	for client, items := range p.items {
		below := []ClockRange{{0, d.store.NextClock(client)}}
		var left []*Item
		for _, item := range items {
			clocks := clocksIn(item)
			if clocks.end() <= below[0].Len {
				continue
			}
			waiting := subtractRanges(d.waitingNear(client, clocks), below)
			var edges []uint64
			if !p.own && clocks.Clock < below[0].Len {
				// An owed part has no clock that the document holds (divideStructs). An item
				// that continues collected clocks is refused, and one cut from it is collected.
				edges = append(edges, below[0].Len)
			}
			if len(waiting)+len(edges) == 0 {
				left = append(left, item)
				continue
			}
			for _, r := range waiting {
				edges = append(edges, r.Clock, r.end())
			}
			if splitsPair(item, edges) {
				return wrapUpdateErr(errSplitPair)
			}
			for _, piece := range cutItems([]*Item{item}, edges) {
				if len(clocksNear(clocksIn(piece), waiting)) == 0 && clocksIn(piece).end() > below[0].Len {
					left = append(left, piece)
				}
			}
		}
		for _, item := range left {
			findParentAgain(d, item)
		}
		if len(left) == 0 {
			delete(p.items, client)
		} else {
			p.items[client] = left
		}
	}
	return nil
}

func findParentAgain(d *Doc, it *Item) {
	switch {
	case it.Parent == nil || it.Deleted:
	case it.Origin != nil || it.OriginRight != nil:
		it.Parent = nil
	case it.Parent.item != nil:
		id := it.Parent.item.ID
		it.Parent, it.parentID = nil, &id
	default:
		noteRootName(d, it.Parent.name)
		it.Parent = d.getOrCreateType(it.Parent.name)
	}
}

// look plans part as the document stands in this transaction.
func (f *stagedFrame) look(txn *Transaction, part *stagedPart) error {
	if part.looked == f.takes {
		return nil
	}
	if part.looked > 0 {
		if f.commits > 0 {
			f.reads -= part.size
		}
		if f.reads < 0 {
			return ErrStagedReads
		}
		if err := part.refresh(txn.doc); err != nil {
			return err
		}
	}
	plan, err := f.plan(txn, part)
	if err != nil {
		return err
	}
	part.plan, part.looked = plan, f.takes
	if !plan.lacks() {
		if f.lacking[part] {
			delete(f.lacking, part)
			f.needs.set(part.at, noRoomFits, noRoomFits)
		}
		return nil
	}
	f.lacking[part] = true
	f.needs.set(part.at, plan.slots, plan.deleteSlots)
	if plan.behindHeld {
		f.beside = append(f.beside, part)
	}
	if part.waits == nil {
		part.waits = make(map[ID]bool)
	}
	for _, id := range plan.waits {
		if !part.waits[id] {
			part.waits[id] = true
			addWaiter(f.waits, id.Client, id.Clock, part)
		}
	}
	return nil
}

func (f *stagedFrame) lookAtAll(txn *Transaction) error {
	f.due, f.needs = nil, newRoomNeeds(len(f.parts))
	f.lacking, f.waits = make(map[*stagedPart]bool), make(map[ClientID]waiterQueue[*stagedPart])
	f.apart = f.waitApart(txn.doc)
	for _, part := range f.parts {
		part.waits = nil
		if err := f.look(txn, part); err != nil {
			return err
		}
		part.due = false
		if part.plan.goes {
			f.try(part)
		}
	}
	return nil
}

// try has choose look at part again, in the order of the parts.
func (f *stagedFrame) try(part *stagedPart) {
	if !part.due {
		part.due = true
		f.due.push(waiter[*stagedPart]{uint64(part.at), part})
	}
}

// tryArrived tries each part that lacks something and that waits for a clock that
// s has by now.
func (f *stagedFrame) tryArrived(s *StructStore) {
	if len(f.waits) == 0 || f.appended == s.appended {
		return
	}
	f.appended = s.appended
	arrived := func(client ClientID) {
		waits := f.waits[client]
		for len(waits) > 0 && waits[0].clock < s.NextClock(client) {
			if part := waits.pop().of; f.lacking[part] {
				f.try(part)
			}
		}
		if f.waits[client] = waits; len(waits) == 0 {
			delete(f.waits, client)
		}
	}
	if len(f.waits) <= len(s.clients) {
		for client := range f.waits {
			arrived(client)
		}
		return
	}
	for client := range s.clients {
		if _, waited := f.waits[client]; waited {
			arrived(client)
		}
	}
}

// tryLacking tries each part that lacks something and can have become ready: a
// clock that it waits for has arrived, or what waits now is what its own structs or
// deletions continue.
func (f *stagedFrame) tryLacking(s *StructStore) {
	f.tryArrived(s)
	for _, part := range f.beside {
		if f.lacking[part] {
			f.try(part)
		}
	}
	f.beside = f.beside[:0]
}

// nextDue is the first part, in the order of the parts, that can have become ready
// or that the queues have room for. It is nil where there is none.
func (f *stagedFrame) nextDue() *stagedPart {
	at, vain := f.needs.first(f.room, f.deleteRoom)
	f.reads -= vain
	if len(f.due) > 0 && (at < 0 || f.due[0].clock <= uint64(at)) {
		part := f.due.pop().of
		part.due = false
		return part
	}
	if at < 0 {
		return nil
	}
	return f.parts[at]
}

// roomNeeds is how much room each part that lacks something needs in the two
// queues, as a tree of the least of each. A landing leaves room for one part of
// very many, and that one must be found without a look at the others.
type roomNeeds struct {
	leaves         int
	slots, deletes []int
}

// noRoomFits is what a part needs that no room makes go.
const noRoomFits = math.MaxInt

func newRoomNeeds(parts int) *roomNeeds {
	leaves := 1
	for leaves < parts {
		leaves *= 2
	}
	none := slices.Repeat([]int{noRoomFits}, 2*leaves)
	return &roomNeeds{leaves, none, slices.Clone(none)}
}

func (n *roomNeeds) set(at, slots, deletes int) {
	i := n.leaves + at
	n.slots[i], n.deletes[i] = slots, deletes
	for i /= 2; i > 0; i /= 2 {
		n.slots[i], n.deletes[i] = min(n.slots[2*i], n.slots[2*i+1]), min(n.deletes[2*i], n.deletes[2*i+1])
	}
}

// first is the first part that has room for both, or -1. vain is how many nodes of
// the tree it went into for nothing, since the least of each kind there is of
// different parts. Without those it reads only the way down to the part.
func (n *roomNeeds) first(room, deleteRoom int) (at, vain int) {
	room, deleteRoom = min(room, noRoomFits-1), min(deleteRoom, noRoomFits-1)
	var find func(i int) int
	find = func(i int) int {
		switch {
		case n.slots[i] > room || n.deletes[i] > deleteRoom:
			return -1
		case i >= n.leaves:
			return i - n.leaves
		}
		for _, half := range []int{2 * i, 2*i + 1} {
			if at := find(half); at >= 0 {
				return at
			}
		}
		vain++
		return -1
	}
	return find(1), vain
}

// choose is the plan of the part that the transaction applies: the first that
// commits something, and else, where the frame leaves no rest, the first that the
// caller must be told of. It is ErrPendingCap where nothing can go and something
// has no room.
func (f *stagedFrame) choose(txn *Transaction) (*stagedPlan, error) {
	var now *stagedPlan
	for now == nil {
		part := f.nextDue()
		if part == nil {
			break
		}
		if err := f.look(txn, part); err != nil {
			return nil, err
		}
		if part.plan.goes {
			now = part.plan
		}
	}
	if now == nil && len(f.lacking) > 0 {
		return nil, ErrPendingCap
	}
	if !f.swept && len(f.due)+len(f.lacking) == 0 {
		f.swept = true
		if err := f.findSettled(txn, now); err != nil {
			return nil, err
		}
	}
	for now == nil && len(f.settling) > 0 {
		part := f.settling[0]
		f.settling = f.settling[1:]
		if err := f.look(txn, part); err != nil {
			return nil, err
		}
		if part.plan.settles {
			now = part.plan
		}
	}
	if now == nil {
		own := f.parts[len(f.parts)-1]
		if err := f.look(txn, own); err != nil {
			return nil, err
		}
		now = own.plan
	}
	return now, nil
}

// findSettled finds the owed parts that the document has come to hold without the
// frame. It reads every owed part, so it runs only where nothing else of the frame
// can go, and again only after a commit that gave the document something.
func (f *stagedFrame) findSettled(txn *Transaction, now *stagedPlan) error {
	f.settling = nil
	brought := f.parts
	for given := range f.given {
		if part := brought[0]; part.given == given {
			brought = brought[1:]
			if part.told || now != nil && now.part == part {
				continue
			}
			if err := f.look(txn, part); err != nil {
				return err
			}
			switch {
			case part.plan.goes:
				f.try(part)
			case part.plan.settles:
				f.settling = append(f.settling, part)
			}
			continue
		}
		part := f.whole[given]
		if owed := &f.given[given]; part == nil && txn.doc.holdsPart(owed, txn.apply.noPendingRetry) {
			part = &stagedPart{given: given, OwedPart: OwedPart{ID: owed.ID, Ranges: make(map[ClientID][]ClockRange), Deletes: make(map[ClientID][]ClockRange)}}
			for client, ranges := range owed.Ranges {
				part.Ranges[client] = mergeRanges(clampRanges(ranges))
			}
			for client, ranges := range owed.Deletes {
				part.Deletes[client] = mergeRanges(clampRanges(ranges))
			}
			if f.whole == nil {
				f.whole = make(map[int]*stagedPart)
			}
			f.whole[given] = part
		}
		if part != nil && !part.told {
			f.settling = append(f.settling, part)
		}
	}
	return nil
}

// settlesPart reports whether the document has come to hold an owed part that the
// caller was not told of. It is findSettled's question between two transactions.
func (f *stagedFrame) settlesPart(d *Doc) bool {
	brought := f.parts
	for given := range f.given {
		part := f.whole[given]
		if brought[0].given == given {
			part, brought = brought[0], brought[1:]
		}
		if (part == nil || !part.told && !f.lacking[part]) && d.holdsPart(&f.given[given], false) {
			return true
		}
	}
	return false
}

// holdsPart reports whether the document has every clock that part names in its
// store or its guarded queue, and keeps every deletion for its owner.
func (d *Doc) holdsPart(part *OwedPart, undrained bool) bool {
	for client, ranges := range part.Deletes {
		for _, r := range ranges {
			if !d.deletionWaits(client, clampRange(r), undrained) {
				return false
			}
		}
	}
	for client, ranges := range part.Ranges {
		for _, r := range ranges {
			if !d.holdsClocks(client, clampRange(r)) {
				return false
			}
		}
	}
	return true
}

// deletionWaits reports whether the document keeps the deletion r for its owner.
// undrained is whether it can still keep one whose target has arrived.
func (d *Doc) deletionWaits(client ClientID, r ClockRange, undrained bool) bool {
	if r.Len == 0 {
		return true
	}
	if undrained && r.Clock < d.store.NextClock(client) {
		return false
	}
	parked := d.store.pendingDs.clients[client]
	at := sort.Search(len(parked), func(i int) bool { return ClockRange(parked[i]).end() > r.Clock })
	return at < len(parked) && parked[at].Clock <= r.Clock && r.end() <= ClockRange(parked[at]).end()
}

func (d *Doc) holdsClocks(client ClientID, r ClockRange) bool {
	from := max(r.Clock, d.store.NextClock(client))
	if from >= r.end() {
		return true
	}
	if d.guarded == nil {
		return false
	}
	items := d.guarded.clients[client]
	at := sort.Search(len(items), func(i int) bool { return clocksIn(items[i]).end() > from })
	for ; at < len(items) && items[at].ID.Clock <= from; at++ {
		if from = clocksIn(items[at]).end(); from >= r.end() {
			return true
		}
	}
	return false
}

// itemsNear is the structs of client in q that overlap r.
func (q *guardedQueue) itemsNear(client ClientID, r ClockRange) []*Item {
	if q == nil {
		return nil
	}
	items := q.clients[client]
	from := sort.Search(len(items), func(i int) bool { return clocksIn(items[i]).end() > r.Clock })
	to := from
	for to < len(items) && items[to].ID.Clock < r.end() {
		to++
	}
	return items[from:to]
}

// waitingNear is the clocks of the structs of client that wait in the guarded
// queue and overlap r.
func (d *Doc) waitingNear(client ClientID, r ClockRange) []ClockRange {
	near := d.guarded.itemsNear(client, r)
	if len(near) == 0 {
		return nil
	}
	return mergeRanges(clocksOf(near))
}

// clocksMissing is ranges, which are in order, without the clocks of client that d
// holds in its store or its guarded queue.
func (d *Doc) clocksMissing(client ClientID, ranges []ClockRange) []ClockRange {
	ahead := subtractRanges(ranges, []ClockRange{{0, d.store.NextClock(client)}})
	missing := make([]ClockRange, 0, len(ahead))
	for _, r := range ahead {
		missing = append(missing, subtractRanges([]ClockRange{r}, d.waitingNear(client, r))...)
	}
	return missing
}

// noteParked follows what the commit of now had wait. Another part's structs or
// deletions can join it, and then need no room of their own.
func (f *stagedFrame) noteParked(now *stagedPlan) {
	if now.parks != nil {
		f.apart = 0
		for client, items := range now.parks.clients {
			f.parked[client] = append(f.parked[client], clocksOf(items)...)
			for _, item := range items {
				if f.noteBeside(f.shared[client], clocksIn(item)) {
					f.repeat(client, item.ID.Clock)
				}
			}
		}
	}
	for client, ranges := range now.delays {
		for _, r := range ranges {
			f.noteBeside(f.sharedDeletes[client], r)
		}
	}
}

// noteBeside notes the parts of the pieces that r overlaps or touches, and reports
// whether there are any.
func (f *stagedFrame) noteBeside(pieces []stagedPiece, r ClockRange) bool {
	at := sort.Search(len(pieces), func(i int) bool { return pieces[i].end() >= r.Clock })
	found := false
	for ; at < len(pieces) && pieces[at].Clock <= r.end(); at++ {
		found = true
		if pieces[at].part != nil {
			f.beside = append(f.beside, pieces[at].part)
		}
	}
	return found
}

// repeat adds the sender's struct that has clock to those that overlap the queue.
func (f *stagedFrame) repeat(client ClientID, clock uint64) {
	wholes, repeats := f.structs[client], f.repeats[client]
	whole := wholes[sort.Search(len(wholes), func(i int) bool { return wholes[i].end() > clock })]
	at := sort.Search(len(repeats), func(i int) bool { return repeats[i].Clock >= whole.Clock })
	if at == len(repeats) || repeats[at].Clock != whole.Clock {
		f.repeats[client] = slices.Insert(repeats, at, whole)
	}
}

// waitApart is how many structs of the queue the frame's own structs would join to
// others.
func (f *stagedFrame) waitApart(d *Doc) int {
	n := 0
	for client, spans := range f.repeats {
		for _, span := range spans {
			near := d.guarded.itemsNear(client, span)
			run, _ := joinContinuing(near, []ClockRange{span})
			n += len(near) - len(run)
		}
	}
	return n
}

// slots is the least room that left needs in the guarded queue. A struct that joins
// one that waits needs none.
func (f *stagedFrame) slots(d *Doc, left *guardedQueue) int {
	if left == nil {
		return 0
	}
	if len(f.repeats) == 0 {
		return left.count
	}
	n := left.count - f.apart
	for client, items := range left.clients {
		spans := f.repeats[client]
		if len(spans) == 0 {
			continue
		}
		joins := func(left, right *Item) bool {
			return coversClocks(spans, right.ID.Clock-1, right.ID.Clock+1) && continuesStruct(left, right)
		}
		for i, item := range items {
			clocks := clocksIn(item)
			near := d.guarded.itemsNear(client, ClockRange{max(clocks.Clock, 1) - 1, clocks.Len + 2})
			if i > 0 && joins(items[i-1], item) {
				n--
			}
			for _, other := range near {
				if other.ID.Clock < clocks.Clock && joins(other, item) || other.ID.Clock > clocks.Clock && joins(item, other) {
					n--
				}
			}
		}
	}
	return n
}

// deletesTouching is those of parked, which are in order and apart, that overlap
// or touch r.
func deletesTouching(parked []DeleteRange, r ClockRange) []DeleteRange {
	from := sort.Search(len(parked), func(i int) bool { return ClockRange(parked[i]).end() >= r.Clock })
	parked = parked[from:]
	return parked[:sort.Search(len(parked), func(i int) bool { return parked[i].Clock > r.end() })]
}

// deleteSlots is the least room that later needs among the parked deletions once
// ready is in the document. A range that joins others needs none, and those that
// ready lets go leave theirs.
func deleteSlots(store *StructStore, ready *guardedQueue, later map[ClientID][]ClockRange, reach func(ClientID) uint64) int {
	n := countRanges(later)
	if n == 0 || store.pendingDsRanges == 0 {
		return n
	}
	for client, ranges := range later {
		for _, r := range ranges {
			n -= len(deletesTouching(store.pendingDs.clients[client], r))
		}
	}
	if ready != nil {
		for client := range ready.clients {
			parked := store.pendingDs.clients[client]
			n -= sort.Search(len(parked), func(i int) bool { return parked[i].Clock >= reach(client) })
		}
	}
	return n
}
