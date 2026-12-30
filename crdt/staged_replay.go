package crdt

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
)

// OwedPart is the clocks of one message that a document did not keep, as the
// caller stores them to know the message again when a sender repeats it
// (Doc.SetStagedReplay). They stay the message's whatever content, place or kind
// a later frame brings for them: the document kept nothing to compare it with.
type OwedPart struct {
	// ID is the caller's name for the message. The library only hands it back.
	ID any
	// Ranges is the clocks of the message's structs. ApplyView.FrameRest gives
	// them in order, with those that follow each other joined.
	Ranges map[ClientID][]ClockRange
	// Deletes is the clocks that the message deletes and whose deletion the
	// document did not keep.
	Deletes map[ClientID][]ClockRange
}

// SetStagedReplay makes a judged apply replay a frame in stages where the frame
// repeats structs that wait in the guarded queue. It needs SetGuardedParking,
// and does nothing for an origin that SetJudgedOrigins leaves out.
//
// A sender that connects again repeats all that it has not seen acknowledged. Of
// such a frame, the clocks that wait in the queue stay there with the bytes that
// arrived first, and belong to the message that brought them. A deletion that
// waits stays its first owner's too (SetDeleteOwners). Only the rest is the
// frame's own.
//
// Where the frame's own structs that must wait have no room, what can go is
// applied, checked and committed alone. The observers of that commit run, and
// what it made ready lands, each message with its own check. Then the rest is
// tried again, for as long as a clock that it waits for has arrived. This is only
// for a rest that waits for what the frame repeats. The document's cap is read
// first as if the frame's repeats were applied, and any other frame that has no
// room is refused with ErrPendingCap and changes nothing, as it is without this
// setting. So is one whose first part would change nothing, unless
// SetGuardedRetry makes room for it.
//
// Where a rest is left, the apply returns a PartialApplyError. The check of the
// part is told how much is left (ApplyView.FramePart, ApplyView.FrameRest). A
// caller that cannot store it refuses the part in the check: that error is the
// apply's where no part has committed, and else PartialApplyError.Err. The
// library keeps no part of the rest. A commit that leaves one has a log row whose
// Update or Guarded is not empty.
//
// owed is asked once for each frame, under the document's write lock, for what
// the caller has stored for origin, oldest first. It must not call the document.
// A clock that two parts name is the first one's. The library keeps none of the
// slices and maps that it is given.
//
// What the frame brings for the clocks of an owed part is that part's, and has a
// commit of its own, whose FramePart.ID is the part's. What no part names goes
// last, with a nil ID. A part that the document has come to hold without the
// frame has a commit too, which changes nothing and leaves nothing, once the
// frame leaves no rest: its log row has an empty Update.
//
// Each commit is an apply of its own to every callback and report of the
// document. But the frame is decoded once, and its commits together stay within
// the scans and the ApplyBudget that the first of them was allowed. What is
// decoded and not applied is held until the apply returns.
//
// Nil removes the callback. It takes the document's write lock.
func (d *Doc) SetStagedReplay(owed func(origin any) []OwedPart) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stagedReplay = owed
}

// SetGuardedRetry lets a frame that a document replays in stages
// (SetStagedReplay) offer the messages that wait for landing once more.
//
// A message whose landing did not stand stays in the guarded queue, and nothing
// offers it again until a clock that a guarded struct waits for arrives
// (HeldMessagesError). The document has all that the message depends on, so its
// sender has no such clock to bring and can only repeat it.
//
// retry is asked for a frame that repeats such a message, also where the queue has
// room for the rest of the frame or holds all of it already. It is asked before
// anything of the frame is checked or committed, at most once for each apply. If
// it answers true, what waits is offered as ApplyGuardedUpdateV1 with an empty
// update offers it: outside the document's lock, with its own check, commit and
// *GuardedLanding origin. The offer is of every waiting message that has all it
// depends on, not only of those that the frame repeats. Then the frame is applied,
// in the same call and with its own origin. If the message still waits, the frame
// gets the answer that it gets without a retry.
//
// A panic of the landing is the apply's. Nothing of the frame has gone then, not
// even what could have committed or waited without the retry.
//
// progress starts at zero with the document and grows whenever something leaves
// the guarded queue: it landed, it was refused, or another update supplied its
// clocks. Only a difference has a meaning, since one transaction can add more than
// one. A landing that did not stand does not move it, and neither does a change of
// the text or a struct that begins to wait.
//
// The library does not remember a retry that did not help. The caller must, or
// each repeat of the frame costs a check. For one sender it answers true again
// once progress has moved, or once that sender has connected again, since a check
// can have failed for a reason that the document does not show.
//
// retry runs under the document's write lock and must not call the document. Nil
// removes it. SetGuardedRetry takes the document's write lock.
func (d *Doc) SetGuardedRetry(retry func(origin any, progress uint64) bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.guardedRetry = retry
}

// FramePart is the part of a frame that one commit is of (Doc.SetStagedReplay).
type FramePart struct {
	// ID is the OwedPart's, or nil for what is the frame's own message. A frame
	// can have several commits with one ID.
	ID any
	// Index is how many commits the frame had made before this one.
	Index int
	// Guarded is the clocks of the part that wait in the guarded queue from this
	// commit on. LoggedUpdate.Guarded can carry more: a struct that continues one
	// that waited, as the sender's single struct did, joins it in its slot, and
	// the clocks of the older one are still its own message's.
	Guarded map[ClientID][]ClockRange
	// Ranges and Deletes are how many ranges ApplyView.FrameRest has of each. A
	// deletion that waits in the document is in neither.
	Ranges, Deletes int
}

// FramePart is the part of a frame that an apply check judges or a commit note
// is of. It is false in any other view, for a guarded landing, and on a document
// that does not replay in stages. It panics once the view's callback has
// returned.
func (v *ApplyView) FramePart() (FramePart, bool) {
	plan := v.stagedPlan()
	if plan == nil {
		return FramePart{}, false
	}
	d := v.liveDoc()
	return FramePart{
		ID:      plan.part.ID,
		Index:   plan.index,
		Guarded: plan.parks.clocksPast(d.store),
		Ranges:  countRanges(plan.owedRanges(d)),
		Deletes: countRanges(plan.owes),
	}, true
}

// FrameRest is what the document does not keep of the message that FramePart
// names once the part commits: what the caller must store to know it again. It
// has no Ranges and no Deletes where the message is complete. The caller may keep
// it. It is empty where FramePart is false, and panics once the view's callback
// has returned.
func (v *ApplyView) FrameRest() OwedPart {
	plan := v.stagedPlan()
	if plan == nil {
		return OwedPart{}
	}
	return OwedPart{ID: plan.part.ID, Ranges: plan.owedRanges(v.liveDoc()), Deletes: cloneRanges(plan.owes)}
}

func countRanges(ranges map[ClientID][]ClockRange) int {
	n := 0
	for _, r := range ranges {
		n += len(r)
	}
	return n
}

// PartialApplyError is what an apply returns on a document that replays in
// stages (Doc.SetStagedReplay) once a part of the frame has committed and the
// document does not keep all of the rest. What has committed stands, with its
// observers, its notes and its log rows.
//
// It is no refusal of the frame and not the pending cap's: errors.Is matches it
// with neither ErrInvalidUpdate nor ErrPendingCap, and errors.As finds nothing
// inside it. A caller must not acknowledge the frame. A resend of it brings the
// rest again.
type PartialApplyError struct {
	// Rest is the struct clocks of the frame that the document does not keep, with
	// those of a message that waited and was refused as it landed.
	Rest map[ClientID][]ClockRange
	// Deletes is the clocks whose deletion it does not keep. Some can be deleted
	// already.
	Deletes map[ClientID][]ClockRange
	// Err is why the call stopped: the error of the part that was refused, or one
	// that wraps ErrApplyCheckDrain where a drain was refused. It is nil where the
	// rest only has no room, or was a message's that was refused as it landed.
	Err error
	// Panic is what a check, a note or an observer panicked with after a part had
	// committed. It is returned rather than raised, so that a caller that recovers
	// cannot take the frame for one that was applied whole.
	Panic any
}

// Error says what stopped the apply.
func (e *PartialApplyError) Error() string {
	why := errors.New("the document has no room for the rest, or refused it as it landed")
	switch {
	case e.Panic != nil:
		why = fmt.Errorf("panic: %v", e.Panic)
	case e.Err != nil:
		why = e.Err
	}
	return fmt.Sprintf("crdt: a part of the update was applied and the rest is not kept: %v", why)
}

func (v *ApplyView) stagedPlan() *stagedPlan {
	v.liveDoc()
	txn := v.state.txn.Load()
	if txn == nil || txn.frame == nil || !v.state.checking && !v.state.noting {
		return nil
	}
	return txn.frame.now
}

// stagedFrame is one judged frame over the transactions it takes.
type stagedFrame struct {
	owed  func(origin any) []OwedPart
	retry func(origin any, progress uint64) bool
	// retried is whether retry was asked.
	retried bool
	// parts is the owed parts in the caller's order and then the frame's own
	// message, once the first transaction has asked for them.
	parts []*stagedPart
	// owners is the clocks of every owed part by client, in order, and claimed the
	// clocks whose deletion is an owed part's.
	owners  map[ClientID][]owedAt
	claimed map[ClientID][]ClockRange
	// queued is the clocks of the frame that waited in the guarded queue when it
	// arrived. They stay their own message's, also once a landing refuses them.
	queued map[ClientID][]ClockRange

	// items is the frame's structs, cut where the last transaction cut them and
	// without those that a commit has stored, and structs the clocks of each as the
	// sender wrote it. structs is nil until a transaction has decoded the frame.
	items   map[ClientID][]*Item
	structs map[ClientID][]ClockRange
	deletes DeleteSet
	// carried is structs with those that follow each other joined, and repeats
	// those of structs that overlap the guarded queue.
	carried, repeats map[ClientID][]ClockRange
	// plans is what the last transaction that got as far as choosing knew of each
	// part. now is the one it chose, nil until it has.
	plans []*stagedPlan
	now   *stagedPlan

	commits int
	// charged is what the first transaction was charged for the parts of the frame
	// that it did not apply.
	charged struct{ structs, bytes int }
	// tally is that of the last transaction. split and scans are what the document
	// allowed the first one, split less what has been used, and negative and zero
	// for no limit. scanned is the scans used, and ownScans those of the last
	// transaction before its drain.
	tally    *applyTally
	split    int
	scans    int
	scanned  int
	ownScans int
	// decoded is what a transaction decoded that was taken back for a retry of the
	// queue, for the report of the next.
	decoded int
	// relays keeps in landed an update of each commit of a frame that takes more
	// than one, for a caller that forwards what landed.
	relays bool
	landed [][]byte
}

type stagedPart struct {
	OwedPart
	own bool
	// told is whether a commit of the frame left nothing of the part.
	told bool
}

type owedAt struct {
	ClockRange
	part int
}

// stagedPlan is what a transaction would do with one part of the frame.
type stagedPlan struct {
	part  *stagedPart
	index int
	// novel is the part's structs in this frame that the document holds nowhere.
	novel *guardedQueue
	// structs and deletes are what the apply is given, and parks what of structs
	// waits then.
	structs []*Item
	deletes DeleteSet
	parks   *guardedQueue
	// left and rest are what of the frame the document would not keep, and owes
	// the deletions of the whole message that it would still be owed.
	left       *guardedQueue
	rest, owes map[ClientID][]ClockRange
	waits      []ID
	// live is whether deletes deletes something.
	live bool
	// goes is whether the plan commits something. settles is whether it only
	// tells the caller that the document has come to hold what the part was owed.
	goes, settles bool
	done          bool
}

func (p *stagedPlan) lacks() bool { return p.left != nil || len(p.rest) > 0 }

// untried reports whether p has a commit to make that no transaction has made.
func (p *stagedPlan) untried() bool { return !p.done && (p.goes || p.settles) }

// complete reports whether the caller has nothing more to store for p's part.
func (p *stagedPlan) complete(d *Doc) bool { return len(p.owes) == 0 && len(p.owedRanges(d)) == 0 }

// newStagedFrame is nil for a document that does not replay in stages.
func (d *Doc) newStagedFrame() *stagedFrame {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.stagedReplay == nil {
		return nil
	}
	return &stagedFrame{owed: d.stagedReplay, retry: d.guardedRetry}
}

// stagedApply is txn's frame, or nil for an apply whose structs do not wait in
// the guarded queue.
func (txn *Transaction) stagedApply() *stagedFrame {
	if txn.frame == nil || !txn.doc.guardsApply(txn) {
		return nil
	}
	return txn.frame
}

// settles reports whether the caller must be told of f's commit although it
// changes nothing.
func (f *stagedFrame) settles() bool { return f != nil && f.now != nil && f.now.settles }

// errOfferGuarded takes a transaction back so that the messages that wait are
// offered before the frame is tried again. No apply returns it.
var errOfferGuarded = errors.New("the messages that wait are offered first")

// run applies a frame in one transaction after another until nothing of it is
// left or nothing more can go. apply decodes the frame and applies it, in the
// first; the others are given what is left of it (take). The first can be taken
// back for one retry of the queue (SetGuardedRetry). Each other one that is not
// the last commits something of the frame, and each after it needs a part that was
// ready or a clock that has arrived since, so the frame's own structs and the
// queue's messages bound them.
func (f *stagedFrame) run(d *Doc, origin any, options applyOptions, apply func(*Transaction) error) error {
	var drain error
	for {
		panicked, err := f.attempt(d, origin, options, apply)
		stands := err == nil || errors.Is(err, ErrApplyCheckDrain)
		switch {
		case panicked != nil && (f.commits == 0 || !f.incomplete() && len(f.refused(d)) == 0):
			panic(panicked)
		case panicked != nil:
			return f.partial(d, nil, panicked)
		case errors.Is(err, errOfferGuarded):
			continue
		case !stands && f.commits == 0:
			return err
		case !stands && errors.Is(err, ErrPendingCap) && !errors.Is(err, ErrApplyCheck):
			return f.partial(d, drain, nil)
		case !stands:
			return f.partial(d, err, nil)
		case f.now == nil && f.structs != nil && f.commits == 0:
			return ErrPendingCap
		case f.now == nil && f.structs != nil:
			return f.partial(d, drain, nil)
		}
		if drain == nil {
			drain = err
		}
		switch {
		case !f.incomplete() && (f.commits == 0 || len(f.refused(d)) == 0):
			return drain
		case !f.goesOn(d):
			return f.partial(d, drain, nil)
		}
	}
}

func (f *stagedFrame) attempt(d *Doc, origin any, options applyOptions, apply func(*Transaction) error) (panicked any, err error) {
	f.now = nil
	var piece []byte
	returned := false
	defer func() {
		if !returned {
			panicked = recover()
		}
		if piece != nil {
			f.landed = append(f.landed, piece)
		}
	}()
	d.Transact(func(txn *Transaction) {
		txn.Local = false
		txn.frame, txn.apply = f, options
		if f.structs == nil {
			err = apply(txn)
		} else {
			err = applyV1Txn(txn, []byte{0, 0})
		}
		f.spend(txn)
		if err == nil || errors.Is(err, ErrApplyCheckDrain) {
			f.stands(d)
		}
		if errors.Is(err, errOfferGuarded) {
			f.decoded = f.tally.decoded
			d.guarded.force = true
		}
		if f.relays && (err != nil || f.commits > 1 || f.incomplete() || len(f.queued) > 0) {
			txn.landed = &piece
		}
	}, origin)
	returned = true
	return nil, err
}

// stands records that what the transaction applied of f stays.
func (f *stagedFrame) stands(d *Doc) {
	if f.now == nil {
		// The document no longer guards what f parks. So all of f went in, or, where
		// an earlier transaction had decoded it, nothing more of it did.
		if f.structs == nil {
			f.plans = nil
		}
		return
	}
	f.now.done, f.now.part.told = true, f.now.complete(d)
	if f.now.goes || f.now.settles {
		f.commits++
	}
}

// incomplete reports whether the document did not keep some of the frame, or was
// not yet given it.
func (f *stagedFrame) incomplete() bool {
	return slices.ContainsFunc(f.plans, func(p *stagedPlan) bool { return p.lacks() || p.untried() })
}

// goesOn reports whether another transaction can apply more of the frame.
func (f *stagedFrame) goesOn(d *Doc) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return slices.ContainsFunc(f.plans, func(p *stagedPlan) bool {
		return p.untried() || p.lacks() && slices.ContainsFunc(p.waits, func(id ID) bool {
			return d.store.NextClock(id.Client) > id.Clock
		})
	})
}

// refused is the clocks of the frame that waited when it arrived and that the
// document holds no longer.
func (f *stagedFrame) refused(d *Doc) map[ClientID][]ClockRange {
	if len(f.queued) == 0 {
		return nil
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return f.refusedLocked(d)
}

func (f *stagedFrame) refusedLocked(d *Doc) map[ClientID][]ClockRange {
	refused := make(map[ClientID][]ClockRange)
	for client, clocks := range f.queued {
		if gone := subtractRanges(clocks, d.clocksHeld(client)); len(gone) > 0 {
			refused[client] = gone
		}
	}
	return refused
}

// repeatsStalled reports whether the frame repeats a message that waits although
// the document has all that it depends on, and that no landing is due for.
func (f *stagedFrame) repeatsStalled(d *Doc) bool {
	if len(f.queued) == 0 || d.guarded.ready(d.store) {
		return false
	}
	stalled, _ := d.guarded.withoutHeld(d.store).partitionReady(d.store)
	for client, clocks := range stalled.clocksPast(d.store) {
		if len(intersectRanges(clocks, f.queued[client])) > 0 {
			return true
		}
	}
	return false
}

func (f *stagedFrame) partial(d *Doc, err error, panicked any) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	partial := &PartialApplyError{Rest: f.refusedLocked(d), Deletes: make(map[ClientID][]ClockRange), Err: err, Panic: panicked}
	add := func(to, clocks map[ClientID][]ClockRange) {
		for client, ranges := range clocks {
			to[client] = mergeRanges(slices.Concat(to[client], ranges))
		}
	}
	for _, plan := range f.plans {
		structs := plan.left
		if !plan.done {
			structs = plan.novel
			if plan.live || plan.goes {
				for client, ranges := range plan.deletes.clients {
					add(partial.Deletes, map[ClientID][]ClockRange{client: clockRangesOf(ranges)})
				}
			}
		}
		add(partial.Rest, structs.clocksPast(d.store))
		add(partial.Deletes, plan.rest)
	}
	return partial
}

// relayed is the update of what f committed, for an apply that returns err.
func (f *stagedFrame) relayed(err error) ([]byte, error) {
	switch len(f.landed) {
	case 0:
		return nil, err
	case 1:
		return f.landed[0], err
	}
	landed, mergeErr := MergeUpdatesV1(f.landed...)
	if mergeErr != nil {
		return nil, errors.Join(err, mergeErr)
	}
	return landed, err
}

// take chooses the part of the frame that txn applies, and returns its structs
// and deletions. pending, group and deletes are the whole frame's, as the first
// transaction decoded them; a later one has none. room and deleteRoom are what
// the document's queues have left. It is ErrPendingCap where nothing of the frame
// can go and something of it has no room, and errOfferGuarded where the queue is
// to be offered first. It keeps neither list, since group can be on the decoder's
// stack.
func (f *stagedFrame) take(txn *Transaction, room, deleteRoom int, pending, group []*Item, deletes DeleteSet) ([]*Item, DeleteSet, error) {
	d := txn.doc
	first := f.structs == nil
	if first {
		f.keep(deletes, pending, group)
		f.ask(txn.Origin)
	} else {
		f.resume(d)
	}
	var now, settles *stagedPlan
	stuck := false
	plans := make([]*stagedPlan, 0, len(f.parts))
	structs, err := f.divide(d, first)
	if err != nil {
		return nil, DeleteSet{}, err
	}
	for i, part := range f.parts {
		plan, err := f.plan(txn, part, structs[i], f.deletes, room, deleteRoom)
		if err != nil {
			return nil, DeleteSet{}, err
		}
		plans = append(plans, plan)
		switch {
		case plan.goes && now == nil:
			now = plan
		case !plan.goes && plan.lacks():
			stuck = true
		case plan.settles && settles == nil:
			settles = plan
		}
	}
	f.plans = plans
	if f.retry != nil && !f.retried && f.commits == 0 && f.repeatsStalled(d) {
		f.retried = true
		retry := func(origin any) bool { return f.retry(origin, d.guardedProgress) }
		if askCaller("SetGuardedRetry", retry, txn.Origin) {
			return nil, DeleteSet{}, errOfferGuarded
		}
	}
	switch {
	case now != nil:
	case stuck:
		return nil, DeleteSet{}, ErrPendingCap
	case settles != nil:
		now = settles
	default:
		now = plans[len(plans)-1]
	}
	if f.commits == 0 {
		f.charge(txn, now)
	}
	if now.parks == nil && !now.lacks() && f.joins(d) {
		if err := parkGuarded(txn, nil); err != nil {
			return nil, DeleteSet{}, err
		}
		now.goes = true
	}
	now.index = f.commits
	f.now = now
	return now.structs, now.deletes, nil
}

// keep holds the frame's structs and deletions for the transactions after the
// first.
func (f *stagedFrame) keep(deletes DeleteSet, lists ...[]*Item) {
	f.deletes = deletes
	f.items = make(map[ClientID][]*Item)
	f.structs, f.carried = make(map[ClientID][]ClockRange), make(map[ClientID][]ClockRange)
	for _, list := range lists {
		for _, item := range list {
			f.items[item.ID.Client] = append(f.items[item.ID.Client], item)
		}
	}
	for client, items := range f.items {
		f.structs[client] = clocksOf(items)
		f.carried[client] = mergeRanges(f.structs[client])
	}
}

// resume readies what f holds for another transaction. It drops what a commit
// has stored, which is the document's now, and has every other struct look for
// its parent again, since a commit can have collected the one that the decoder
// found. A struct that waits in the queue is the queue's and stays as it is.
func (f *stagedFrame) resume(d *Doc) {
	for client, items := range f.items {
		next := d.store.NextClock(client)
		items = slices.DeleteFunc(items, func(it *Item) bool { return it.ID.Clock+it.Content.Len() <= next })
		f.items[client] = items
		var waiting []ClockRange
		if d.guarded != nil {
			waiting = clocksOf(d.guarded.clients[client])
		}
		for _, it := range items {
			switch {
			case it.Parent == nil || it.Deleted || len(clocksNear(ClockRange{it.ID.Clock, it.Content.Len()}, waiting)) > 0:
			case it.Origin != nil || it.OriginRight != nil:
				it.Parent = nil
			case it.Parent.item != nil:
				id := it.Parent.item.ID
				it.Parent, it.parentID = nil, &id
			}
		}
	}
}

// bound keeps the transactions of f together within what the document allowed
// the first of them, so that a frame gets no more for going in parts.
func (f *stagedFrame) bound(state *boundedApplyState, tally *applyTally) {
	if f == nil {
		return
	}
	if f.tally == nil {
		f.split, f.scans = tally.budget.Split, state.scanLimit
	} else {
		if f.split >= 0 && (tally.budget.Split < 0 || tally.budget.Split > f.split) {
			tally.budget.Split = f.split
		}
		if f.scans > 0 && (state.scanLimit == 0 || state.scanLimit > f.scans-f.scanned) {
			state.scanLimit, state.scanFrom = f.scans, -f.scanned
		}
	}
	tally.decoded, f.decoded = f.decoded, 0
	f.tally = tally
}

// spend takes what txn's apply used off what f was allowed.
func (f *stagedFrame) spend(txn *Transaction) {
	if f.tally == nil {
		return
	}
	if f.split >= 0 {
		f.split = max(f.split-f.tally.split, 0)
	}
	if txn.doc.integrateScanBudget == nil {
		f.scanned += f.ownScans // the drain has an allowance of its own (drainParked)
	} else {
		f.scanned += txn.scanned
	}
	f.ownScans = 0
}

// ask reads what the caller has stored for origin.
func (f *stagedFrame) ask(origin any) {
	f.owners = make(map[ClientID][]owedAt)
	f.claimed = make(map[ClientID][]ClockRange)
	named := make(map[ClientID][]ClockRange)
	owed := askCaller("SetStagedReplay", f.owed, origin)
	f.parts = make([]*stagedPart, 0, len(owed)+1)
	for i, given := range owed {
		part := &stagedPart{OwedPart: OwedPart{
			ID: given.ID, Ranges: claimClocks(given.Ranges, named), Deletes: claimClocks(given.Deletes, f.claimed),
		}}
		for client, ranges := range part.Ranges {
			for _, r := range ranges {
				f.owners[client] = append(f.owners[client], owedAt{r, i})
			}
		}
		f.parts = append(f.parts, part)
	}
	f.parts = append(f.parts, &stagedPart{own: true})
}

// claimClocks is the clocks of given, in order, that claimed does not have. It
// adds them to claimed, whose ranges are in order and do not overlap.
func claimClocks(given, claimed map[ClientID][]ClockRange) map[ClientID][]ClockRange {
	own := make(map[ClientID][]ClockRange, len(given))
	for client, ranges := range given {
		for _, r := range mergeRanges(clampRanges(ranges)) {
			for _, free := range clocksOutside(r, claimed[client]) {
				own[client] = append(own[client], free)
				at := sort.Search(len(claimed[client]), func(i int) bool { return claimed[client][i].Clock > free.Clock })
				claimed[client] = slices.Insert(claimed[client], at, free)
			}
		}
	}
	return own
}

// askCaller calls a callback that option set, and names option where it panics.
func askCaller[T any](option string, callback func(origin any) T, origin any) T {
	defer func() {
		if r := recover(); r != nil {
			panic(budgetCallbackPanic{option, r})
		}
	}()
	return callback(origin)
}

// errSplitPair refuses a frame that has one character where the document was
// first sent the end of one message and the start of another. No part can carry
// half of it: each half would become U+FFFD for good.
var errSplitPair = errors.New("a character of it lies on the boundary of a message that the document holds a part of")

// divide gives each part its structs of the frame, cut where a part's clocks or
// a waiting struct begin and end. It gives nobody the structs that wait.
func (f *stagedFrame) divide(d *Doc, first bool) ([]map[ClientID][]*Item, error) {
	const queue = -1
	own := len(f.parts) - 1
	structs := make([]map[ClientID][]*Item, len(f.parts))
	give := func(part int, client ClientID, items ...*Item) {
		if len(items) == 0 {
			return
		}
		if structs[part] == nil {
			structs[part] = make(map[ClientID][]*Item)
		}
		structs[part][client] = append(structs[part][client], items...)
	}
	if first {
		f.queued = make(map[ClientID][]ClockRange)
	}
	f.repeats = make(map[ClientID][]ClockRange)
	for client, items := range f.items {
		below := []ClockRange{{0, d.store.NextClock(client)}}
		held := d.clocksHeld(client)
		waiting := subtractRanges(held, below)
		if first {
			if repeated := intersectRanges(f.carried[client], waiting); len(repeated) > 0 {
				f.queued[client] = repeated
			}
		}
		waiting = mergeRanges(slices.Concat(waiting, subtractRanges(f.queued[client], below)))
		var owners []owedAt
		for _, r := range waiting {
			owners = append(owners, owedAt{r, queue})
		}
		taken := mergeRanges(slices.Concat(below, waiting))
		for _, at := range f.owners[client] {
			for _, r := range clocksOutside(at.ClockRange, taken) {
				owners = append(owners, owedAt{r, at.part})
			}
		}
		if len(owners) == 0 {
			give(own, client, items...)
			continue
		}
		slices.SortFunc(owners, func(a, b owedAt) int { return cmp.Compare(a.Clock, b.Clock) })
		edges := make([]uint64, 0, 2*len(owners))
		for _, o := range owners {
			edges = append(edges, o.Clock, o.Clock+o.Len)
		}
		for _, whole := range f.structs[client] {
			if len(clocksNear(whole, waiting)) > 0 {
				f.repeats[client] = append(f.repeats[client], whole)
			}
		}
		for _, item := range items {
			if splitsPair(item, edges) {
				return nil, wrapUpdateErr(errSplitPair)
			}
		}
		items = cutItems(items, edges)
		f.items[client] = items
		at := 0
		for _, item := range items {
			for at < len(owners) && owners[at].Clock+owners[at].Len <= item.ID.Clock {
				at++
			}
			part := own
			if at < len(owners) && owners[at].Clock <= item.ID.Clock {
				part = owners[at].part
			}
			if part != queue {
				give(part, client, item)
			}
		}
	}
	return structs, nil
}

// splitsPair reports whether one of edges, which are in order, is between the
// two UTF-16 units of a character of item.
func splitsPair(item *Item, edges []uint64) bool {
	text, ok := item.Content.(*ContentString)
	if !ok {
		return false
	}
	clock := item.ID.Clock
	at := sort.Search(len(edges), func(i int) bool { return edges[i] > clock })
	if at == len(edges) || edges[at] >= clock+item.Content.Len() {
		return false
	}
	for _, r := range text.Str {
		for at < len(edges) && edges[at] <= clock {
			at++
		}
		if at == len(edges) {
			return false
		}
		clock++
		if r > 0xFFFF {
			if edges[at] == clock {
				return true
			}
			clock++
		}
	}
	return false
}

// plan is what txn would do with part, whose structs in the frame are pieces.
func (f *stagedFrame) plan(txn *Transaction, part *stagedPart, pieces map[ClientID][]*Item, deletes DeleteSet, room, deleteRoom int) (*stagedPlan, error) {
	d, store := txn.doc, txn.doc.store
	all := queueOf(pieces)
	ready, blocked := all.partitionReady(store)
	plan := &stagedPlan{part: part, novel: all.withoutHeld(store)}
	left := blocked.withoutHeld(store)
	if blocked != nil {
		for client, items := range blocked.clients {
			next := store.NextClock(client)
			if slices.ContainsFunc(items, func(it *Item) bool { return namesFutureOwn(it, max(it.ID.Clock, next)) }) {
				return nil, wrapUpdateErr(errFutureOwnRef)
			}
		}
	}
	reach := func(client ClientID) uint64 {
		next := store.NextClock(client)
		if ready != nil && len(ready.clients[client]) > 0 {
			last := ready.clients[client][len(ready.clients[client])-1]
			return max(next, last.ID.Clock+last.Content.Len())
		}
		return next
	}
	now, later := f.planDeletes(txn, plan, deletes, reach)
	plan.live = anyLive(store, now)
	changes := plan.live || ready.withoutHeld(store) != nil
	parks := left != nil || len(later) > 0
	if (left == nil || left.count <= room || f.joinsIn(txn, left)) &&
		(len(later) == 0 || deletesFit(store, ready, later, reach, deleteRoom)) {
		plan.structs, plan.parks, plan.deletes = all.flat(), left, now
		for client, ranges := range later {
			if _, both := now.clients[client]; !both {
				plan.deletes.order = append(plan.deletes.order, client)
			}
			plan.deletes.clients[client] = deleteRangesOf(mergeRanges(slices.Concat(clockRangesOf(now.clients[client]), ranges)))
		}
		plan.goes = changes || parks
	} else {
		plan.left, plan.rest = left, later
		repeated := func(id ID) bool { return coversClocks(f.carried[id.Client], id.Clock, id.Clock+1) }
		missing := slices.ContainsFunc(outsideClocks(left, nil, reach), func(id ID) bool { return !repeated(id) })
		plan.waits = outsideClocks(left, later, reach)
		plan.structs, plan.deletes = ready.flat(), now
		plan.goes = changes && !missing && slices.ContainsFunc(plan.waits, repeated)
	}
	f.planOwed(d, plan)
	if plan.goes && !changes && left == nil && !plan.complete(d) {
		// Its log row would have no struct and no deletion for the rest to go with.
		plan.goes, plan.rest, plan.waits = false, later, outsideClocks(nil, later, reach)
	}
	return plan, nil
}

// planDeletes is what of the frame's deletions are plan's part's: those of what
// the document holds once each client reaches reach, and those that must wait.
func (f *stagedFrame) planDeletes(txn *Transaction, plan *stagedPlan, deletes DeleteSet, reach func(ClientID) uint64) (now DeleteSet, later map[ClientID][]ClockRange) {
	part := plan.part
	now, later = newOrderedDeleteSet(), make(map[ClientID][]ClockRange)
	for _, client := range deletes.orderedClients() {
		ranges := mergeRanges(clockRangesOf(deletes.clients[client]))
		if part.own {
			ranges = subtractRanges(ranges, f.claimed[client])
		} else {
			ranges = intersectRanges(ranges, part.Deletes[client])
		}
		ranges = subtractRanges(ranges, deletesWaiting(txn, client, reach(client)))
		known := []ClockRange{{0, reach(client)}}
		if at := intersectRanges(ranges, known); len(at) > 0 {
			now.clients[client] = deleteRangesOf(at)
			now.order = append(now.order, client)
		}
		if past := subtractRanges(ranges, known); len(past) > 0 {
			later[client] = past
		}
	}
	plan.owes = make(map[ClientID][]ClockRange)
	for client, ranges := range part.Deletes {
		ranges = subtractRanges(ranges, deletesWaiting(txn, client, reach(client)))
		if ranges = subtractRanges(ranges, clockRangesOf(now.clients[client])); len(ranges) > 0 {
			plan.owes[client] = ranges
		}
	}
	return now, later
}

// planOwed completes plan with what the caller must still store for its part.
func (f *stagedFrame) planOwed(d *Doc, plan *stagedPlan) {
	part := plan.part
	if part.own {
		plan.owes = plan.rest
		return
	}
	if !plan.lacks() {
		for client, ranges := range plan.owes {
			kept := clockRangesOf(plan.deletes.clients[client])
			if ranges = subtractRanges(ranges, kept); len(ranges) > 0 {
				plan.owes[client] = ranges
			} else {
				delete(plan.owes, client)
			}
		}
	}
	plan.settles = !plan.goes && !plan.lacks() && !part.told && plan.complete(d)
}

// charge counts what txn does not apply of the frame against its budget and its
// roots, so that a frame they refuse is refused whole.
func (f *stagedFrame) charge(txn *Transaction, now *stagedPlan) {
	tally := txn.doc.tally()
	structs, bytes := tally.structs, tally.bytes
	for _, plan := range f.plans {
		left := plan.novel
		if plan == now {
			left = plan.left
		}
		for _, item := range left.flat() {
			notePark(txn, item)
		}
	}
	f.charged.structs, f.charged.bytes = tally.structs-structs, tally.bytes-bytes
}

// uncharge takes charge's count back once the budget has been read, so that the
// apply reports what it applied. The apply scans nothing more of its own then.
func (f *stagedFrame) uncharge(txn *Transaction) {
	if f == nil {
		return
	}
	tally := txn.doc.tally()
	tally.structs -= f.charged.structs
	tally.bytes -= f.charged.bytes
	f.charged.structs, f.charged.bytes = 0, 0
	f.ownScans = txn.scanned
}

// joined is the clocks of the frame's structs that overlap the guarded queue
// (mergeGuarded).
func (f *stagedFrame) joined() map[ClientID][]ClockRange {
	if f == nil {
		return nil
	}
	return f.repeats
}

// joins reports whether structs that wait in d apart are one struct in the frame.
func (f *stagedFrame) joins(d *Doc) bool {
	if d.guarded == nil {
		return false
	}
	for client, spans := range f.repeats {
		if _, joined := joinContinuing(d.guarded.clients[client], spans); len(joined) > 0 {
			return true
		}
	}
	return false
}

// joinsIn reports whether the guarded queue has room for left where its structs
// join the ones they continue.
func (f *stagedFrame) joinsIn(txn *Transaction, left *guardedQueue) bool {
	if len(f.repeats) == 0 {
		return false
	}
	items := left.flat()
	for _, item := range items {
		if item.Parent == nil && len(item.parkedRoots) == 0 {
			item.parkedRoots = txn.doc.tally().roots // as notePark gives them
		}
	}
	_, _, err := txn.doc.mergeGuarded(items, f.repeats)
	return err == nil
}

// joinContinuing is a client's items with each run of them that one of spans
// covers and whose structs continue one another made one struct, and those
// structs. It changes none of items.
//
// A sender that repeats its clocks as one struct holds one slot, and so must the
// parts of it that wait apart, or a frame that fitted the queue would not.
func joinContinuing(items []*Item, spans []ClockRange) (run, joined []*Item) {
	run = make([]*Item, 0, len(items))
	for i := 0; i < len(items); {
		roots := items[i].parkedRoots
		end := i + 1
		for ; end < len(items) && continuesStruct(items[end-1], items[end]); end++ {
			clock, next := items[end].ID.Clock, items[end].parkedRoots
			if !coversClocks(spans, clock-1, clock+1) || len(roots) > 0 && len(next) > 0 && !slices.Equal(roots, next) {
				break
			}
			if len(roots) == 0 {
				roots = next
			}
		}
		item := items[i]
		if end > i+1 {
			item = joinStructs(items[i:end])
			item.parkedRoots = roots
			joined = append(joined, item)
		}
		run = append(run, item)
		i = end
	}
	return run, joined
}

// continuesStruct reports whether right, which no document has integrated, is
// what a split of one struct would leave after left.
func continuesStruct(left, right *Item) bool {
	if left.ID.Clock+left.Content.Len() != right.ID.Clock {
		return false
	}
	if isGCStruct(left) || isGCStruct(right) {
		return isGCStruct(left) && isGCStruct(right)
	}
	last := ID{Client: right.ID.Client, Clock: right.ID.Clock - 1}
	if !originIDEquals(right.Origin, &last) || !originIDEquals(left.OriginRight, right.OriginRight) {
		return false
	}
	switch left.Content.(type) {
	case *ContentString, *ContentAny, *ContentJSON, *ContentDeleted:
		was, _ := contentKindOf(left.Content)
		is, _ := contentKindOf(right.Content)
		return was == is
	}
	return false
}

func joinStructs(parts []*Item) *Item {
	whole := *parts[0]
	switch parts[0].Content.(type) {
	case *ContentString:
		var text strings.Builder
		for _, it := range parts {
			text.WriteString(it.Content.(*ContentString).Str)
		}
		whole.Content = NewContentString(text.String())
	case *ContentAny:
		var vals []any
		for _, it := range parts {
			vals = append(vals, it.Content.(*ContentAny).Vals...)
		}
		whole.Content = NewContentAny(vals...)
	case *ContentJSON:
		var vals []any
		for _, it := range parts {
			vals = append(vals, it.Content.(*ContentJSON).Vals...)
		}
		whole.Content = NewContentJSON(vals...)
	case *ContentDeleted:
		n := uint64(0)
		for _, it := range parts {
			n += it.Content.Len()
		}
		whole.Content = NewContentDeleted(n)
	}
	return &whole
}

// owedRanges is what the document holds nowhere of p's message, which for an
// owed part is also what this frame did not bring.
func (p *stagedPlan) owedRanges(d *Doc) map[ClientID][]ClockRange {
	if p.part.own {
		return p.left.clocksPast(d.store)
	}
	var owed map[ClientID][]ClockRange
	for client, ranges := range p.part.Ranges {
		held := d.clocksHeld(client)
		if p.parks != nil {
			held = mergeRanges(slices.Concat(held, clocksOf(p.parks.clients[client])))
		}
		if ranges = subtractRanges(ranges, held); len(ranges) > 0 {
			if owed == nil {
				owed = make(map[ClientID][]ClockRange)
			}
			owed[client] = ranges
		}
	}
	return owed
}

// outsideClocks is the clocks that left and deletes wait for and do not hold
// themselves, once each client reaches reach.
func outsideClocks(left *guardedQueue, deletes map[ClientID][]ClockRange, reach func(ClientID) uint64) []ID {
	own := make(map[ClientID][]ClockRange)
	items := left.flat()
	if left != nil {
		for client, structs := range left.clients {
			own[client] = mergeRanges(clocksOf(structs))
		}
	}
	var waits []ID
	wait := func(id *ID) {
		if id != nil && id.Clock >= reach(id.Client) && !coversClocks(own[id.Client], id.Clock, id.Clock+1) {
			waits = append(waits, *id)
		}
	}
	for _, it := range items {
		if it.ID.Clock > 0 {
			wait(&ID{Client: it.ID.Client, Clock: it.ID.Clock - 1})
		}
		wait(it.Origin)
		wait(it.OriginRight)
		if it.Parent == nil {
			wait(it.parentID)
		}
	}
	for client, ranges := range deletes {
		for _, r := range ranges {
			wait(&ID{Client: client, Clock: r.Clock})
		}
	}
	return waits
}

// deletesWaiting is client's deletions that the document keeps for the message
// that brought them first. The drain of this apply or of a later one makes them,
// in their owner's step. Where the apply drains nothing, those below reach are
// not among them: the content that this apply brings with its deletion would be
// shown until another apply drains.
func deletesWaiting(txn *Transaction, client ClientID, reach uint64) []ClockRange {
	ranges := txn.doc.store.pendingDs.clients[client]
	if len(ranges) == 0 {
		return nil
	}
	waiting := mergeRanges(clockRangesOf(ranges))
	if txn.apply.noPendingRetry {
		waiting = subtractRanges(waiting, []ClockRange{{0, reach}})
	}
	return waiting
}

// deletesFit reports whether the document has room to park later once ready is
// in it.
func deletesFit(store *StructStore, ready *guardedQueue, later map[ClientID][]ClockRange, reach func(ClientID) uint64, room int) bool {
	n := 0
	parked := newDeleteSet()
	before, after := make(StateVector), make(StateVector)
	for client, ranges := range later {
		n += len(ranges)
		parked.clients[client] = deleteRangesOf(ranges)
		before[client], after[client] = store.NextClock(client), reach(client)
	}
	if n <= room {
		return true
	}
	if ready != nil {
		for client := range ready.clients {
			before[client], after[client] = store.NextClock(client), reach(client)
		}
	}
	held := store.pendingDsRanges
	return parkedDeleteRangesAfter(store.pendingDs, held, before, after, parked)-held <= room
}

// anyLive reports whether store holds an item of ds that is not deleted.
func anyLive(store *StructStore, ds DeleteSet) bool {
	for client, ranges := range ds.clients {
		items := store.clients[client]
		for _, r := range ranges {
			at := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock+items[i].Content.Len() > r.Clock })
			for ; at < len(items) && items[at].ID.Clock < r.Clock+r.Len; at++ {
				if !items[at].Deleted {
					return true
				}
			}
		}
	}
	return false
}

// clocksHeld is client's clocks that d holds in its store or its guarded queue.
func (d *Doc) clocksHeld(client ClientID) []ClockRange {
	held := []ClockRange{{0, d.store.NextClock(client)}}
	if d.guarded != nil {
		held = append(held, clocksOf(d.guarded.clients[client])...)
	}
	return mergeRanges(held)
}

// clocksPast is q's clocks that s does not hold, nil where there are none.
func (q *guardedQueue) clocksPast(s *StructStore) map[ClientID][]ClockRange {
	if q == nil {
		return nil
	}
	var past map[ClientID][]ClockRange
	for client, items := range q.clients {
		if clocks := subtractRanges(mergeRanges(clocksOf(items)), []ClockRange{{0, s.NextClock(client)}}); len(clocks) > 0 {
			if past == nil {
				past = make(map[ClientID][]ClockRange)
			}
			past[client] = clocks
		}
	}
	return past
}

func queueOf(clients map[ClientID][]*Item) *guardedQueue {
	q := &guardedQueue{clients: clients}
	for _, items := range clients {
		q.count += len(items)
	}
	return q
}

// flat is q's structs, each client's in clock order.
func (q *guardedQueue) flat() []*Item {
	if q == nil {
		return nil
	}
	items := make([]*Item, 0, q.count)
	for _, client := range clientsSorted(q.clients) {
		items = append(items, q.clients[client]...)
	}
	return items
}

func clocksOf(items []*Item) []ClockRange {
	clocks := make([]ClockRange, len(items))
	for i, it := range items {
		clocks[i] = ClockRange{it.ID.Clock, it.Content.Len()}
	}
	return clocks
}

// clocksNear is the part of ranges, which are in order and do not overlap, from
// the first that ends past r's start.
func clocksNear(r ClockRange, ranges []ClockRange) []ClockRange {
	end := r.Clock + r.Len
	from := sort.Search(len(ranges), func(i int) bool { return ranges[i].Clock+ranges[i].Len > r.Clock })
	to := from
	for to < len(ranges) && ranges[to].Clock < end {
		to++
	}
	return ranges[from:to]
}

// clocksOutside is r without the clocks of taken.
func clocksOutside(r ClockRange, taken []ClockRange) []ClockRange {
	return subtractRanges([]ClockRange{r}, clocksNear(r, taken))
}

// coversClocks reports whether one of ranges, which are in order and do not
// overlap, holds every clock from from up to to.
func coversClocks(ranges []ClockRange, from, to uint64) bool {
	at := sort.Search(len(ranges), func(i int) bool { return ranges[i].Clock+ranges[i].Len > from })
	return at < len(ranges) && ranges[at].Clock <= from && to <= ranges[at].Clock+ranges[at].Len
}
