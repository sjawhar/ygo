// Package crdt implements the Yjs CRDT algorithm in pure Go.
//
// The central concept is the Item: a node in a per-type doubly-linked list
// that carries content and origin pointers enabling conflict-free merging (YATA).
//
// Start with Doc, which is the root of a collaborative document. Inside a
// transaction, resolve root types through the Transaction (the Doc-level
// accessors take the document lock Transact already holds and would
// deadlock; see issue #138):
//
//	doc := crdt.New()
//	doc.Transact(func(txn *crdt.Transaction) {
//	    txn.GetText("content").Insert(txn, 0, "Hello", nil)
//	})
//	update := doc.EncodeStateAsUpdate()
//
// Reference algorithm: https://github.com/yjs/yjs/blob/main/INTERNALS.md
//
// # Quick start
//
//	doc := crdt.New()
//	text := doc.GetText("body")
//	doc.Transact(func(txn *crdt.Transaction) {
//	    text.Insert(txn, 0, "hello", nil)
//	})
//	update := crdt.EncodeStateAsUpdateV1(doc, nil)
//
// See the Example* functions for canonical usage patterns.
//
// # Stability
//
// ygo follows semantic versioning. The v1.x public API is considered
// stable: new functionality lands as minor releases; bug fixes as patch
// releases; breaking changes are deferred to v2.
//
// # Origin Tags
//
// The Origin field on Transaction, ChangeEvent (awareness), and
// UndoManager.trackedOrigins uses type any for user-defined tags.
// Callers must type-assert on read. Origin is used for filtering
// in observers and undo-manager scope.
package crdt

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/reearth/ygo/internal/seam"
)

// ErrSubdocAlreadyIntegrated is raised when a Doc already embedded as a
// subdocument is embedded again. Create a second Doc with the same guid instead.
var ErrSubdocAlreadyIntegrated = errors.New("ygo/crdt: subdocument already integrated; create a second instance with the same guid")

// ErrRootTypeMismatch is raised when a named root is accessed as a different
// shared type than the one already stored in the document.
var ErrRootTypeMismatch = errors.New("crdt: root type mismatch")

// DocOption configures a Doc at creation time.
type DocOption func(*Doc)

// WithClientID sets a fixed ClientID instead of generating a random one.
// Useful in tests and server-side scenarios where the ID must be deterministic.
// The document still takes a new ID when a remote update moves this client's
// clock (see ClientID).
// id must be at most 2^55-1, the largest client a V2 update can carry; a larger
// one panics here, since the document could not encode its own writes in V2
// and every decoder refuses them. Yjs client IDs fit in 53 bits.
func WithClientID(id ClientID) DocOption {
	if id > maxClient {
		// A programmer error: random and remote client IDs are always within it.
		panic(fmt.Sprintf("crdt: WithClientID(%d): a client ID must be at most 2^55-1", id))
	}
	return func(d *Doc) { d.setClientID(id) }
}

// WithGC controls whether deleted item content is freed at the end of each
// transaction. Default is true. Set to false to preserve history for snapshots.
func WithGC(gc bool) DocOption {
	return func(d *Doc) { d.gc = gc }
}

// WithFormatCleanup controls whether a remote transaction that changes
// formatted text is followed by the local transaction Yjs runs to remove the
// format markers it left redundant (cleanupYTextAfterTransaction). Default is
// true. Set to false for a document that replays another document's
// transactions, such as a server's copy of a room or a fold of its stored
// updates: the source never ran the cleanup for its own local transactions,
// and its log already holds the cleanups it did run, so a replay that cleans
// up makes changes the source never made.
func WithFormatCleanup(enabled bool) DocOption {
	return func(d *Doc) { d.noFormatCleanup = !enabled }
}

// SetFormatCleanup sets WithFormatCleanup after construction, so a document
// can load stored state without the cleanup and clean up after later remote
// changes. It applies to transactions that commit after it returns, and to
// this document only: a subdocument keeps its own setting. Like the other
// methods that take the document's lock, it must not be called inside a
// transaction.
func (d *Doc) SetFormatCleanup(enabled bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.noFormatCleanup = !enabled
}

// WithGUID sets the document's subdocument identifier. When a Doc is embedded
// inside another Doc via ContentDoc, the GUID identifies it across peers.
func WithGUID(guid string) DocOption {
	return func(d *Doc) {
		checkUTF8("WithGUID", "guid", guid)
		d.guid = guid
	}
}

// WithAutoLoad marks a subdocument to be auto-loaded by remote peers. Default false.
func WithAutoLoad(v bool) DocOption { return func(d *Doc) { d.autoLoad = v } }

// WithShouldLoad controls whether a provider should sync this doc now. Default
// true; a decoded subdocument starts with its autoLoad value, as in Yjs.
func WithShouldLoad(v bool) DocOption { return func(d *Doc) { d.shouldLoad = v } }

// WithCollectionID sets an optional subdocument collection identifier.
func WithCollectionID(id string) DocOption {
	return func(d *Doc) {
		checkUTF8("WithCollectionID", "id", id)
		d.collectionID = id
	}
}

// defaultMaxPendingItems is the default cap on parked items and, separately,
// parked delete ranges (see WithMaxPendingItems).
const defaultMaxPendingItems = 100_000

// WithMaxPendingItems caps parked items and, separately, parked delete ranges
// unless WithMaxPendingDeleteRanges gives those a cap of their own (default
// 100,000 when n <= 0), refusing with ErrInvalidUpdate, before any change,
// an update that would park past either, so a peer cannot grow them without
// bound. A struct sent again merges into the queue as Yjs merges its pending
// update, and the cap counts what the park adds after the merge.
// With guarded parking enabled, ordinary and guarded structs share this cap;
// guarded parking adds nothing to the parked delete ranges' cap.
func WithMaxPendingItems(n int) DocOption {
	return func(d *Doc) { d.maxPendingItems = n }
}

// SetMaxPendingItems sets the WithMaxPendingItems cap after construction, so
// stored state that exceeds it can load uncapped first.
func (d *Doc) SetMaxPendingItems(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.maxPendingItems = n
}

// WithMaxPendingDeleteRanges caps the parked delete ranges apart from the
// parked structs WithMaxPendingItems caps: an update whose delete set would
// grow them past n is refused with ErrPendingCap before anything changes,
// and one that parks only ranges already parked - the same frame sent again
// - is not. n <= 0 leaves them under WithMaxPendingItems's cap, as before.
// The ranges that the update releases make room for its own, so where a
// WithApplyBudget callback panics, which leaves them parked, they can pass n.
// A parked range costs a document two words in its pending deletes and, on
// one that discards refused drains, two in the record of who parked it,
// where a parked struct costs an item and its content, so the two caps are
// sized apart.
func WithMaxPendingDeleteRanges(n int) DocOption {
	return func(d *Doc) { d.maxPendingDeleteRanges = n }
}

// SetMaxPendingDeleteRanges sets the WithMaxPendingDeleteRanges cap after
// construction, so stored state that exceeds it can load first.
func (d *Doc) SetMaxPendingDeleteRanges(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.maxPendingDeleteRanges = n
}

// ErrParkedDeleteRefused is why a document refuses a remote update whose
// delete set would park a range under a client its apply budget's
// MayParkDeletes answers false for. It wraps ErrInvalidUpdate, and ApplyUpdate
// returns it inside a RefusedUpdateError, the update taken back whole.
var ErrParkedDeleteRefused = fmt.Errorf("%w: it would park a deletion under a client the document does not let it", ErrInvalidUpdate)

// WithMaxIntegrateScan bounds the items the conflict scans of one remote
// update (ApplyUpdate and its V1 and V2 forms) may pass, all of its items
// together, and makes the document apply a remote update whole or not at all
// (apply_rollback.go). Integrating an item scans the items between its left
// origin and its right origin (Item.integrate). An item an editor sends scans
// only what other peers inserted concurrently at the same place, so a remote
// update's scans pass a handful of items; an item that names a left origin
// early in a list and no right origin scans to the list's end instead, and an
// update of n such items scans n times the list - 2,000 of them, about 12 KB,
// took 20.8 s against a list of 20,000 unmerged items. An update whose scans
// would pass the bound is refused with ErrIntegrateScanBudget, and like every
// remote update the bounded document refuses, it leaves the document as it was,
// fires no observer, and is returned as a RefusedUpdateError reporting what its
// scans passed. The drain of the pending queue an update's apply ends with has
// an allowance of its own, the bound again; a drain that would pass it is taken
// back and the queue parked again as it was, while the update stands, and the
// queue is drained again once an apply brings a clock it waits on further
// (apply_rollback.go). A guarded landing (SetGuardedParking) that passes the
// bound is refused for good, as WithIntegrateScanBudget says. Such a document
// refuses a remote update carrying a subdocument or a move. Zero or negative,
// the default, sets no bound. Local transactions are never bounded: their
// inserts name both neighbours. A budget (WithIntegrateScanBudget) takes the
// bound's place while it is set.
func WithMaxIntegrateScan(n int) DocOption {
	return func(d *Doc) { d.maxIntegrateScan = n }
}

// SetMaxIntegrateScan sets the bound of WithMaxIntegrateScan on a document
// already made, for an owner that loads trusted state first and bounds what
// arrives after it. It takes the document lock.
func (d *Doc) SetMaxIntegrateScan(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.maxIntegrateScan = n
}

// WithIntegrateScanBudget bounds the conflict scans of each remote update by an
// allowance of its own: as each remote apply (ApplyUpdate and its V1 and V2
// forms) begins, the document calls budget with the apply's origin, and the
// items that apply's scans pass, the drain of the pending queue it ends with
// included, may number at most what budget returns; zero or negative leaves
// that one apply's scans unbounded. One fixed bound has to hold the largest
// honest update - a peer handing over a whole state edited offline scans what
// others wrote meanwhile at every place it wrote too - so it lets a small
// update scan as much; a budget lets the owner size each update's allowance by
// what it can see of the update before applying it, such as the structs it
// carries, keyed by the origin it applies it with. An update whose own scans
// would pass its allowance is refused, with ErrIntegrateScanBudget, as under
// WithMaxIntegrateScan; a drain whose scans would pass what the update left of
// it is taken back and the queue parked again as it was, while the update
// stands, and the queue is drained again once an apply brings a clock it waits
// on further (apply_rollback.go). A guarded landing (SetGuardedParking) is an
// apply with an allowance of its own, and one that passes it is refused for
// good, as one past its ApplyBudget is: all that was ready and what it
// contains, whoever sent it, unless ApplyBudget.HeldMessages divides it. Only
// OnGuardedRefused and
// SetGuardedRefusalNote tell of it.
//
// An owner keeping an account of scans learns what each apply cost from
// Transaction.IntegrateScanned in an OnAfterTransaction observer when the
// apply commits, and from RefusedUpdateError.Scanned when the document
// refused it; either is at most what budget returned for it, when positive.
//
// A document with a budget is a bounded document whatever budget returns: it
// applies every remote update whole or not at all, and refuses a remote update
// carrying a subdocument or a move. While a budget is set, the bound of
// WithMaxIntegrateScan is not used. budget runs under the document's lock, so
// it must not call the document. Local transactions are never bounded.
func WithIntegrateScanBudget(budget func(origin any) int) DocOption {
	return func(d *Doc) { d.integrateScanBudget = budget }
}

// SetIntegrateScanBudget sets the budget of WithIntegrateScanBudget on a
// document already made, or with nil removes it. It takes the document lock.
func (d *Doc) SetIntegrateScanBudget(budget func(origin any) int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.integrateScanBudget = budget
}

// ApplyBudget bounds one remote apply. A field below zero is no limit; zero
// allows nothing in that measure, so the zero value of the struct admits an
// apply that decodes nothing, integrates no struct of its own, takes no byte
// of content and splits nothing. A caller that wants a measure unbounded
// sets it to -1.
//
// Zero is "nothing" rather than "no limit" because the two strictest rules
// are the useful ones: Structs: 0 is "this update may integrate no item of
// its own", which still admits an update that only deletes text the document
// holds (its splits add structs that Structs does not count, see Split), and
// Bytes: 0 is "it may integrate no content byte". Neither can be said if zero
// means no limit. A document with no budget callback at all is unbounded in
// every measure, which is what a document without the option does
// (WithApplyBudget).
//
// The three bound different costs, and a document that bounds what it takes
// from a peer needs all three.
//
// Decoded bounds the apply's memory, which the two counts below cannot: a
// frame of lib0 Any values integrates nothing when it names clocks the
// document already holds, and still allocates about 32 bytes for each byte of
// the frame while it decodes (a null is one byte on the wire and an interface
// word and a slot in a []any once decoded), so a megabyte of frame reaches
// tens of megabytes of heap before a count of what it integrated could refuse
// it. It also bounds what an update can make the document do per byte: each
// delete range it carries can split a struct the document holds, and a split
// adds a struct no Structs count bounds (see Split).
//
// Structs keeps the document decodable. Its whole state is one update to its
// next load, and every struct of it decodes and integrates then, so an owner
// that lets a peer add a million one-character items has a document whose load
// no longer fits the time or the memory it has for one.
//
// Bytes is the creep rule: a 64 KiB paste is one struct of one byte of wire
// overhead per character, which no count of structs bounds.
//
// Split is what bounds the structs Structs excludes.
type ApplyBudget struct {
	// Decoded is the values the apply may decode: each struct, each lib0 Any
	// value at any depth, each Any map entry, each JSON member.
	Decoded int
	// Structs is the items the apply may integrate from the update, splits
	// of items the document already held excluded. A struct of the update
	// that parks behind a clock the document does not hold counts here too,
	// where it parks (WithApplyBudget).
	Structs int
	// Bytes is the bytes of content the apply may integrate, counted for a
	// struct that parks as for one that integrates. Besides the content
	// itself (contentBytes) it counts the map key an item carries, which the
	// document keeps for as long as the entry lives. A deleted item is not
	// counted: it carries no content, and what the document keeps for it is a
	// range record of two integers whatever span it names, so its span is no
	// byte cost. The number of delete ranges an update carries is bounded by
	// Decoded instead.
	Bytes int
	// Split is the structs the apply may make by splitting items the
	// document already held, which Structs excludes and which an update
	// carrying no struct of its own can still make: this is what bounds
	// them. A document whose structs are near the count its next load can
	// decode needs it, because a single delete grows that count without
	// integrating anything. Measured on the one-run text of
	// TestUnit_ApplyBudget_RefusesADeleteWhoseSplitsPassWhatItAllows, a
	// delete of a range inside the run cuts that one item into three: two
	// structs the document keeps until the items between the halves are
	// gone, from an update whose Structs count is 0. A room already at the
	// count its load can decode takes one such delete and can no longer be
	// loaded, which reads as "crdt: invalid update" on the next load and
	// not as a refusal of the update that caused it.
	//
	// A split inside a surrogate pair writes both halves of its text anew,
	// with U+FFFD at the cut. It counts as one more for each 128 bytes of
	// that text, once it is made, so the last one can pass the budget.
	//
	// The right half takes a place in its client's list, which moves the structs
	// after it. Each 512 of them count as one more: once for each split that a struct
	// of the update makes, and once for all the splits that the update's deletions make
	// of one client's structs.
	//
	// It is read where the split is made and not where Structs and Bytes
	// are read (countSplit), because most splits are made after that point:
	// the delete set runs after it, and the splits of a delete-only update
	// are all its own.
	//
	// Split and Structs count the drain of the pending queue differently,
	// and a caller sizing a budget needs the difference. A struct the drain
	// integrates is outside Structs: it is one an earlier update parked,
	// charged in full - struct and bytes - to the apply that brought it, at
	// the moment it parked, so charging it again to whichever update later
	// fills the gap would charge one edit twice and let one sender have
	// every update that fills its gap refused. A split the drain makes is
	// inside Split: it belongs to no earlier update, since it is a half of
	// an item the document already held, cut at the moment the parked
	// struct lands, and nothing charged it at park. So Split is what an
	// apply may add by cutting, its drain included, and Structs is what it
	// may add by carrying. Together they bound what one apply adds to the
	// document; without the drain's splits in Split, neither does.
	//
	// Parked deletions never pass Split. Before a drain applies those that it
	// finds ready, it adds up what their splits could count at most. Where
	// that is more than Split has left, the ones that would split a struct
	// are given up: they wait no longer and delete nothing. The sum takes
	// each split of a text that is not ASCII as one inside a surrogate pair,
	// so deletions in such a text can be given up although their splits would
	// have kept to Split. An update that
	// SetJudgedOrigins leaves out has no budget of its own, so for its
	// parked deletions the callback is asked with an origin of an
	// unexported type.
	//
	// Passing Split in the drain does not refuse the update. The drain is
	// taken back, the parked structs stay parked whole, and the apply that
	// filled the gap commits with what it carried itself: the content whose
	// splits passed the budget is another sender's, already in the room's
	// queue, and the sender that filled the gap can neither see it nor
	// send anything smaller. The budget still holds - the document gains
	// nothing from that drain - and what an owner watches for is a pending
	// queue that stops falling (Doc.PendingStats), which it can answer in
	// its own terms. Passing Split in the update's own structs or delete
	// set refuses the apply, as the other three measures do.
	Split int
	// MayParkDeletes, when set, judges each client a delete range of the
	// update would park under: a range, or the part of one, past the clocks
	// the document holds of its client. When it answers false the apply is
	// refused with ErrParkedDeleteRefused and taken back whole, as for every
	// refusal. It is called only when a range would park, once for each
	// client, under the document's lock, so it must not call the document;
	// an apply that parks nothing never calls it. Nil lets every client
	// park, as before.
	MayParkDeletes func(ClientID) bool
	// GivenUp, when set, is told the clocks of the parked deletions that a drain
	// gave up (Split), by client and in order. The map is its own copy. It runs
	// under the document's write lock, after the deletions that the drain kept,
	// and must not call the document. A panic in it is raised once the transaction
	// has committed and the lock is released.
	GivenUp func(map[ClientID][]ClockRange)
	// HeldMessages, when set, is asked where a guarded landing of everything
	// that is ready passes the budget or the document's scan bound or budget
	// (WithMaxIntegrateScan, WithIntegrateScanBudget). It names the messages
	// that then land one at a time, each with budgets of its own, as
	// HeldMessagesError.Messages does. So only the message that passes one alone
	// is refused. Where it is nil or names nothing of the landing, all that was
	// ready is refused with what it contains, whoever sent it. It runs under the
	// document's write lock and must not call the document.
	HeldMessages func() []GuardedMessage
	// Integrated, when set, is called once for the apply, after it has
	// integrated the update and the document's apply check, if any, has
	// passed it, and before the commit's observers run: the types'
	// observers, OnAfterTransaction, OnUpdate and OnSubdocs. It runs on the
	// goroutine that applies, with the document lock released, for every
	// apply that commits, whether or not the apply changed the document; an
	// apply whose drain of the pending queue was taken back commits, since
	// its update stands. It is not called for an apply that is refused or
	// rolled back, nor when a panic leaves the commit: its caller then gives
	// back what it holds when the apply returns.
	//
	// It is for what the caller holds for this one apply - memory reserved
	// for its decode, a slot of a shared pool - which it can give back here
	// rather than when the apply returns. By now the apply's decode is
	// garbage and the structs it integrated are the document's, while an
	// observer can block for long after: one that hands each update to a
	// store through a bounded queue waits while the queue is full. A panic
	// in it is raised once the observers have run. Nil calls nothing.
	Integrated func()
}

// WithApplyBudget bounds what each remote update may decode and add by an
// allowance of its own: as each remote apply (ApplyUpdate and its V1 and V2
// forms) begins, the document calls budget with the apply's origin, and the
// apply may decode at most ApplyBudget.Decoded values, integrate at most
// ApplyBudget.Structs structs of its own, take at most ApplyBudget.Bytes
// bytes of content and split items the document already held for at most
// ApplyBudget.Split, which counts a split by what it writes; a field below zero
// leaves that one apply unbounded in that measure. The owner sizes each
// update's allowance by what it can see of the update before applying it - its
// length, the peer it came from, what the document holds already (StructCount) -
// keyed by the origin it applies it with, as the scan budget is
// (WithIntegrateScanBudget).
//
// An update that passes its allowance is refused with ErrApplyBudget, and like
// every remote update a bounded document refuses it leaves the document as it
// was, fires no observer, and is returned as a RefusedUpdateError reporting
// what the refused apply reached: Decoded, Structs, Bytes and Split. The
// decoded values are counted as the apply decodes them, so a frame of them is
// refused before it is all in memory; the structs and the bytes are counted as
// they integrate and checked once the apply has integrated, which the decode
// count has already bounded the heap for; a split is counted and checked where
// the apply makes it, since the delete set makes its splits after the structs
// and the bytes have been read (ApplyBudget.Split).
//
// A struct of the update that parks - one waiting on a clock the document
// does not hold yet - counts against Structs, and its content against Bytes,
// at the moment it parks: the update that brings content is charged for it
// whether that content integrates now or waits for a gap its sender will
// fill, and a parked struct costs the document the same memory either way.
// The apply that later fills the gap is charged nothing for what an earlier
// update parked, so no sender can have every update that fills its gap
// refused (noteIntegrated).
//
// Splits are excluded from Structs because a split costs the document nothing
// lasting - it leaves the same content, and the commit merges the halves back
// once the items between them are gone (tryMergeWithLefts) - and because the
// caller needs "did this update integrate anything of its own" to be
// answerable exactly: a budget of Structs: 1 must refuse an update that
// integrates two characters whatever the deletes beside them split, and a
// budget of Structs: 0 must take an update that only deletes. What the
// splits of such an update cost is Split's to bound.
//
// A document with an apply budget is a bounded document whatever budget
// returns: it applies every remote update whole or not at all, and refuses a
// remote update carrying a subdocument or a move. budget runs under the
// document's lock, so it must not call the document. Local transactions are
// never bounded.
//
// The budget can also carry a callback for the one apply it is returned for:
// ApplyBudget.Integrated, called once the apply has integrated and before the
// commit's observers, so the owner can give back what it holds for that
// apply before an observer that may block.
func WithApplyBudget(budget func(origin any) ApplyBudget) DocOption {
	return func(d *Doc) { d.applyBudget = budget }
}

// SetApplyBudget sets the budget of WithApplyBudget on a document already
// made, or with nil removes it, for an owner that loads trusted state first
// and bounds what arrives after it. It takes the document lock.
func (d *Doc) SetApplyBudget(budget func(origin any) ApplyBudget) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.applyBudget = budget
}

// ApplyReport is what one remote apply that committed left the document at:
// the totals the document stands at once the apply has committed, and the
// apply's own deltas: the four counts ApplyBudget bounds, and the bytes the
// apply added to the document's encoded state (WithApplyReport).
type ApplyReport struct {
	// Structs is the structs the document holds now, those parked in the
	// pending queue included: a total of what is there, not a sum of what
	// the applies before this one added. Doc.StructCount counts the store
	// alone, and a parked struct is held in memory, returned in the
	// document's encoded state and integrated as soon as its gap is
	// filled, so an owner bounding what a room costs needs it counted
	// (Doc.PendingStats).
	Structs int
	// Integrated is the structs this apply added of its own, the count
	// ApplyBudget.Structs bounds: a struct of the update that parked is
	// counted here, where it parked, and the drain that later lands it
	// adds nothing (noteIntegrated).
	Integrated int
	// Bytes is the content bytes this apply added, the count
	// ApplyBudget.Bytes bounds: the content itself and the map key an item
	// carries, for a struct that parked as for one that integrated, and
	// nothing for a deleted span (applyTally.integrated).
	Bytes int
	// Split is what this apply's splits of items the document already held
	// count, as ApplyBudget.Split bounds them: at least one for each struct
	// they made, and more for one inside a surrogate pair and for the structs
	// that they moved. The splits of its drain of the pending queue are
	// included (countSplit).
	//
	// A drain whose splits passed ApplyBudget.Split is taken back while
	// the apply stands, and its splits stay counted here though the
	// document kept none of them: the take-back gives back the cuts, not
	// the count, which is what the budget reads to refuse the next one
	// (drainParked). Structs is of the document either way, so an owner
	// watching what the room holds reads that and a queue that stops
	// falling (Doc.PendingStats).
	Split int
	// Decoded is the values this apply decoded, the count
	// ApplyBudget.Decoded bounds.
	Decoded int
	// StateBytes is the bytes this apply's transaction added to the
	// document's encoded state, as EncodeStateAsUpdateV1(doc, nil) measures
	// it, so an owner that encodes a room once and from then on adds each
	// apply's StateBytes holds the state's length, or more, without encoding
	// again (the contract is below).
	// Bytes is not that number: it is the content the budget charges, and a
	// GC struct or a split half adds state with no content. Nor are the bytes
	// an update logs, which fell short of the state where an owner summed
	// them: 24 frames of 900 KiB, each parked behind a gap of its own client,
	// fired no update and logged nothing while the encoded state reached
	// 22,119,318 bytes, and a 100,000-character run with every other
	// character deleted logged 291,366 bytes against an encoded state of
	// 1,019,797, each delete's splits adding item headers no update carries.
	// Measured on rooms of those shapes, the 24 frames report 22,118,664 and
	// the deletes 725,230, each the encode's growth to the byte.
	//
	// It is a signed delta, below zero for an apply that leaves the state
	// smaller: a delete's content is written as its length once the commit
	// collects it, the commit merges split halves back, and a struct the
	// drain drops leaves the queue. A total that could only grow would hold
	// every deleted byte against the room for good, and refuse one that
	// deletes as much as it writes long before its state reached the cap.
	//
	// It is counted where the apply makes each change, not by encoding the
	// document, which costs 53.0 ms on a 494,309-struct room: each struct
	// at its encoded length where it integrates or parks, with the skip and
	// section header it adds; each split at the header and length prefix the
	// new half adds; the delete set at the ranges it gains; the commit's
	// merges and collection at what they take out; and a drain that lands
	// parked structs at what landing changes, what they held parked having
	// been counted where they parked (state_bytes.go). Measured on the test
	// pod, a keystroke on that room applies in 4.3 µs with a report against
	// 2.2 µs without, and in 4.0 µs with 100,000 structs parked: the first
	// apply to find a queue reads what it holds once, 2.6 ms for those
	// 100,000, and keeps that reading up as parks change the queue.
	//
	// The contract is cumulative, not per apply. EncodeStateAsUpdateV1
	// writes the state in one of two forms: the direct encode while nothing
	// is pending - no struct parked and no delete parked (Doc.PendingStats)
	// - and otherwise a merge of it with the parked parts (withParked), which
	// writes two classes of value at other lengths. An integer outside int32
	// that a float32 holds exactly, such as 2^40, in a ContentAny value or a
	// subdocument's meta, is a float64 of nine bytes in the direct form and
	// a float32 of five merged. An integer in an embed or format value that
	// a float64 rounds up to the next power of ten, such as
	// 9999999999999999, is its digits in the direct form and a digit longer
	// merged, where V1's JSON text is read back as a float64, as every V1
	// decode and Yjs's JSON.parse read it; so only a document fed V2, which
	// carries the integer itself, or written locally holds one, and none can
	// whose writers send no embed and no format value other than a string, a
	// boolean or null. The report counts each value at its longer form from
	// the apply that brings it to the one that removes it. So a total that
	// starts from an encode of a room holding neither class and adds each
	// report's StateBytes is never below the state in either form: it runs
	// four bytes above a merged state for each wide integer held, and a byte
	// above a direct one for each rounding integer, at most 588 bytes above
	// across 2,400 applies of parks, fills, overwrites, embeds and deletes
	// (TestUnit_ApplyReport_StateBytesTotalStaysAtOrAboveTheStateInBothForms).
	// No one apply's report equals its own growth in both forms, and it need
	// not: a park counts the values it parks at nine bytes, which the state
	// writes in five, and the fill that empties the queue counts nothing for
	// the four a value the state then regains. A base encode of a room that
	// already holds such values is short of the total's form by four bytes a
	// wide integer if taken while anything is pending, and a byte a rounding
	// integer if taken while nothing is; a room loaded through V1 holds no
	// rounding integer, so its base taken while nothing is pending is exact.
	//
	// Where the report cannot know a part of the state it takes the most the
	// part can add, never less, which puts the total above the state by a
	// bounded figure in three shapes:
	//   - a delete range added to a client holding more than 254 structs, whose
	//     ranges the document does not count: a byte over where the varuint
	//     counting them does not grow, as at the 1,001st range, which reports
	//     14 against 13 (two where more than 127 ranges join a client of more
	//     than 32,766 structs), and a byte where a client's first range joins
	//     a delete set that could hold more than 127 clients;
	//   - a struct appended, split or merged at clocks a parked struct also
	//     holds, as where an update re-sends what the room holds parked:
	//     2 x (the varuint of its client + the varuint of the clock it ends
	//     at) a struct, 16 bytes for client 2^40 below clock 16,384, and the
	//     parked copy's length until it leaves the queue. Across 12,000
	//     applies of the re-sent states of
	//     TestUnit_ApplyReport_StateBytesNeverFallsShortOfRedeliveredState,
	//     run at 300 seeds, the most was one apply 730 bytes over its growth;
	//   - a section of a client the queue holds structs of where what it
	//     holds is not known exactly (after a refused apply took parks back
	//     out, or in a drain that dropped a struct of the client): the skip,
	//     start clock and section header a park can add, and a byte where a
	//     varuint boundary falls within what the section's count can be.
	// state_bytes.go names each where it is counted.
	//
	// It covers its own apply's transaction alone. On a document whose text
	// root has been read with GetText - a raw root never runs it - a remote
	// apply that leaves format markers redundant is followed by the format
	// cleanup (WithFormatCleanup), a local transaction that commits after
	// the report and emits its own update, and no report covers it. Measured
	// with GC off: A deletes "abc" while B bolds its last character, and the
	// apply that brings A's delete to a room holding B's format reports 9
	// while the state grows by 18, the cleanup's delete of the redundant
	// marker adding a delete-set entry of 9 bytes for B's client of
	// 2^40 + 1. With GC on the same case reports 6 and the state grows by 6.
	// An owner bounding state counts those commits too.
	//
	// On a document whose parked content is out of its state
	// (SetParkedOutOfState) the state is the store's structs and deletions
	// alone, and so is the count: a park adds nothing, and the drain that
	// lands a parked struct counts it as an append to the store. What the
	// queue holds in memory is in Structs and Doc.PendingStats instead.
	StateBytes int
}

// WithApplyReport reports what each remote update that commits left the
// document at: as the apply commits, under the lock and inside the
// transaction that applied it, the document calls report with the apply's
// origin and an ApplyReport of what the document now holds and what that
// apply added.
//
// It is what makes the library, and not its embedder, the authority on what
// a document holds. An owner that sizes each update's allowance
// (WithApplyBudget) from what it can read before the apply reads a number
// that is both old and short: Doc.StructCount leaves out the structs parked
// in the pending queue, and an owner keeping running totals of its own
// instead has to re-derive, from outside, every quantity an apply moves -
// what parked, what a drain landed, what a delete split, what the commit
// merged back. Each of those is known here, where the apply ends.
//
// Structs is a total and Bytes and StateBytes deltas, and what separates
// them is what each costs to produce. The struct total is two counters, the
// store's structs and the pending queue's, which cost 13.4 µs to read
// together on the rooms measured below: payable on every apply. There is no
// counter of the bytes a document holds, and the only answer is a
// whole-state encode, measured on the test pod at 2.96 ms for a mebibyte of
// prose held in 10 structs, 53.0 ms for a 7,792,586-byte state of 494,309
// structs and 52.8 ms at 600,000 structs, against the 128 ms a browser's
// keystroke is answered in at the median. An encode per apply would spend
// two fifths of that answer on the measurement alone, so the byte counts are
// this apply's own: Bytes taken off the count the budget already keeps as
// the apply integrates, and StateBytes counted as the apply changes each
// part of the encoded state, which an owner that wants the state's length
// adds to one encode of its own and need not encode again.
//
// The four other deltas are exactly the counts of ApplyBudget, so this
// report and RefusedUpdateError (endRemoteApply) carry the same four numbers
// by two routes - for a refusal that reached the same point in the apply. A
// refusal earlier than that stopped counting earlier and carries what it
// had counted by then, not what the whole update would have come to:
// measured, an apply reporting Decoded 3 against the same update refused at
// Decoded 1 by an allowance of one. An apply the document rolled back or
// refused reports nothing at all - the document is as it was, its encoded
// state included, and its tally is in the error.
//
// The totals are read once the commit's merges have run (squashRuns,
// tryMergeWithLefts), so Structs is the count the next reader of the
// document finds and not the structs the apply linked: an update that
// integrates one character beside the same client's last one leaves
// Integrated at 1 and the total where it was.
//
// A document that reports is a bounded document, as one with an apply
// budget is: it applies every remote update whole or not at all, and
// refuses a remote update carrying a subdocument or a move. The counts are
// the journal's, and the journal is what an apply can be taken back to, so
// a document that only watches is bounded like one that refuses. report
// runs under the document's lock, so it must not change the document or call
// a method that takes the lock; a read that takes no lock, such as
// YText.EachTextItem, is safe there. A panic it raises refuses nothing, the
// apply having committed, and reaches the caller of the apply once the
// transaction has committed, as a panic from anything else under Transact
// does.
func WithApplyReport(report func(origin any, report ApplyReport)) DocOption {
	return func(d *Doc) { d.applyReport = report }
}

// SetApplyReport sets the callback of WithApplyReport on a document already
// made, or with nil removes it. It takes the document lock.
func (d *Doc) SetApplyReport(report func(origin any, report ApplyReport)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.applyReport = report
}

// SetSplitWorkReport sets a callback that reports the readiness checks made by
// each SplitStateAsUpdateV1 call. A nil callback clears it.
//
// The callback runs synchronously while d.mu is held, immediately after the
// splitter runs, including when that run returns an error. Errors before the
// splitter runs produce no report. The callback MUST NOT call methods or
// setters on d: re-entry can deadlock. This setter takes the document lock.
//
// SplitUpdateV1 has no *Doc and emits no report. Setting this callback does not
// make the document scanBounded or change remote applies. Clone and
// ContentDoc.Copy do not copy it, as with the existing report callbacks.
func (d *Doc) SetSplitWorkReport(report func(checks int)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.splitWorkReport = report
}

// WithAllowedRoots names the root types a remote update may write under on
// this document: as each remote apply begins, the document calls roots with
// the apply's origin, and an update that names, integrates under or deletes
// under any root outside the answer is refused with ErrRootNotAllowed, rolled
// back whole as every refusal of a bounded document is, and returned as a
// RefusedUpdateError whose Root is the root's name. A nil callback, or one
// answering a nil or empty slice, allows every root, which is what a document
// without the option does.
//
// The list is a containment rule over the whole update, not a rule about the
// names it writes on the wire. An update names a root only where its decode
// resolves one by name - the first item of a root, or a map key whose slot is
// empty - and an item written beside items the document already holds names
// no root at all, since it inherits its parent from the item its origin
// names, nor does a delete range. So the apply also walks up the parents of
// every item it integrates or deletes, and refuses the update when that walk
// reaches a root the list does not name: without it a sender could overwrite
// and delete inside a root it may not touch, and only a root with nothing in
// it would be guarded. An item under a nested type is contained by the root
// above that type, so an update writing deep inside an allowed root is
// allowed; an item whose parents reach no root of the document is refused,
// since the owner cannot have allowed what is under no root of theirs.
//
// The list is what the owner allows the update to write under, not what the
// document holds: a root the document holds already is refused too when the
// list does not name it, since an owner that keeps a root of its own beside
// the ones a peer may write needs the peer's updates refused when they reach
// into it. A root the document does not hold yet is allowed by its name, so
// an update the list allows may create it.
//
// A document with an allowed-roots list is a bounded document, as one with an
// apply budget is. roots runs under the document's lock, so it must not call
// the document, and the answer is read once per apply and not retained.
func WithAllowedRoots(roots func(origin any) []string) DocOption {
	return func(d *Doc) { d.allowedRoots = roots }
}

// SetAllowedRoots sets the list of WithAllowedRoots on a document already
// made, or with nil removes it. It takes the document lock.
func (d *Doc) SetAllowedRoots(roots func(origin any) []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.allowedRoots = roots
}

// WithRefusedContent names the kinds of content a remote update may not
// carry on this document: as each remote apply begins, the document calls
// kinds with the apply's origin, and an update carrying a struct of any kind
// in the answer is refused with ErrContentNotAllowed, rolled back whole as
// every refusal of a bounded document is, and returned as a
// RefusedUpdateError. A nil callback, or one answering a nil or empty slice,
// takes every kind of content, which is what a document without the option
// does.
//
// It is for an owner whose editor writes a known subset of the format and
// whose readers cannot show the rest. A browser that sends a kind the
// owner's schema has no node for is not refused by any count: one such
// struct is one struct of a few bytes, within any budget an owner can set,
// and every reader of the document then sees content outside the schema -
// one crafted edit takes a document out of editing for everyone until a
// person repairs it. The owner names the kinds its schema cannot hold and
// the apply refuses them where it reads them, before one is integrated.
//
// The check is on the content a struct carries and not on what it says it
// is: the apply reads each struct of the update, and a struct of a refused
// kind refuses the whole update wherever in the update it sits. An update
// that carries none of the named kinds is applied exactly as it would be
// with no option set.
//
// A document with this option is a bounded document, as one with an apply
// budget is. kinds runs under the document's lock, so it must not call the
// document, and the answer is read once per apply and not retained.
func WithRefusedContent(kinds func(origin any) []ContentKind) DocOption {
	return func(d *Doc) { d.refusedContent = kinds }
}

// SetRefusedContent sets the kinds of WithRefusedContent on a document
// already made, or with nil removes it. It takes the document lock.
func (d *Doc) SetRefusedContent(kinds func(origin any) []ContentKind) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.refusedContent = kinds
}

// WithApplyCheck sets a check of what each remote update leaves the document
// holding, for an owner whose bound can only be measured on the result. An
// update's bytes do not show what it does to a document: where each item
// lands, and what a deleted format item leaves formatted, depend on what the
// document already holds. So as each remote apply (ApplyUpdate and its V1 and
// V2 forms) has integrated the update's structs and applied its delete set,
// and before its transaction commits, the document calls check with the
// apply's origin and a view of the document as the update left it
// (ApplyView).
//
// An error from check refuses the update. The apply is rolled back whole, as
// every refusal of a bounded document is (apply_rollback.go): the document is
// left as it was, byte for byte, the transaction commits as one that changed
// nothing, no observer fires, so OnUpdate relays nothing and an open update
// log records nothing, and the apply returns a RefusedUpdateError whose Err
// wraps both ErrApplyCheck and the check's error, so errors.Is and errors.As
// find either.
//
// The drain of the pending queue that ends the apply is judged on its own.
// What a drain lands is what earlier updates parked, under client IDs no
// peer has to prove are its own, and the sender whose update fills their gap
// can neither see it nor send anything smaller, so a refusal of that update
// would let one peer have every update that fills its gap refused. When the
// drain lands a parked struct or a parked delete, check runs again on the
// result, and an error there takes back the drain alone, as a drain past its
// budget is taken back: the update stands and commits, with its observers,
// and the apply returns an error wrapping ErrApplyCheckDrain and the check's
// error, which is no RefusedUpdateError, so the caller can tell it from a
// refusal of the update. The parked structs are parked again as the drain
// found them, and the queue is tried again by each apply that brings a client
// it waits on past the clock the take-back left (parkAgain): while check
// refuses what that drain lands, every such apply stands and returns
// ErrApplyCheckDrain again, and pays for one more drain and one more check.
// An owner sees it there and as a pending queue that stops falling
// (Doc.PendingStats).
//
// A check that panics refuses nothing: the apply, or its drain, is taken back
// as for an error, and the panic then reaches the caller of the apply once
// the transaction has committed and the lock is released, as a panic from
// anything else under Transact does. An owner that wants a panic to be a
// refusal recovers it in check.
//
// check runs under the document's write lock, which the apply holds, and the
// methods that read a type's content (ToString, ToDelta, Get, ToSlice,
// Entries, ToJSON and the like) take that lock: called in check, they
// deadlock, as Transact and the document's Get accessors do. check reads
// through the view, which takes no lock, reads only this document, fills no
// cache of it and refuses every read once check has returned, and through
// the reads that take no lock (Len, YXmlFragment.Children,
// YXmlElement.GetAttribute); it reads the root types whose handles it
// resolved before the apply. It cannot write: the view holds no transaction,
// and every write takes the transaction it writes in.
//
// check receives the apply's origin, as the document's other apply
// callbacks do, so an owner can pass updates it trusts, such as its own load
// from storage, without measuring them. It is not called for an apply that
// changed nothing (one whose structs the document already held, or that only
// parked, which SetWaitingCheck can judge), for an apply refused before it
// reached the check, or for a local
// transaction.
//
// Cost: check runs under the document's write lock once for each remote
// apply that changes the document, after the update integrates and before
// the commit, and once more for an apply whose drain lands parked content.
// What it costs is added to each such apply, and every other reader and
// writer of the document waits for it, so it must cost in proportion to the
// change and not to the document - ApplyView.ChangedTypes names the types
// the apply changed - or every keystroke pays for the whole document. To
// decide whether to call it, the library reads the apply's delete set and
// the clocks of the clients the apply added structs for, and for a drain
// that found parked structs or parked deletes walks the store's clients and
// sums the transaction's delete ranges; a drain that found neither is not
// judged.
//
// A document with a check is a bounded document, as one with an apply budget
// is: it applies every remote update whole or not at all, and refuses a
// remote update carrying a subdocument or a move. Each apply reads the check
// once as it begins, into the journal it keeps, so no apply runs a check
// without the journal that takes back what the check refuses.
// SetJudgedOrigins can select which remote origins keep this journal and run
// the bounds and check; other origins then follow the unbounded apply path.
func WithApplyCheck(check func(origin any, view *ApplyView) error) DocOption {
	return func(d *Doc) { d.applyCheck = check }
}

// SetApplyCheck sets the check of WithApplyCheck on a document already made,
// or with nil removes it, for an owner that loads trusted state first and
// checks what arrives after it. It takes the document lock, so it waits for
// an apply in flight, and the next apply reads the check it sets.
func (d *Doc) SetApplyCheck(check func(origin any, view *ApplyView) error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.applyCheck = check
}

// SetWaitingCheck sets a check for a remote apply that changes nothing and leaves
// structs of its update waiting in the guarded queue (SetGuardedParking). The apply
// check is not called for such an apply.
//
// It is called as the apply check is, before the commit and under the document's write
// lock, and what it refuses is refused in the same way: the error wraps ErrApplyCheck
// and the check's own error, and nothing of the update waits. The view's Inserted,
// EachInserted and EachDeleted show nothing. With SetStagedReplay, FramePart names the
// clocks that wait from this apply on. EachPendingDelete shows the deletions that wait.
//
// An apply that changes something has the apply check alone, also where a part of it
// waits. A repeat of what waits already, a deletion that waits alone and a guarded
// landing have no check of this kind. A document with no apply check does not use it.
// Nil removes it. It takes the document's write lock.
func (d *Doc) SetWaitingCheck(check func(origin any, view *ApplyView) error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.waitingCheck = check
}

// updateSub pairs a unique subscription ID with its callback so that
// unsubscribe closures can find and remove the right entry even when
// callbacks are removed out-of-order.
type updateSub struct {
	id uint64
	fn func([]byte, any)
}

// transactionSub pairs a unique subscription ID with a post-transaction callback.
type transactionSub struct {
	id uint64
	fn func(*Transaction)
}

// SubdocsEvent reports subdocument lifecycle changes for one transaction. The
// slices are freshly allocated per fire; do not retain or mutate them.
type SubdocsEvent struct {
	Added   []*Doc
	Removed []*Doc
	Loaded  []*Doc
}

// subdocsSub pairs a unique subscription ID with an OnSubdocs callback.
type subdocsSub struct {
	id uint64
	fn func(SubdocsEvent)
}

// Doc is the root of a Yjs collaborative document.
// All shared types (YArray, YMap, YText, …) live inside a Doc.
type Doc struct {
	clientID       ClientID      // read and written under mu, or before the doc is shared
	sharedClientID atomic.Uint64 // clientID's copy for ClientID, read without mu
	gc             bool
	guid           string // guid identifies this document (for subdocument embedding). Defaults to a random uuidv4 (see New) unless set with WithGUID.
	// linkMu guards shouldLoad, collectionID, item, parent and detached. It is a leaf lock:
	// no other lock is taken while it is held, so a parent's transaction can
	// take it, also for a document embedded in itself.
	linkMu          sync.Mutex
	shouldLoad      bool
	autoLoad        bool
	collectionID    string
	meta            any   // subdocument meta from Yjs opts, written back unchanged
	item            *Item // set on integrate when this Doc is embedded as a subdocument (#63)
	parent          *Doc  // document that owns item
	detached        bool  // true once an embedded Doc is removed or destroyed
	subdocs         map[string]*Doc
	onSubdocs       []subdocsSub
	maxPendingItems int // 0 = use defaultMaxPendingItems; see WithMaxPendingItems and #46
	// maxPendingDeleteRanges is WithMaxPendingDeleteRanges's cap, 0 for none
	// of its own.
	maxPendingDeleteRanges int
	noFormatCleanup        bool // see WithFormatCleanup
	// maxIntegrateScan is the scan bound of WithMaxIntegrateScan; zero or
	// negative for none. integrateScanBudget is the budget of
	// WithIntegrateScanBudget, which takes the bound's place while set.
	maxIntegrateScan    int
	integrateScanBudget func(origin any) int
	// applyBudget is the budget of WithApplyBudget, allowedRoots the list of
	// WithAllowedRoots, refusedContent the kinds of WithRefusedContent,
	// applyReport the callback of WithApplyReport and applyCheck the check
	// of WithApplyCheck, waitingCheck that of SetWaitingCheck, each nil for none.
	// applying is the running tally
	// of the remote apply on this document, between beginRemoteApply and
	// endRemoteApply and nil at every other time: the decode counts against
	// the budget through the document, since the decoders it counts in are
	// shared with the merge and snapshot decoders, which have no apply and
	// pass a document that holds no tally (applyTally).
	applyBudget      func(origin any) ApplyBudget
	allowedRoots     func(origin any) []string
	refusedContent   func(origin any) []ContentKind
	applyReport      func(origin any, report ApplyReport)
	applyCheck       func(origin any, view *ApplyView) error
	waitingCheck     func(origin any, view *ApplyView) error
	judgedOrigins    func(origin any) bool
	unjudgedApply    bool
	landingApply     bool
	guardedParking   bool
	guarded          *guardedQueue
	guardedObservers int
	guardedProgress  uint64
	onGuardedRefused func([]ID, error)
	stagedReplay     func(origin any) []OwedPart
	guardedRetry     func(origin any, progress uint64) bool
	refusalNote      func(view *ApplyView, items []ID, cause error)
	onGuardedCommit  []updateSub
	commitNote       func(txn *Transaction, view *ApplyView) any
	keepCommitFacts  bool
	deleteOwners     func(origin any) []DeleteOwner
	beforeDeletes    func(v *ApplyView, step DeleteStep) any
	afterDeletes     func(v *ApplyView, step DeleteStep) any
	applying         *applyTally
	// discardRefusedDrain is SetDiscardRefusedDrain's setting, and parkedBy
	// and parkedDsBy, kept only while it is on, the origin of the apply that
	// parked each struct the pending queue holds, and the delete ranges the
	// applies of each origin parked, pruned to what the pending deletes hold
	// (recordParkedOrigins); parkedByPeak is the most entries parkedBy has
	// held since it was made (shrinkParkedBy), and parkedDsByRanges counts
	// parkedDsBy's ranges.
	discardRefusedDrain bool
	parkedBy            map[*Item]any
	parkedByPeak        int
	parkedDsBy          []parkedDeletesBy
	parkedDsByRanges    int

	// splitWorkReport is the callback of SetSplitWorkReport, nil for none.
	splitWorkReport func(checks int)

	store *StructStore
	share map[string]sharedType // named root types

	// mu guards all document state. Transact and observer registration hold the
	// write lock; read-only methods (Get, ToSlice, Keys, etc.) hold the read
	// lock. Read methods must NOT be called from inside a Transact callback —
	// Transact holds the write lock and a nested RLock would deadlock.
	mu sync.RWMutex

	// subIDGen is a monotonically increasing counter used to issue unique IDs
	// to each observer subscription, enabling correct out-of-order unsubscribe.
	subIDGen uint64

	// onUpdate observers fire after each committed transaction that adds or
	// deletes something, with the encoded incremental V1 update bytes and the
	// transaction origin.
	onUpdate []updateSub

	// onAfterTxn observers fire after each committed transaction with the full
	// Transaction, which carries beforeState, afterState, deleteSet and Local.
	// Used by UndoManager; also available to application code that needs
	// richer change metadata than the binary update alone provides.
	onAfterTxn []transactionSub

	// undoManagerCount tracks how many UndoManagers are currently attached to
	// this doc. While count > 0, transaction-commit auto-GC (#78 H1) is
	// suppressed because UndoManager.applyStackItem must be able to flip
	// Deleted=false on items it captured — which requires their original
	// Content to still be present. Mutated under d.mu.
	undoManagerCount int

	// updateLogs are the open update logs (OpenUpdateLog). A committing
	// transaction appends its update to each under d.mu; a closed log is
	// dropped at the next commit.
	updateLogs []*UpdateLog
}

// ClientID returns the document's client identifier. A remote transaction
// that changes this document's own client's clock gives it a new random one
// when it commits, as Yjs does.
func (d *Doc) ClientID() ClientID {
	return ClientID(d.sharedClientID.Load())
}

// setClientID sets the document's client identifier; called under mu once the
// doc is shared.
func (d *Doc) setClientID(id ClientID) {
	d.clientID = id
	d.sharedClientID.Store(uint64(id))
}

// GUID returns the document's identifier. Every Doc has one — a random uuidv4 by default (Yjs parity), or the value passed to WithGUID.
func (d *Doc) GUID() string {
	return d.guid
}

// AutoLoad returns whether this subdocument should be auto-loaded by remote peers.
func (d *Doc) AutoLoad() bool {
	return d.autoLoad
}

// ShouldLoad returns whether a provider should sync this doc now.
func (d *Doc) ShouldLoad() bool {
	d.linkMu.Lock()
	defer d.linkMu.Unlock()
	return d.shouldLoad
}

// CollectionID returns the optional subdocument collection identifier. A
// subdocument without one takes its parent's when it is added, as in Yjs.
func (d *Doc) CollectionID() string {
	d.linkMu.Lock()
	defer d.linkMu.Unlock()
	return d.collectionID
}

// inheritCollectionID gives d the collection ID id when d has none, as Yjs
// cleanupTransactions does for each added subdocument.
func (d *Doc) inheritCollectionID(id string) {
	d.linkMu.Lock()
	defer d.linkMu.Unlock()
	if d.collectionID == "" {
		d.collectionID = id
	}
}

// Load signals that this subdocument's data should be synced. On a subdocument
// it sets shouldLoad=true and emits a subdocs "loaded" event on the parent; on a
// root doc it just sets shouldLoad=true. Safe to call multiple times.
//
// On an embedded subdocument, Load opens a transaction on the PARENT document,
// so it MUST NOT be called from inside the parent's Transact closure
// (re-entrant lock — same footgun as GetText-in-Transact).
func (d *Doc) Load() {
	d.linkMu.Lock()
	if d.shouldLoad {
		d.linkMu.Unlock()
		return
	}
	d.shouldLoad = true
	item, parent := d.item, d.parent
	d.linkMu.Unlock()
	if item == nil {
		return
	}
	parent.Transact(func(txn *Transaction) {
		// item can be deleted after Load copied it under linkMu and before this
		// parent transaction starts. Do not report a loaded event for that
		// removed item. A detached subdocument clears d.item and returns above.
		if item.Deleted {
			return
		}
		txn.addSubdocLoaded(d)
	})
}

// attachSubdoc records the item and parent together under linkMu and returns
// the load request that integration must report.
func (d *Doc) attachSubdoc(item *Item, parent *Doc) bool {
	d.linkMu.Lock()
	defer d.linkMu.Unlock()
	if d.item != nil || d.detached {
		panic(ErrSubdocAlreadyIntegrated)
	}
	d.item, d.parent = item, parent
	return d.shouldLoad
}

// detachSubdoc drops links that would otherwise retain the former parent.
func (d *Doc) detachSubdoc(item *Item) {
	d.linkMu.Lock()
	defer d.linkMu.Unlock()
	if d.item == item {
		d.item, d.parent, d.detached = nil, nil, true
	}
}

// unlinkSubdoc gives d, the subdocument of item, a parked holder a drain taken
// back had landed, the links it had as it waited: none, and not detached
// (drainParked). The drain attached d to item, and detached it again when it
// also deleted item; either is undone, so the drain that lands item later
// attaches d once (attachSubdoc). Links d has to another holder stay.
func (d *Doc) unlinkSubdoc(item *Item) {
	d.linkMu.Lock()
	defer d.linkMu.Unlock()
	if d.item == item || d.item == nil && d.detached {
		d.item, d.parent, d.detached = nil, nil, false
	}
}

// reattachSubdoc puts back the links detachSubdoc dropped, where the apply
// that deleted item is rolled back whole and item is alive again
// (applyJournal.rollBackTo). Without it a refused update leaves the
// subdocument detached though the document still holds the item that carries
// it: Load would set shouldLoad and tell no one, because a detached
// subdocument has no parent to open a transaction on.
func (d *Doc) reattachSubdoc(item *Item, parent *Doc) {
	d.linkMu.Lock()
	defer d.linkMu.Unlock()
	if d.item == nil && d.detached {
		d.item, d.parent, d.detached = item, parent, false
	}
}

// scanBounded is whether d bounds what its remote updates may do, by a scan
// bound (WithMaxIntegrateScan), a scan budget (WithIntegrateScanBudget), an
// apply budget (WithApplyBudget), an allowed-roots list (WithAllowedRoots), a
// set of refused content kinds (WithRefusedContent), a report of what each
// apply left it at (WithApplyReport) or a check of what each apply left it
// holding (WithApplyCheck), and so applies each whole or not at all. Its
// caller holds d.mu.
//
// The budget, the list, the set and the check are in it because their
// refusals are rollbacks like the scan bound's: a document that refuses an
// apply keeps the journal beginRemoteApply takes, and without it there would
// be nothing to roll an apply back to and the refused update would stand,
// half integrated. The report is in it because the journal is where the
// counts it carries are kept (applyTally): a document that only watches is
// bounded like one that refuses, which is what WithApplyReport says it is.
func (d *Doc) scanBounded() bool {
	return !d.unjudgedApply && (d.landingApply || d.integrateScanBudget != nil || d.maxIntegrateScan > 0 ||
		d.applyBudget != nil || d.allowedRoots != nil || d.refusedContent != nil ||
		d.applyReport != nil || d.applyCheck != nil)
}

// applyScanLimit is the most items the conflict scans of a remote apply with
// origin may pass on d, or 0 for no limit: what d's budget returns for origin
// when it has one, otherwise its bound. Its caller holds d.mu.
func (d *Doc) applyScanLimit(origin any) int {
	if d.integrateScanBudget != nil {
		return max(d.callIntegrateScanBudget(origin), 0)
	}
	return max(d.maxIntegrateScan, 0)
}

// callIntegrateScanBudget calls the WithIntegrateScanBudget callback and tags a
// panic it raises as budgetCallbackPanic, so the apply's recovery names the
// callback (recoveredApplyErr) rather than item integration. The caller holds
// d.mu, as the callback contract requires.
func (d *Doc) callIntegrateScanBudget(origin any) (n int) {
	defer func() {
		if r := recover(); r != nil {
			panic(budgetCallbackPanic{"WithIntegrateScanBudget", r})
		}
	}()
	return d.integrateScanBudget(origin)
}

// callApplyBudget calls the WithApplyBudget callback, tagging a panic it
// raises as callIntegrateScanBudget does; the caller holds d.mu.
func (d *Doc) callApplyBudget(origin any) (budget ApplyBudget) {
	defer func() {
		if r := recover(); r != nil {
			panic(budgetCallbackPanic{"WithApplyBudget", r})
		}
	}()
	return d.applyBudget(origin)
}

// callAllowedRoots calls the WithAllowedRoots callback, tagging a panic it
// raises as callIntegrateScanBudget does; the caller holds d.mu.
func (d *Doc) callAllowedRoots(origin any) (roots []string) {
	defer func() {
		if r := recover(); r != nil {
			panic(budgetCallbackPanic{"WithAllowedRoots", r})
		}
	}()
	return d.allowedRoots(origin)
}

// callRefusedContent calls the WithRefusedContent callback, tagging a panic
// it raises as callIntegrateScanBudget does; the caller holds d.mu.
func (d *Doc) callRefusedContent(origin any) (kinds []ContentKind) {
	defer func() {
		if r := recover(); r != nil {
			panic(budgetCallbackPanic{"WithRefusedContent", r})
		}
	}()
	return d.refusedContent(origin)
}

// maxPendingItemsLimit returns the effective cap on the pending queue depth.
func (d *Doc) maxPendingItemsLimit() int {
	if d.maxPendingItems <= 0 {
		return defaultMaxPendingItems
	}
	return d.maxPendingItems
}

// maxPendingDeleteRangesLimit returns the effective cap on parked delete
// ranges: WithMaxPendingDeleteRanges's, else WithMaxPendingItems's.
func (d *Doc) maxPendingDeleteRangesLimit() int {
	if d.maxPendingDeleteRanges > 0 {
		return d.maxPendingDeleteRanges
	}
	return d.maxPendingItemsLimit()
}

// callMayParkDeletes calls an apply budget's MayParkDeletes, tagging a panic
// it raises as callApplyBudget does; the caller holds d.mu.
func callMayParkDeletes(may func(ClientID) bool, client ClientID) bool {
	defer func() {
		if r := recover(); r != nil {
			panic(budgetCallbackPanic{"ApplyBudget.MayParkDeletes", r})
		}
	}()
	return may(client)
}

// uuidV4 returns a random RFC-4122 v4 UUID string. Used as the default document
// guid so every Doc has a stable unique id for subdocument embedding (Yjs
// parity: Yjs defaults guid to uuidv4()). No external dependency.
func uuidV4() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Errorf("crypto/rand failed: %w", err))
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	var guid [36]byte
	hex.Encode(guid[0:8], b[0:4])
	guid[8] = '-'
	hex.Encode(guid[9:13], b[4:6])
	guid[13] = '-'
	hex.Encode(guid[14:18], b[6:8])
	guid[18] = '-'
	hex.Encode(guid[19:23], b[8:10])
	guid[23] = '-'
	hex.Encode(guid[24:36], b[10:16])
	return string(guid[:])
}

// NewClientID generates a fresh ClientID via crypto/rand.
//
// The 32-bit space matches Yjs JS upstream (which uses uint32 to stay within
// JavaScript's Number.MAX_SAFE_INTEGER). With uniform random distribution, the
// birthday-bound for collisions is around 65k peers — beyond that, collisions
// become probable. For multi-tenant deployments, callers may want to coordinate
// IDs externally; the random generation here is a collision-avoidance
// heuristic, not an authentication primitive. See SECURITY.md.
func NewClientID() ClientID {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand.Read returning error is unrecoverable — process is broken.
		panic(fmt.Errorf("crypto/rand failed: %w", err))
	}
	return ClientID(binary.BigEndian.Uint32(b[:]))
}

// New creates a new Doc with a randomly generated ClientID.
func New(opts ...DocOption) *Doc {
	d := &Doc{
		gc:         true,
		guid:       uuidV4(),
		shouldLoad: true,
		store:      newStructStore(),
		share:      make(map[string]sharedType),
		subdocs:    make(map[string]*Doc),
	}
	d.setClientID(NewClientID())
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// rawType is a placeholder sharedType created during update decoding when the
// concrete type (YArray, YMap, YText, …) is not yet known. It is upgraded
// transparently the first time the user calls GetArray/GetMap/GetText/etc.
type rawType struct {
	abstractType
}

func (r *rawType) baseType() *abstractType { return &r.abstractType }
func (r *rawType) prepareFire(_ *Transaction, _ changedType) func() {
	return nil // rawType has no observers
}

// getOrCreateType returns the abstractType for a named root type, creating a
// rawType placeholder if none exists yet. Must be called with d.mu already held
// (i.e., from within a Transact callback or another locked helper).
func (d *Doc) getOrCreateType(name string) *abstractType {
	if t, ok := d.share[name]; ok {
		return t.baseType()
	}
	r := &rawType{}
	r.doc = d
	r.owner = r
	r.name = name
	d.share[name] = r
	return &r.abstractType
}

// upgradeRawType moves raw's state into dst, stores dst in d.share[name], and
// repoints every struct parented to raw: integrated ones all sit on its list,
// and parked ones would otherwise integrate into the discarded placeholder.
// Must be called with d.mu held.
func (d *Doc) upgradeRawType(raw *rawType, dst sharedType, name string) {
	at := dst.baseType()
	*at = raw.abstractType // copy all fields (doc, start, itemMap, length, item, name)
	at.owner = dst
	at.cleanFormatting = false
	d.reparentRoot(&raw.abstractType, at)
	d.share[name] = dst
}

// reparentRoot updates links without changing the state of either root.
func (d *Doc) reparentRoot(from, to *abstractType) {
	for item := to.start; item != nil; item = item.Right {
		item.Parent = to
	}
	if d.store.pending != nil {
		for _, item := range d.store.pending.items {
			if item != nil && item.Parent == from {
				item.Parent = to
			}
		}
	}
}

// panicRootTypeMismatch keeps a named root's concrete shared type stable. A
// root accessor with a different type must not replace the root and discard
// its contents.
func panicRootTypeMismatch(name string, existing sharedType, requested string) {
	panic(fmt.Errorf("%w: root %q has type %T; cannot access it as %s", ErrRootTypeMismatch, name, existing, requested))
}

// getArrayLocked is the lock-free body of GetArray. Callers must hold d.mu —
// either Doc.GetArray (takes it) or Transaction.GetArray (Transact holds it).
func (d *Doc) getArrayLocked(name string) *YArray {
	if t, ok := d.share[name]; ok {
		if arr, ok := t.(*YArray); ok {
			return arr
		}
		if raw, ok := t.(*rawType); ok {
			arr := &YArray{}
			d.upgradeRawType(raw, arr, name)
			return arr
		}
		panicRootTypeMismatch(name, t, "*crdt.YArray")
	}
	arr := &YArray{}
	arr.doc = d
	arr.owner = arr
	arr.name = name
	d.share[name] = arr
	return arr
}

// GetArray returns the named root YArray, creating it if it does not exist.
// It panics if that name already belongs to a different root type.
// It takes the document lock — inside a Transact callback use txn.GetArray
// instead (see Transact and GetText for the locking contract; issue #138).
func (d *Doc) GetArray(name string) *YArray {
	checkUTF8("Doc.GetArray", "name", name)
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.getArrayLocked(name)
}

// getMapLocked is the lock-free body of GetMap. Callers must hold d.mu —
// either Doc.GetMap (takes it) or Transaction.GetMap (Transact holds it).
func (d *Doc) getMapLocked(name string) *YMap {
	if t, ok := d.share[name]; ok {
		if m, ok := t.(*YMap); ok {
			return m
		}
		if raw, ok := t.(*rawType); ok {
			m := &YMap{}
			d.upgradeRawType(raw, m, name)
			return m
		}
		panicRootTypeMismatch(name, t, "*crdt.YMap")
	}
	m := &YMap{}
	m.doc = d
	m.owner = m
	m.name = name
	d.share[name] = m
	return m
}

// GetMap returns the named root YMap, creating it if it does not exist.
// It panics if that name already belongs to a different root type.
// It takes the document lock — inside a Transact callback use txn.GetMap
// instead (see Transact and GetText for the locking contract; issue #138).
func (d *Doc) GetMap(name string) *YMap {
	checkUTF8("Doc.GetMap", "name", name)
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.getMapLocked(name)
}

// getTextLocked is the lock-free body of GetText. Callers must hold d.mu —
// either Doc.GetText (takes it) or Transaction.GetText (Transact holds it).
func (d *Doc) getTextLocked(name string) *YText {
	if t, ok := d.share[name]; ok {
		if txt, ok := t.(*YText); ok {
			return txt
		}
		if raw, ok := t.(*rawType); ok {
			txt := &YText{}
			d.upgradeRawType(raw, txt, name)
			return txt
		}
		panicRootTypeMismatch(name, t, "*crdt.YText")
	}
	txt := &YText{}
	txt.doc = d
	txt.owner = txt
	txt.name = name
	d.share[name] = txt
	return txt
}

// GetText returns the named root YText, creating it if it does not exist.
// It panics if that name already belongs to a different root type.
//
// GetText takes the document lock and therefore MUST NOT be called from
// inside a Transact callback — that self-deadlocks a non-reentrant lock,
// silently (issue #138). Inside a transaction use txn.GetText, or resolve
// the handle first:
//
//	txt := doc.GetText("t")
//	doc.Transact(func(txn *crdt.Transaction) { txt.Insert(txn, 0, "hi", nil) })
func (d *Doc) GetText(name string) *YText {
	checkUTF8("Doc.GetText", "name", name)
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.getTextLocked(name)
}

// buildPhase2 runs under d.mu (called from Transact while the lock is held)
// and returns a closure that fires all observers in the correct order.
// The closure must be invoked OUTSIDE d.mu — observers may re-enter Doc
// methods that acquire d.mu, which would deadlock under the lock.
// The closure takes the update collectAndEncodeLocked returned; OnUpdate
// observers run only when it is not nil.
//
// Returns nil when there is nothing to fire: no observers, or a remote apply
// rolled back (boundedApplyState.rolledBack) or refused (Transaction.refused).
// A type whose event cannot be built is skipped, and the last such panic is
// returned for the caller to re-raise once the other observers have fired.
func buildPhase2(d *Doc, txn *Transaction) (phase2 func(update []byte), panicked any) {
	// A remote apply rolled back (apply_rollback.go), or refused before it
	// began to integrate, left the document as it was: there is nothing to
	// tell any observer.
	if txn.boundedApply != nil && txn.boundedApply.rolledBack || txn.refused {
		return nil, nil
	}
	// A test can make building the events panic here (internal/seam).
	seam.Run("crdt.buildPhase2", txn.Origin)
	// Snapshot per-type observer closures and deep-observer chains while the
	// write lock is held. prepareFire copies each type's observer slice and
	// builds the event struct, so concurrent Observe/Unobserve calls (which also
	// hold the write lock) cannot race with the fire loop below (N-C1). Walking
	// up from each changed type in order gives Yjs's changedParentTypes order.
	// The changed types in the order the transaction first changed each one,
	// which its entries hold. A transaction that changed up to eight types
	// orders them in this call's own buffer.
	var orderBuf [8]*abstractType
	changed := orderBuf[:0]
	if len(txn.changed) > len(orderBuf) {
		changed = make([]*abstractType, 0, len(txn.changed))
	}
	changed = changed[:len(txn.changed)]
	for t, c := range txn.changed {
		changed[c.order] = t
	}
	defer func() {
		for _, t := range changed {
			for current := t; current != nil && current.deepVisited; {
				current.deepVisited = false
				if current.item == nil {
					break
				}
				current = current.item.Parent
			}
		}
	}()
	var fireFns []func()
	type deepEntry struct {
		fns []func(*Transaction)
	}
	var deepSnap []deepEntry
	for _, t := range changed {
		// Yjs calls no observer for a type that is deleted when the
		// transaction ends, so such a text cannot start the format cleanup.
		if t.item != nil && t.item.Deleted {
			txn.skipCleanup(t)
			continue
		}
		if t.owner != nil {
			fn, p := prepareFireRecovered(t.owner, txn, txn.changed[t])
			if p != nil {
				// Its observers never run, so, as in Yjs, it takes no part in
				// the format cleanup.
				txn.skipCleanup(t)
				panicked = p // the last wins, as in lib0's callAll
			}
			if fn != nil {
				fireFns = append(fireFns, fn)
			}
		}
		current := t
		for current != nil {
			if current.deepVisited {
				break
			}
			current.deepVisited = true
			if len(current.deepObservers) > 0 {
				fns := make([]func(*Transaction), len(current.deepObservers))
				for i, s := range current.deepObservers {
					fns[i] = s.fn
				}
				deepSnap = append(deepSnap, deepEntry{fns})
			}
			if current.item != nil {
				current = current.item.Parent
			} else {
				break
			}
		}
	}
	txn.typeObserved = len(fireFns) > 0

	// Snapshot OnUpdate and OnAfterTransaction callbacks.
	onUpdateSnap := make([]func([]byte, any), len(d.onUpdate))
	for i, s := range d.onUpdate {
		onUpdateSnap[i] = s.fn
	}
	onAfterTxnSnap := make([]func(*Transaction), len(d.onAfterTxn))
	for i, s := range d.onAfterTxn {
		onAfterTxnSnap[i] = s.fn
	}
	var onGuardedCommitSnap []func([]byte, any)
	if len(d.onGuardedCommit) > 0 && isGuardedCommitOrigin(txn.Origin) {
		onGuardedCommitSnap = make([]func([]byte, any), len(d.onGuardedCommit))
		for i, s := range d.onGuardedCommit {
			onGuardedCommitSnap[i] = s.fn
		}
	}

	// #63 — reconcile the subdoc registry and build the event under the lock.
	// This runs ABOVE the early-return below so GetSubdocs()/GetSubdocGUIDs()
	// reflect adds/removes even when there are zero OnSubdocs observers.
	hasSubdocs := len(txn.subdocsAdded)+len(txn.subdocsRemoved)+len(txn.subdocsLoaded) > 0
	var subdocsEv SubdocsEvent
	if hasSubdocs {
		parentCollectionID := d.CollectionID()
		for sd := range txn.subdocsAdded {
			sd.inheritCollectionID(parentCollectionID)
			d.subdocs[sd.guid] = sd
			subdocsEv.Added = append(subdocsEv.Added, sd)
		}
		for sd := range txn.subdocsRemoved {
			delete(d.subdocs, sd.guid)
			subdocsEv.Removed = append(subdocsEv.Removed, sd)
		}
		for sd := range txn.subdocsLoaded {
			subdocsEv.Loaded = append(subdocsEv.Loaded, sd)
		}
	}
	onSubdocsSnap := make([]func(SubdocsEvent), len(d.onSubdocs))
	for i, s := range d.onSubdocs {
		onSubdocsSnap[i] = s.fn
	}

	if len(fireFns) == 0 && len(deepSnap) == 0 && len(onUpdateSnap) == 0 &&
		len(onAfterTxnSnap) == 0 && len(onGuardedCommitSnap) == 0 && (!hasSubdocs || len(onSubdocsSnap) == 0) {
		return nil, panicked
	}

	return func(update []byte) {
		// Deferred in reverse of Yjs's order (type and deep observers,
		// afterTransaction, update, guardedCommit, subdocs), so each group
		// still runs when an earlier one panics, as Yjs runs its type and deep
		// observers.
		if hasSubdocs {
			defer callAll(onSubdocsSnap, func(fn func(SubdocsEvent)) { fn(subdocsEv) })
		}
		if update != nil && len(onGuardedCommitSnap) > 0 {
			defer callAll(onGuardedCommitSnap, func(fn func([]byte, any)) { fn(update, txn.Origin) })
		}
		if update != nil {
			defer callAll(onUpdateSnap, func(fn func([]byte, any)) { fn(update, txn.Origin) })
		}
		defer callAll(onAfterTxnSnap, func(fn func(*Transaction)) { fn(txn) })
		defer callAll(deepSnap, func(de deepEntry) {
			callAll(de.fns, func(fn func(*Transaction)) { fn(txn) })
		})
		// Deferred, so the format cleanup is decided even when a type observer
		// panics; a text whose own observer panicked takes no part, as in Yjs.
		// Read when the closure runs: prepareRemoteCleanup sets it afterwards.
		if txn.cleanup == cleanupAfterTypeObservers {
			defer d.decideFormattingCleanup(txn)
		}
		callAll(fireFns, func(fn func()) { fn() })
	}, panicked
}

// prepareFireRecovered returns t's fire function, or the panic its
// prepareFire raised, so one type's failure skips only its own observers.
func prepareFireRecovered(t sharedType, txn *Transaction, changes changedType) (fn func(), panicked any) {
	defer func() { panicked = recover() }()
	return t.prepareFire(txn, changes), nil
}

// callAll calls fn on each element of xs. When a call panics, it makes the
// remaining calls before the panic goes on, as lib0's callAll does for Yjs
// observers; a later panic replaces an earlier one, as in Yjs.
func callAll[T any](xs []T, fn func(T)) {
	i := 0
	defer func() {
		if i < len(xs) {
			callAll(xs[i+1:], fn)
		}
	}()
	for ; i < len(xs); i++ {
		fn(xs[i])
	}
}

// collectAndEncodeLocked runs txn's GC and then encodes txn's update for the
// OnUpdate observers, as Yjs cleanupTransactions encodes the update after
// tryGcDeleteSet, so content txn both inserted and deleted is sent as
// ContentDeleted. As in Yjs, the update carries only txn's deletions, sorted
// and merged, and a transaction that adds and deletes nothing has none. The
// open update logs take the same update, and what txn parked beside it
// (parkedUpdate), under the lock, so they hold in commit order every commit
// OnUpdate is called for, and every commit that parked something without
// changing the document (an empty update beside its parked one, though
// OnUpdate is not called for it). A commit that changes nothing and parks
// nothing is not logged, as OnUpdate is not called for it, unless it is one that
// only tells of an owed part (SetStagedReplay). A commit whose
// observer events could not be built changes the document with no observer
// phase, so OnUpdate is not called for it either: it is logged, marked
// unobserved (LoggedUpdate.Unobserved). A remote apply rolled back or refused
// logs nothing: the document is as it was before it. Caller must hold d.mu.
//
// When an UndoManager is attached we skip auto-GC: undoing a deletion
// re-inserts a COPY of the deleted item's content (applyStackItem →
// redoItem), which only works if that original content is still present.
// Yjs handles this with a per-item keep flag; we take the conservative
// position of disabling auto-GC entirely while any UndoManager is
// registered. RunGC remains available as the explicit manual entry point.
func collectAndEncodeLocked(d *Doc, txn *Transaction) (update []byte, notePanic any) {
	if txn.boundedApply != nil && txn.boundedApply.rolledBack || txn.refused {
		// The apply left the document as it was: nothing to collect, encode,
		// log or report as landed.
		return nil, nil
	}
	if d.gc && d.undoManagerCount == 0 {
		gcTxnDeleteSet(d, txn)
	}
	changed := txn.changesDoc()
	txn.keepRemainingParks()
	recordParkedOrigins(d, txn)
	if txn.landed != nil {
		*txn.landed = encodeTxnV1Locked(txn)
	}
	if p := d.store.parked; p != nil && len(p.grown) > 0 {
		// Log the extension without treating it as this apply's own arrival
		// in the parked-origin record or landed update.
		txn.noteParked(p.grown)
	}
	var parked, guarded []byte
	if len(d.updateLogs) > 0 {
		parked = parkedUpdate(d)
		guarded = guardedUpdate(txn)
	}
	discarded := false
	if state := txn.boundedApply; state != nil {
		discarded = state.discardedStructs > 0 || state.discardedRanges > 0
	}
	logged := len(d.updateLogs) > 0 && (changed || parked != nil || guarded != nil || discarded || txn.frame.settles())
	landing, isLanding := txn.Origin.(*GuardedLanding)
	isLanding = isLanding && landing != nil
	var encoded []byte
	if changed && (len(d.onUpdate) > 0 || txn.outcome != nil || isLanding) || logged {
		encoded = encodeV1Locked(d, txn.beforeState, cloneDeleteSet(txn.deleteSet))
		if changed {
			update = encoded
		}
	}
	// The outcome and a landing's origin share the one commit encode.
	if txn.outcome != nil {
		txn.outcome.Integrated = update
	}
	if isLanding {
		landing.Update = update
	}
	var note any
	if d.commitNote != nil && (changed || hasNewlyParked(d.store) || discarded || len(txn.newlyGuarded()) > 0 || len(txn.stepsSoFar()) > 0 || txn.frame.settles()) {
		note, notePanic = d.noteCommit(txn)
	}
	if len(d.updateLogs) > 0 {
		d.appendUpdateLogs(logged, LoggedUpdate{Update: encoded, Parked: parked, Guarded: guarded, Origin: txn.Origin, Note: note, Unobserved: changed && txn.observersDropped})
	}
	return update, notePanic
}

// commitLocked finishes txn under d.mu: it builds the observer phase, decides
// a remote transaction's format cleanup, and then runs the GC and the encode,
// so no goroutine sees a partly collected state and the observer events see
// the content the GC removes. While a panic unwinds (panicking), a second
// panic here is dropped. One in the GC or the encode drops the observer phase,
// whose update would be missing, and the format cleanup, and logs the commit as
// unobserved, with no update: a reader of the log must learn that the document
// holds more than it was told. A type's failure to build its event
// (a panic in its prepareFire) skips only that type's observers: the commit
// completes, every other observer fires, and the panic is returned as built,
// for the caller to raise after the observer phase. Otherwise a panic while
// the events are built or the cleanup is decided is returned as built, for the
// caller to raise once d.mu is released, with no observer phase; the GC, the
// encode and the update logs still run, since the transaction's changes stand,
// and the logs mark the commit unobserved (Transaction.observersDropped), as
// they do when a second panic in building the events is dropped.
// A panic in the commit note is also returned as built, but does not stop
// observers or format cleanup.
func commitLocked(d *Doc, txn *Transaction, panicking bool) (phase2 func([]byte), update []byte, cleanup bool, built any) {
	var firePanic any
	func() {
		defer func() {
			if r := recover(); r != nil {
				phase2, txn.observersDropped = nil, true
				if !panicking {
					built = r
				}
			}
		}()
		// A transaction that never reached finishTransactionLocked, the format
		// cleanup's or one whose fn panicked, still holds its deletions whole.
		txn.facts().takeDeletes(txn)
		phase2, firePanic = buildPhase2(d, txn)
		cleanup = !panicking && d.prepareRemoteCleanup(txn)
	}()
	func() {
		defer func() {
			if r := recover(); r != nil {
				phase2, update, cleanup = nil, nil, false
				txn.observersDropped = true
				d.appendUpdateLogs(true, LoggedUpdate{Origin: txn.Origin, Unobserved: true})
				if !panicking && built == nil {
					built = r
				}
			}
		}()
		var notePanic any
		update, notePanic = collectAndEncodeLocked(d, txn)
		if !panicking && built == nil {
			built = notePanic
		}
	}()
	// An observer that keeps the *Transaction must not keep what it deleted.
	txn.frame = nil
	if x := txn.extras; x != nil {
		x.facts, x.bisected, x.deleteSteps = commitFacts{}, bisectedText{}, nil
	}
	if built == nil && !panicking {
		built = firePanic
	}
	return phase2, update, cleanup, built
}

// transactInternal is the shared transaction entry point that Transact,
// TransactContext, TransactE, and TransactContextE all delegate to. It
// acquires d.mu, runs fn under the lock with panic-safe cleanup, fires
// Phase 2 observers outside the lock, and re-raises any panic to the
// caller. The ctx parameter is stored on the Transaction struct and
// exposed to fn via Transaction.Ctx().
//
// fn's returned error is captured as the named return value retErr.
// Observers fire, unless a remote apply was refused (Transaction.refused),
// before fn's error is returned.
//
// See docs/superpowers/specs/2026-04-21-transact-panic-safety-design.md
// for the full rationale on the defer/recover structure.
func (d *Doc) transactInternal(ctx context.Context, fn func(*Transaction) error, origin ...any) (retErr error) {
	var orig any
	if len(origin) > 0 {
		orig = origin[0]
	}

	d.mu.Lock()
	_, restoringGuarded := orig.(guardedRestoreOrigin)
	watchGuarded := d.guardedParking || d.guarded != nil || restoringGuarded
	if watchGuarded {
		d.guardedObservers++
	}
	// A parking apply records only what this transaction parks.
	if d.store.parked != nil {
		*d.store.parked = transactionParked{}
	}

	txn := &Transaction{
		doc:         d,
		Origin:      orig,
		Local:       true,
		deleteSet:   newOrderedDeleteSet(),
		beforeState: d.store.StateVector(),
		// Pre-size changed to common-case capacity (#54 A): most transactions
		// touch 1-3 types, and the zero-hint alloc forces immediate rehashing
		// on the very first append. newItems is left nil — pre-sizing it here
		// added 1 alloc per txn even when no ContentString was inserted, which
		// hurt array/map-only workloads more than it helped text workloads
		// (the squashRuns target).
		changed: make(map[*abstractType]changedType, 4),
		ctx:     ctx,
		extras:  d.newTransactionExtras(),
	}

	defer func() {
		r := recover()

		if r != nil {
			func() {
				defer func() { _ = recover() }()
				if txn.afterState == nil {
					txn.afterState = d.store.StateVector()
				}
			}()
		}

		phase2, update, cleanup, built := commitLocked(d, txn, r != nil)
		// A panic in the document's apply check, kept while the apply or its
		// drain was taken back, so that the transaction commits whole before
		// the panic goes on: it is re-raised after the unlock, like a panic in
		// fn (WithApplyCheck).
		if checked := checkPanicOf(txn); checked != nil && r == nil {
			r = checked
		}
		if x := txn.extras; x != nil && x.stepPanic != nil && r == nil {
			r = x.stepPanic
		}
		// The report of a remote apply that committed, after the commit's own
		// work and under the lock the apply held, so the structs it reports are
		// the ones the document is left holding and a panicking callback cannot
		// skip what the commit still owes the document (WithApplyReport).
		//
		// It ran before the commit in the first draft of this change, and a
		// callback that panicked there reached commitLocked as a panicking
		// transaction, which skips the remote formatting cleanup: after a remote
		// deletion under such a callback, a later plain insert came out bold.
		// A panic here is carried like a panic in the event build below - kept
		// and re-raised after the unlock - so the consumer still hears it and
		// the document is left whole either way.
		if reported := reportApplyRecovered(txn); reported != nil && r == nil {
			r = reported
		}
		if built != nil {
			// A panic from the event build or commit note is raised after
			// unlocking, like a panic in fn.
			r = built
		}
		// Under the lock, so that no apply is admitted between a landing's
		// refusal and its note, and past the last point the refusal could be
		// taken back.
		if x := txn.extras; x != nil {
			if noted := d.noteRefusals(x.guardedRefusals); noted != nil && r == nil {
				r = noted
			}
			txn.extras = nil
			if len(x.cut) > 0 {
				txn.extras = &transactionExtras{cut: x.cut}
			}
		}

		// The document's park record drops this transaction's views of the queue.
		if d.store.parked != nil {
			*d.store.parked = transactionParked{}
		}

		// A remote transaction that moved this document's own clock gives it a
		// new client ID, as Yjs cleanupTransactions does, so a local write never
		// continues a clock that another peer set.
		if !txn.Local && txn.afterState != nil && txn.afterState.Clock(d.clientID) != txn.beforeState.Clock(d.clientID) {
			d.setClientID(NewClientID())
		}

		// Mark the transaction committed BEFORE releasing the lock so the
		// txn-scoped accessors fail loudly from observers (which receive the
		// *Transaction after unlock) or from a retained txn, instead of
		// mutating d.share unsynchronized. See Transaction.done.
		txn.done = true
		d.mu.Unlock()
		if watchGuarded {
			defer d.afterGuardedObservers(orig)
		}

		// The owner's callback for a remote apply that committed, before any
		// observer runs and with the lock released (ApplyBudget.Integrated).
		// A panic in it is raised after the observers.
		if r == nil {
			r = runIntegrated(txn)
		}

		if cleanup {
			// Runs even if an observer panics, as Yjs runs the cleanup.
			defer d.afterRemoteObservers(txn)
		}
		if phase2 != nil {
			phase2(update)
		}

		if r != nil {
			panic(r)
		}
	}()

	// An update log opened (or Reset) since the last commit records the
	// state as it stands before fn, under the lock: its base.
	if len(d.updateLogs) > 0 {
		d.recordUpdateLogBases()
	}

	retErr = fn(txn)
	// The scans' marks are the transaction's alone; an observer that keeps the
	// *Transaction must not keep them.
	if txn.boundedApply != nil {
		txn.boundedApply.scanMarks = nil
	}
	finishTransactionLocked(txn)
	return retErr
}

func finishTransactionLocked(txn *Transaction) {
	txn.facts().takeDeletes(txn)
	rearbitrateMoves(txn)
	txn.afterState = txn.doc.store.StateVector()

	squashRuns(txn)
	// #78 H2 — Re-merge transient splits. Must run after squashRuns so any
	// new-item run that squash-collapsed disappears from tryMergeWithLefts's
	// view (its left.Right == item check filters out absorbed items).
	tryMergeWithLefts(txn)
}

// Transact executes fn inside a transaction. All insertions and deletions made
// during fn are batched; observers fire once after fn returns.
//
// The optional origin value tags the transaction: observers receive it
// (OnUpdate's origin parameter, Transaction.Origin) and UndoManager's
// WithTrackedOrigins filters on it — always by Go interface equality (==).
// If you mint per-caller origin tokens as pointers, use a pointer to a
// NON-zero-size type (e.g. type token struct{ _ byte }): pointers to
// zero-size types may all share one address (runtime.zerobase) and compare
// equal, silently merging origins that were meant to be distinct — see
// WithTrackedOrigins' doc for the full trap (#203).
//
// Transact holds the document write lock for the duration of fn. Anything
// that takes that same non-reentrant lock MUST NOT be called from inside fn
// — it deadlocks silently, and Go exposes no goroutine identity with which
// to detect it (issue #138). That includes the Doc-level root accessors
// (GetMap, GetText, GetArray, GetXmlFragment), Doc.Load, observer
// registration (Observe, ObserveDeep, OnUpdate, OnAfterTransaction,
// OnSubdocs), and — notably — nested Transact on the same Doc, which
// remains an undetected deadlock.
//
// Inside fn, resolve root types through the Transaction instead — its
// accessors reuse the lock the transaction already holds — or resolve
// handles before the transaction:
//
//	doc.Transact(func(txn *crdt.Transaction) {
//	    txn.GetMap("m").Set(txn, "k", 1) // in-transaction accessor: works
//	})
//
//	m := doc.GetMap("m") // or: resolve outside...
//	doc.Transact(func(txn *crdt.Transaction) {
//	    m.Set(txn, "k", 1) // ...and use the handle inside
//	})
//
// (Observer callbacks are NOT affected — they fire after the lock is
// released and may call any Doc method; see below.)
//
// Observers are intentionally fired OUTSIDE the document lock. This means:
//   - Observer callbacks may safely call back into any Doc method (Transact,
//     GetArray, ApplyUpdate, etc.) without deadlocking.
//   - The document may be modified by another goroutine between the time fn
//     returns and the time observers fire; observers should treat txn as a
//     snapshot of what changed, not a live view of the current state.
//
// Panic semantics:
//   - If fn panics (or any Phase 1 work panics), d.mu is released via defer.
//   - Observers fire with whatever partial state was committed before the
//     panic: OnUpdate receives a V1 update describing the mutations that
//     completed (and does not fire if fn panicked before mutating);
//     per-type, deep, and OnAfterTransaction observers fire for what was
//     recorded in txn.changed, except that per-type and deep observers skip a
//     type deleted by then.
//   - The original panic is re-raised to the caller after observers fire,
//     unless an observer panics too (see below).
//   - Rollback is NOT supported. The in-memory doc reflects fn's partial
//     work. Callers who need atomicity must implement it above Transact.
//     This matches the behavior of Yjs JS and the Rust yrs implementation;
//     yrs explicitly directs users to UndoManager for transactional undo.
//   - A panicking observer does not stop the others: every per-type, deep,
//     OnUpdate, OnAfterTransaction and OnSubdocs observer still runs, and the
//     panic reaches the caller afterwards. If more than one panics, or fn
//     and an observer both panic, the last panic in firing order reaches
//     the caller, as the last throw does in Yjs.
//   - A type whose observer event cannot be built skips only its own
//     observers. The transaction still commits and every other observer
//     fires, OnUpdate included; then that panic reaches the caller, unless fn
//     or an observer panicked too. Yjs builds a text's delta lazily, inside
//     its observer's slot, so there an earlier observer's panic would not
//     replace it.
//   - If building the observer events panics elsewhere after fn returned,
//     d.mu is released too, no observer fires, and that panic reaches the
//     caller.
func (d *Doc) Transact(fn func(*Transaction), origin ...any) {
	_ = d.transactInternal(context.Background(), func(t *Transaction) error {
		fn(t)
		return nil
	}, origin...)
}

// TransactE is like Transact but allows fn to return an error. The error is
// returned to the caller after all observers have fired. Mutations commit
// regardless of the error (no rollback — matches Yjs JS doc.transact(f) and
// the Rust yrs implementation).
//
//   - If fn returns nil, TransactE returns nil.
//   - If fn returns a non-nil error, that error becomes the return value of
//     TransactE. Mutations that fn completed before returning are committed.
//   - Observers (OnUpdate, OnAfterTransaction, per-type) fire BEFORE TransactE
//     returns the error — matching the Yjs JS "finally-block observer" pattern.
//   - If fn panics, the existing v1.1.1 panic-safety contract applies: partial
//     state commits, observers fire with partial changes, and the panic is
//     re-raised to the caller. TransactE does not swallow panics.
func (d *Doc) TransactE(fn func(*Transaction) error, origin ...any) error {
	return d.transactInternal(context.Background(), fn, origin...)
}

// OnUpdate registers a callback that fires after every committed transaction
// that adds or deletes something, as the Yjs update event does: an apply of
// an update the document already holds, or a transaction that changes
// nothing, does not call it. The callback receives the incremental V1 update
// bytes for that transaction and the origin value passed to Transact.
// Returns an unsubscribe function.
// With GC on, the update is encoded after the transaction's GC, as in Yjs, so
// content the transaction both inserted and deleted is sent as a tombstone.
//
// Callbacks that compare the origin (an echo guard, a per-user filter) do so
// with Go ==, so the caution on Transact's doc applies: pointer origin
// tokens must point at non-zero-size types, or distinct tokens may alias
// (runtime.zerobase, #203).
//
// The unsubscribe function is safe to call concurrently and handles
// out-of-order unsubscription correctly (no index-capture bug).
func (d *Doc) OnUpdate(fn func(update []byte, origin any)) func() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.subIDGen++
	id := d.subIDGen
	d.onUpdate = append(d.onUpdate, updateSub{id: id, fn: fn})
	return func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		for i, s := range d.onUpdate {
			if s.id == id {
				d.onUpdate = slices.Delete(d.onUpdate, i, i+1)
				return
			}
		}
	}
}

// OnAfterTransaction registers a callback that fires after every committed
// transaction, receiving the full Transaction object. This provides richer
// change metadata than OnUpdate (beforeState, afterState, deleteSet, Local
// flag) and is the hook used by UndoManager. It fires after the type and deep
// observers and before OnUpdate, as Yjs emits afterTransaction before update.
// Returns an unsubscribe function.
func (d *Doc) OnAfterTransaction(fn func(*Transaction)) func() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.subIDGen++
	id := d.subIDGen
	d.onAfterTxn = append(d.onAfterTxn, transactionSub{id: id, fn: fn})
	return func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		for i, s := range d.onAfterTxn {
			if s.id == id {
				d.onAfterTxn = slices.Delete(d.onAfterTxn, i, i+1)
				return
			}
		}
	}
}

// OnSubdocs registers a callback fired once after any transaction that adds,
// removes, or loads subdocuments. Returns an unsubscribe function. Mirrors
// OnUpdate (safe concurrent, out-of-order unsubscribe).
func (d *Doc) OnSubdocs(fn func(SubdocsEvent)) func() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.subIDGen++
	id := d.subIDGen
	d.onSubdocs = append(d.onSubdocs, subdocsSub{id: id, fn: fn})
	return func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		for i, s := range d.onSubdocs {
			if s.id == id {
				d.onSubdocs = slices.Delete(d.onSubdocs, i, i+1)
				return
			}
		}
	}
}

// GetSubdocs returns the resident subdocuments, sorted by guid.
func (d *Doc) GetSubdocs() []*Doc {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]*Doc, 0, len(d.subdocs))
	for _, sd := range d.subdocs {
		out = append(out, sd)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].guid < out[j].guid })
	return out
}

// GetSubdocGUIDs returns the guids of the resident subdocuments, sorted.
func (d *Doc) GetSubdocGUIDs() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]string, 0, len(d.subdocs))
	for g := range d.subdocs {
		out = append(out, g)
	}
	sort.Strings(out)
	return out
}

// getXmlFragmentLocked is the lock-free body of GetXmlFragment. Callers must
// hold d.mu — either Doc.GetXmlFragment (takes it) or
// Transaction.GetXmlFragment (Transact holds it).
func (d *Doc) getXmlFragmentLocked(name string) *YXmlFragment {
	if t, ok := d.share[name]; ok {
		if f, ok := t.(*YXmlFragment); ok {
			return f
		}
		if raw, ok := t.(*rawType); ok {
			f := &YXmlFragment{}
			d.upgradeRawType(raw, f, name)
			return f
		}
		panicRootTypeMismatch(name, t, "*crdt.YXmlFragment")
	}
	f := &YXmlFragment{}
	f.doc = d
	f.owner = f
	f.name = name
	d.share[name] = f
	return f
}

// GetXmlFragment returns the named root YXmlFragment, creating it if it does
// not exist. It panics if that name already belongs to a different root type.
// It takes the document lock — inside a Transact callback use
// txn.GetXmlFragment instead (see Transact and GetText for the locking
// contract; issue #138).
func (d *Doc) GetXmlFragment(name string) *YXmlFragment {
	checkUTF8("Doc.GetXmlFragment", "name", name)
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.getXmlFragmentLocked(name)
}

// StateVector returns the current state vector of the document.
func (d *Doc) StateVector() StateVector {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.store.StateVector()
}

// StructCount is how many structs the document holds: the items of every
// client, deleted ones and the placeholders of collected ones included, which
// is the count an owner sizes an apply budget against (WithApplyBudget) and
// the count that decides what a load of the document's whole state costs. It
// takes the document's read lock, and so must not be called inside a Transact
// callback (see Transact and GetText; issue #138).
func (d *Doc) StructCount() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.store.Count()
}

// ClientCount returns how many clients the document holds structs from: every
// client with an item in the document, whether deleted or garbage-collected
// since, so a client counts from the first of its writes that integrates here
// and stays counted. It is the number of clients StateVector returns.
//
// A client that has only deleted is not counted, nor is a client whose every
// struct is parked until a missing dependency arrives (PendingStats reports
// them), and a subdocument's clients are counted by its own Doc.
//
// ClientCount allocates nothing and takes the same time however many clients
// the document holds. It takes the document's read lock, and so must not be
// called inside a Transact callback (see Transact and GetText).
func (d *Doc) ClientCount() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.store.clients)
}

// EncodeStateAsUpdate encodes the full document state as a V1 binary update.
func (d *Doc) EncodeStateAsUpdate() []byte {
	return EncodeStateAsUpdateV1(d, nil)
}

// ApplyUpdate decodes and integrates a V1 binary update into the document.
func (d *Doc) ApplyUpdate(update []byte) error {
	return ApplyUpdateV1(d, update, nil)
}

// TransactContext is like Transact but associates a context with the
// transaction so fn can cooperatively observe cancellation.
//
// If ctx is already cancelled when TransactContext is called, fn is not
// invoked and ctx.Err() is returned immediately.
//
// Inside fn, callers can poll txn.Ctx().Err() or <-txn.Ctx().Done() to
// detect cancellation and return early. Any mutations fn completed
// before returning are committed (no rollback, consistent with the
// Transact panic-safety contract — see Transact's godoc).
//
// If ctx cancels during fn and fn does not poll, fn runs to completion —
// Go has no safe mechanism for interrupting arbitrary fn code. ctx.Err()
// is returned after the transaction commits as a "missed cancellation"
// signal to the caller. It is not an error flag for the mutations; those
// are committed either way.
//
// Neither Yjs JS nor the Rust yrs implementation offers mid-fn
// interruption either; cooperative polling is the ecosystem norm.
func (d *Doc) TransactContext(ctx context.Context, fn func(*Transaction), origin ...any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_ = d.transactInternal(ctx, func(t *Transaction) error {
		fn(t)
		return nil
	}, origin...)
	return ctx.Err()
}

// TransactContextE is like TransactContext but allows fn to return an error.
// It combines context-cancellation awareness with fn-error propagation.
//
//   - If ctx is already cancelled when TransactContextE is called, fn is not
//     invoked and ctx.Err() is returned immediately.
//   - If fn returns nil and ctx is not cancelled after the transaction commits,
//     TransactContextE returns nil.
//   - If fn returns a non-nil error but ctx is still fine, that error is
//     returned.
//   - If ctx cancels during fn (cooperative only — Go cannot safely interrupt
//     arbitrary fn code), ctx.Err() wins over fn's error. This matches the
//     precedent set by TransactContext and Yjs JS's ecosystem norm of
//     cooperative cancellation polling via txn.Ctx().
//   - Mutations commit regardless of fn's error or ctx cancellation (no
//     rollback — matches Yjs JS doc.transact(f) and yrs semantics).
//   - Observers fire BEFORE TransactContextE returns, even when fn errors.
//   - Panics in fn follow the v1.1.1 panic-safety contract (partial commit,
//     observer fire, re-raise).
func (d *Doc) TransactContextE(ctx context.Context, fn func(*Transaction) error, origin ...any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fnErr := d.transactInternal(ctx, fn, origin...)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return fnErr
}

// PendingStats is a snapshot of the doc's pending-queue depth. Returned by
// Doc.PendingStats. Used for observability — operators can monitor queue
// growth to detect adversarial peers or persistent convergence gaps. The
// snapshot is immediately stale; do not use as a synchronization primitive.
type PendingStats struct {
	// Items is the number of decoded items parked in the pending queue
	// (waiting for cross-update Origin/OriginRight dependencies or
	// same-client clock-gap dependencies to arrive).
	Items int

	// Guarded is the number of structs waiting in the guarded queue. They
	// count toward the same item cap as Items, but appear in no state encode.
	Guarded int

	// DeleteRanges is the total number of delete-set ranges in pendingDs
	// across all clients. Each range is one [clock, clock+len) span.
	DeleteRanges int

	// ContentBytes is the bytes the parked structs hold now, as
	// ApplyBudget.Bytes counts a struct's (structBytes): its content - text
	// and binary as they are, a value as the words it takes - and the map
	// key it carries. A struct with neither origin carries its key from its
	// decode on, as long as its sender made it, and one with an origin
	// carries its origin's key once that origin is known. A caller that
	// charges what the queue holds reads it after each apply rather than
	// summing what each apply added, since a drain, a merge or a discard
	// takes content out of the queue too.
	ContentBytes int

	// MissingFor lists the ClientIDs that pending items reference but
	// haven't yet received. Sorted ascending. Read-only.
	MissingFor []ClientID
}

// PendingStats returns a snapshot of the pending-queue state. Cheap; takes
// a read lock and copies a few values. Intended for operational monitoring
// of out-of-order delta convergence; see v1.2.0 release notes for the
// pending-structs machinery this exposes. It counts what the document holds
// parked in memory whether or not its encoded state carries it: under
// SetParkedOutOfState none of it is in the state, so a caller weighing the
// encoded state reads StructCount or ApplyReport.StateBytes, and one weighing
// what the document holds adds this.
func (d *Doc) PendingStats() PendingStats {
	d.mu.RLock()
	defer d.mu.RUnlock()

	stats := PendingStats{}
	stats.Guarded = d.guardedCount()
	if d.store.pending != nil {
		stats.Items = d.store.pending.heldStructs()
		stats.ContentBytes = d.store.pending.bytes
		// missing is a StateVector (map[ClientID]uint64) — extract sorted keys
		missing := make([]ClientID, 0, len(d.store.pending.missing))
		for c := range d.store.pending.missing {
			missing = append(missing, c)
		}
		sort.Slice(missing, func(i, j int) bool { return missing[i] < missing[j] })
		stats.MissingFor = missing
	}
	stats.DeleteRanges = d.store.pendingDsRanges
	return stats
}

// Destroy detaches all observers and clears internal state, releasing
// references held by the document. After Destroy the document must not be used.
func (d *Doc) Destroy() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.onUpdate = nil
	d.onAfterTxn = nil
	d.onGuardedCommit = nil
	d.updateLogs = nil
	d.share = make(map[string]sharedType)
	d.store = newStructStore()
	d.guarded = nil
	d.onGuardedRefused = nil
	d.stagedReplay = nil
	d.guardedRetry = nil
	d.refusalNote = nil
	d.deleteOwners, d.beforeDeletes, d.afterDeletes = nil, nil, nil
	d.linkMu.Lock()
	d.item, d.parent, d.detached = nil, nil, true
	d.linkMu.Unlock()
}
