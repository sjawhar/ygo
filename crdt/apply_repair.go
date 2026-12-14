package crdt

import (
	"errors"
	"fmt"
	"maps"
)

// ErrApplyRepair is why a remote apply failed when the document's apply
// repair (WithApplyRepair) returned an error, which the apply wraps beside
// it, or wrote a subdocument or a move. An apply that keeps a journal is
// refused whole, as a refusal of the apply check is, and returns it inside a
// RefusedUpdateError. An unbounded apply's update stands and has committed
// without the repair's writes, and the apply returns it as it is, so a
// caller that reads every error as an update that did not apply reads this
// one wrongly. It does not wrap ErrInvalidUpdate: the update was not what
// failed.
var ErrApplyRepair = errors.New("crdt: the document's apply repair failed")

// errRepairWriteRefused is the apply's error for a repair that wrote a
// subdocument or a move, which no rollback short of the whole transaction
// takes back.
var errRepairWriteRefused = fmt.Errorf("%w: a repair writes no subdocument and no move", ErrApplyRepair)

// repairWriteRefused is the panic Item.integrate raises for a subdocument or
// a move the running repair writes, before either attaches or moves
// anything (runApplyRepair).
type repairWriteRefused struct{}

// errApplyCallbackPanicked is the apply's error, inside the library, for an
// apply repair or a delete filter that panicked: it fails the apply as an
// error does, and the panic itself reaches the caller once the transaction
// has committed (checkPanicOf).
var errApplyCallbackPanicked = errors.New("crdt: the document's apply repair or delete filter panicked")

// WithApplyRepair sets a repair that writes in each remote apply's own
// transaction. When a remote apply stood and changed a shared type, the
// document calls fn once the apply has integrated its update, applied its
// delete set, passed the apply check (WithApplyCheck) and drained the pending
// queue - in the drain a guarded landing runs after it, before that drain's
// check, as below - under the write lock and inside the apply's transaction,
// with that transaction and a view of what the apply left.
// ApplyView.ChangedTypes names the types the transaction changed, so fn need
// look only there, and txn.Origin is the apply's origin.
//
// fn may write through txn with the ordinary type methods, such as an
// insert of an element at the start of an element ChangedTypes names, and
// must not call a method that takes the document's lock. It may not write a
// subdocument or a move: such a write fails the apply with ErrApplyRepair.
// The library refuses it with a panic that it recovers once fn returns, so
// fn must not recover a panic it did not raise: one that swallows that
// refusal and returns nil commits the write half made. fn's writes commit
// with the apply: they are in the commit's update, which the OnUpdate
// observers, every open UpdateLog, ApplyOutcome.Integrated and
// OnGuardedCommit are handed, and the commit note reads them. After an
// apply's own drain, the apply's budget and report (WithApplyBudget,
// WithApplyReport) count them as the apply's. In the drain a guarded landing
// runs after it they count as what that drain lands: in the report's
// Structs, Split and StateBytes and in the budget's Split, and in neither
// Integrated nor Bytes nor the budget of either. They are written under the
// document's client ID, so the remote transaction moves the document's own
// clock, and the document takes a new client ID once it commits, as after
// any remote transaction that does: each commit a repair writes in adds a
// client to the document's state vector.
//
// fn runs after the V1 applies, ApplyUpdateV1 and its variants
// (ApplyUpdateV1With, ApplyUpdateV1Held, ApplyUpdateV1Landed,
// ApplyUpdateV1Outcome), a guarded landing and a Doc.Speculate prior, and
// not after ApplyUpdateV2. It does not run for a local transaction, nor for
// an apply that changed no shared type (one of what the document holds, or
// one that only parked) or that returned an error. An unbounded apply whose
// drain of the pending queue failed, or that failed partway, returns that
// error with what it integrated standing, and fn does not run for it. What
// fn writes does not run it again. A guarded landing whose commit also
// drains the ordinary pending queue is two applies (SetJudgedOrigins), and
// fn runs after each that stands, so it should leave alone what it has
// repaired. In the second, the drain, fn runs inside the drain and before
// the apply check would judge it. The check judges that drain only on a
// document with an apply check, and only when the queue held parked structs
// or parked deletes as the drain began; then it sees fn's writes with what
// the drain landed (ApplyView.Drained).
//
// An error from fn fails the apply, wrapped with ErrApplyRepair. An apply
// that keeps a journal - every remote apply of a bounded document whose
// origin SetJudgedOrigins does not leave out, and every guarded landing - is
// refused whole, fn's writes and what its drain landed included, as a
// refusal of the apply check is. On the drain a guarded landing runs after
// it, the error is taken back as a drain the apply check refuses is, while
// the landing stands and no caller receives the error; on a document that
// discards refused drains (SetDiscardRefusedDrain) the parked content the
// landing released is discarded with it. An unbounded apply cannot take its
// update back, so its update stands and commits as it would without a
// repair, only fn's writes are taken back, and the apply still returns the
// error. A panic in fn is taken back as an error is, and reaches the caller
// once the transaction has committed, as a panic in the apply check does.
//
// While a repair is set, a journaled apply keeps its record of what its
// drain changed until the apply ends, so that a repair's error can still
// take the drain back with the rest of the apply. Each unbounded apply that
// changes a shared type, before fn runs, begins a journal of fn's writes:
// it copies the document's state vector, the transaction's delete set and
// its record of changed types, the names of the document's root types, the
// pending moves and the record of which parked deletes moved, and the
// transaction's records of moves, of move targets to arbitrate again and of
// subdocuments.
func WithApplyRepair(fn func(txn *Transaction, view *ApplyView) error) DocOption {
	return func(d *Doc) { d.applyRepair = fn }
}

// SetApplyRepair sets the repair of WithApplyRepair on a document already
// made, or with nil removes it. It takes the document lock, so it waits for
// an apply in flight, and the next apply reads the repair it sets.
func (d *Doc) SetApplyRepair(fn func(txn *Transaction, view *ApplyView) error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.applyRepair = fn
}

// runApplyRepair calls the document's apply repair at the end of txn's
// remote apply, which stood, while the apply's journal can still take back
// what the error this returns refuses: after the drain and before
// endRemoteApply (applyV1Txn), or inside the drain of the drain apply a
// guarded landing runs after it (drainAfterApply). An apply with no journal
// gets one for the repair's writes alone, which an error takes back, with
// the store's waiting moves and the transaction's records of moves, of move
// targets to arbitrate again and of subdocuments, as a whole rollback gives
// them back (applyJournal.rollBack), while the update stands. It reports
// the repair's writes on ApplyUpdateV1Outcome's ApplyOutcome.Rewritten, and
// on a guarded landing's GuardedLanding.Rewritten.
func runApplyRepair(txn *Transaction) (err error) {
	d := txn.doc
	repair := d.applyRepair
	if repair == nil || len(txn.changed) == 0 {
		return nil
	}
	own, deleted := d.store.NextClock(d.clientID), deletedSpan(txn.deleteSet)
	state := txn.boundedApply
	var undo *applyJournal
	var moved drainMoved
	var subdocs drainSubdocs
	var rearbitrate map[*abstractType]map[*Item]struct{}
	if txn.applyJournal() == nil {
		undo = newApplyJournal(txn, d.store.StateVector())
		txn.beginBoundedApply().journal = undo
		moved, subdocs, rearbitrate = movedAt(txn), subdocsAt(txn), rearbitrateAt(txn)
	}
	view := newApplyView(d, txn, false)
	func() {
		defer view.state.expire()
		defer func() {
			d.repairing = false
			r := recover()
			switch {
			case r == nil:
			case r == repairWriteRefused{}:
				err = errRepairWriteRefused
			case isApplyRefusal(r):
				err = recoveredApplyErr(r)
			default:
				txn.boundedApply.checkPanic = r
				err = errApplyCallbackPanicked
			}
		}()
		d.repairing = true
		if fnErr := repair(txn, view); fnErr != nil {
			err = fmt.Errorf("%w: %w", ErrApplyRepair, fnErr)
		}
	}()
	if undo != nil {
		if err != nil {
			undo.rollBackTo(txn, &undo.start)
			undo.pendingMoves.restore(d.store)
			moved.restore(txn)
			subdocs.restore(txn)
			txn.rearbitrate = rearbitrate
		}
		if state == nil && txn.boundedApply.checkPanic == nil {
			txn.boundedApply = nil
		} else {
			txn.boundedApply.journal = nil
		}
	}
	if err == nil && (d.store.NextClock(d.clientID) != own || deletedSpan(txn.deleteSet) != deleted) {
		if txn.outcome != nil {
			txn.outcome.Rewritten = true
		}
		if landing, ok := txn.Origin.(*GuardedLanding); ok {
			landing.Rewritten = true
		}
	}
	return err
}

// rearbitrateAt is a copy of the move targets txn is to arbitrate again at
// its commit (Transaction.rearbitrate), nil when there are none.
func rearbitrateAt(txn *Transaction) map[*abstractType]map[*Item]struct{} {
	if len(txn.rearbitrate) == 0 {
		return nil
	}
	at := make(map[*abstractType]map[*Item]struct{}, len(txn.rearbitrate))
	for parent, targets := range txn.rearbitrate {
		at[parent] = maps.Clone(targets)
	}
	return at
}

// isApplyRefusal is whether r is a panic an apply's own accounting raises to
// refuse it (recoveredApplyErr), which a repair's write can raise as any
// struct the apply integrates can, rather than a panic of the repair itself.
func isApplyRefusal(r any) bool {
	switch r.(type) {
	case integrateScanBudgetExceeded, applyBudgetExceeded, rootNotAllowed:
		return true
	}
	return false
}
