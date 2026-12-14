package crdt

import (
	"errors"
	"fmt"
)

// ErrApplyRepair is why a remote apply failed when the document's apply
// repair (WithApplyRepair) returned an error, which the apply wraps beside
// it. An apply that keeps a journal is refused whole, as a refusal of the
// apply check is, and returns it inside a RefusedUpdateError. An unbounded
// apply's update stands and has committed without the repair's writes, and
// the apply returns it as it is. It does not wrap ErrInvalidUpdate: the
// update was not what failed.
var ErrApplyRepair = errors.New("crdt: the document's apply repair failed")

// errApplyCallbackPanicked is the apply's error, inside the library, for an
// apply repair or a delete filter that panicked: it fails the apply as an
// error does, and the panic itself reaches the caller once the transaction
// has committed (checkPanicOf).
var errApplyCallbackPanicked = errors.New("crdt: the document's apply repair or delete filter panicked")

// WithApplyRepair sets a repair that writes in each remote apply's own
// transaction. When a remote apply stood and changed a shared type, the
// document calls fn once the apply has integrated its update, applied its
// delete set, passed the apply check (WithApplyCheck) and drained the pending
// queue, under the write lock and inside the apply's transaction, with that
// transaction and a view of what the apply left. ApplyView.ChangedTypes
// names the types the transaction changed, so fn need look only there, and
// txn.Origin is the apply's origin.
//
// fn may write through txn with the ordinary type methods, such as an
// insert of an element at the start of an element ChangedTypes names, and
// must not call a method that takes the document's lock. Its writes commit
// with the apply: they are in the commit's update, which the OnUpdate
// observers, every open UpdateLog, ApplyOutcome.Integrated and
// OnGuardedCommit are handed, the commit note reads them, and the apply's
// budget and report count them as the apply's. They are written under the
// document's client ID, so the remote transaction moves the document's own
// clock, and the document takes a new client ID once it commits, as after
// any remote transaction that does.
//
// fn runs after ApplyUpdateV1 and its variants (ApplyUpdateV1With,
// ApplyUpdateV1Held, ApplyUpdateV1Landed, ApplyUpdateV1Outcome), a guarded
// landing and a Doc.Speculate prior. It does not run for a local
// transaction, nor for an apply that changed no shared type (one of what the
// document holds, or one that only parked) or that failed, and what it
// writes does not run it again. A guarded landing whose commit also drains
// the ordinary pending queue is two applies (SetJudgedOrigins), and fn runs
// after each that stands, so it should leave alone what it has repaired.
//
// An error from fn fails the apply, wrapped with ErrApplyRepair. An apply
// that keeps a journal - every remote apply of a bounded document whose
// origin SetJudgedOrigins does not leave out, and every guarded landing - is
// refused whole, fn's writes and what its drain landed included, as a
// refusal of the apply check is. An unbounded apply cannot take its update
// back, so its update stands and commits as it would without a repair, and
// only fn's writes are taken back. A panic in fn is taken back as an error
// is, and reaches the caller once the transaction has committed, as a panic
// in the apply check does.
//
// While a repair is set, a journaled apply keeps its record of the parked
// structs its drain changed until the apply ends, so that a repair's error
// can still take the drain back with the rest of the apply.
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
// remote apply, which stood: after its drain and before endRemoteApply ends
// its journal, which then takes back the whole apply for the error this
// returns. An apply with no journal gets one for the repair's writes alone,
// which an error takes back while the update stands. It reports the repair's
// writes on ApplyUpdateV1Outcome's ApplyOutcome.Rewritten.
func runApplyRepair(txn *Transaction) (err error) {
	d := txn.doc
	repair := d.applyRepair
	if repair == nil || len(txn.changed) == 0 {
		return nil
	}
	own, deleted := d.store.NextClock(d.clientID), deletedSpan(txn.deleteSet)
	state := txn.boundedApply
	var undo *applyJournal
	if txn.applyJournal() == nil {
		undo = newApplyJournal(txn, d.store.StateVector())
		txn.beginBoundedApply().journal = undo
	}
	view := newApplyView(d, txn, false)
	func() {
		defer view.state.expire()
		defer func() {
			r := recover()
			switch {
			case r == nil:
			case isApplyRefusal(r):
				err = recoveredApplyErr(r)
			default:
				txn.boundedApply.checkPanic = r
				err = errApplyCallbackPanicked
			}
		}()
		if fnErr := repair(txn, view); fnErr != nil {
			err = fmt.Errorf("%w: %w", ErrApplyRepair, fnErr)
		}
	}()
	if undo != nil {
		if err != nil {
			undo.rollBackTo(txn, &undo.start)
		}
		if state == nil && txn.boundedApply.checkPanic == nil {
			txn.boundedApply = nil
		} else {
			txn.boundedApply.journal = nil
		}
	}
	if err == nil && txn.outcome != nil && (d.store.NextClock(d.clientID) != own || deletedSpan(txn.deleteSet) != deleted) {
		txn.outcome.Rewritten = true
	}
	return err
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
