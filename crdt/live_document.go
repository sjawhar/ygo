package crdt

// View calls fn with a read-only view while holding the document's read lock.
// Like a Transaction, use the view only on the goroutine running fn. A read
// after fn returns panics, including on another goroutine. A read already
// running on another goroutine when fn returns is not protected.
//
// Do not call methods that take the document's lock from fn, even for
// reading: a waiting writer blocks a second read lock.
func (d *Doc) View(fn func(*ApplyView)) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	view := newApplyView(d, nil, false)
	defer view.state.expire()
	fn(view)
}

// WithCommitNote sets a callback for each transaction that commits a change,
// including a remote apply that only parks structs or deletes. A drain of
// parked structs is part of the apply that drains them. Format cleanup is a
// separate transaction. An owner's step (Doc.SetDeleteOwners) counts as a
// change, also where its clocks were deleted before. So does the commit that only
// tells that the document has come to hold an owed part (Doc.SetStagedReplay).
// Refusals and other transactions that change nothing do not call fn.
//
// The callback runs under the write lock after the changes are integrated,
// before any observer runs. Use view for document reads. Treat txn as read-only
// and do not call methods that take the document's lock. The view expires
// when fn returns. Every open UpdateLog receives the same return value. A
// panic in fn does not undo the commit and is raised after the lock is released.
func WithCommitNote(fn func(txn *Transaction, view *ApplyView) any) DocOption {
	return func(d *Doc) { d.commitNote = fn }
}

// SetCommitNote sets WithCommitNote on an existing document. Nil removes it.
// It takes the document's write lock.
func (d *Doc) SetCommitNote(fn func(txn *Transaction, view *ApplyView) any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.commitNote = fn
}

func (d *Doc) noteCommit(txn *Transaction) (note, panicked any) {
	view := newApplyView(d, txn, false)
	view.state.noting = true
	defer view.state.expire()
	txn.done = true
	defer func() {
		panicked = recover()
	}()
	return d.commitNote(txn, view), nil
}
