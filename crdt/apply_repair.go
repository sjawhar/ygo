package crdt

import "errors"

var ErrApplyRepair = errors.New("crdt: the document's apply repair failed")

func WithApplyRepair(fn func(txn *Transaction, view *ApplyView) error) DocOption {
	return func(*Doc) {}
}

func (d *Doc) SetApplyRepair(fn func(txn *Transaction, view *ApplyView) error) {}

func WithDeleteFilter(fn func(origin any, view *ApplyView, deletes *IDSet) *IDSet) DocOption {
	return func(*Doc) {}
}

func (d *Doc) SetDeleteFilter(fn func(origin any, view *ApplyView, deletes *IDSet) *IDSet) {}

func (v *ApplyView) DeleteSet() *IDSet { return nil }

func (v *ApplyView) ItemID(t SharedType) (ID, bool) { return ID{}, false }

func (v *ApplyView) TypeByID(id ID) (SharedType, bool) { return nil, false }

func (v *ApplyView) SubtreeIDs(t SharedType) *IDSet { return nil }
