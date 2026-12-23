package crdt

// EachChildItem calls fn for each item of f's child list, in order, deleted children included:
// the item's ID and whether it is deleted. Together with a state vector and a delete set taken
// earlier, it tells which children were live then (an ID below the vector's clock and outside
// that delete set) and which are live now, without reading any child's content. It stops when fn
// returns false.
//
// Like EachChild, it does not take the document lock. Call it inside a transaction
// or otherwise prevent concurrent document writes. The callback must not modify
// the child list. A detached fragment has no items, so fn is not called.
func (f *YXmlFragment) EachChildItem(fn func(id ID, deleted bool) bool) {
	for item := f.start; item != nil; item = item.Right {
		if item.ParentSub != nil {
			continue
		}
		for i := range childItemSpan(item) {
			id := ID{Client: item.ID.Client, Clock: item.ID.Clock + i}
			if !fn(id, item.Deleted) {
				return
			}
		}
	}
}

// A merged ContentDeleted item represents one deleted child per clock.
// A live child, or a deleted child whose type is still held, occupies one clock.
func childItemSpan(item *Item) uint64 {
	if deleted, ok := item.Content.(*ContentDeleted); ok {
		return deleted.Len()
	}
	return 1
}

// ChildrenHolding names, for every item ids covers, the item of f's child whose subtree holds it:
// that child itself, or an item nested in it at any depth, a keyed attribute included, deleted or
// not. Each child is named once, in the order its first held ID is met, so the IDs of an update or
// of a delete set name the children they change. untraced holds the IDs it could not follow to a
// child of f: IDs the document holds no item for, items collected with a deleted parent (a GC
// struct keeps no parent to follow), and items outside f's child subtrees, including
// an element's own attributes when called on its embedded fragment.
//
// It looks up each stored item once per range, then expands merged tombstones
// only for the child IDs the range covers. Like EachChild, it does not take the
// document lock. Call it inside a transaction or otherwise prevent concurrent
// document writes.
func (f *YXmlFragment) ChildrenHolding(ids *IDSet) (children []ID, untraced *IDSet) {
	untraced = NewIDSet()
	if ids == nil || ids.IsEmpty() {
		return nil, untraced
	}
	named := map[ID]struct{}{}
	for _, client := range ids.Clients() {
		for _, r := range ids.Ranges(client) {
			end := r.Clock + r.Len
			for clock := r.Clock; clock < end; {
				var item *Item
				if f.doc != nil {
					item = f.doc.store.Find(ID{Client: client, Clock: clock})
				}
				if item == nil {
					untraced.Add(client, clock, end-clock)
					break
				}
				next := min(item.ID.Clock+item.Content.Len(), end)
				if child := f.childHolding(item); child != nil {
					id, count := child.ID, uint64(1)
					if child == item && childItemSpan(child) > 1 {
						id.Clock, count = clock, next-clock
					}
					for i := range count {
						current := ID{Client: id.Client, Clock: id.Clock + i}
						if _, seen := named[current]; !seen {
							named[current] = struct{}{}
							children = append(children, current)
						}
					}
				} else {
					untraced.Add(client, clock, next-clock)
				}
				clock = next
			}
		}
	}
	return children, untraced
}

// childHolding walks up to f and returns the direct child that holds item.
func (f *YXmlFragment) childHolding(item *Item) *Item {
	for item != nil {
		parent := item.Parent
		if parent == nil {
			return nil
		}
		if parent == &f.abstractType {
			if item.ParentSub != nil {
				return nil
			}
			return item
		}
		item = parent.item
	}
	return nil
}
