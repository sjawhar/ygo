package crdt

import (
	"cmp"
	"iter"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"
)

// InsertedItem describes one item a judged apply integrated. ID is its Yjs
// client and starting clock: of an item the document already held the start
// of, the first clock it lacked. Key is the attribute or map-entry key. It is
// empty for a sequence child, and also for an entry under the empty string.
// Content is what a reader of a keyed entry gets, its last plain value or its
// shared type, and the content wrapper for every other item (*ContentType,
// *ContentString, *ContentFormat, *ContentEmbed, *ContentDoc, and the other
// content kinds). Type is the public shared type held by a ContentType item,
// nil otherwise.
//
// Values is every value of a keyed ContentAny or ContentJSON entry, in order,
// and nil for any other item. A sender can give one entry several values. The
// document keeps them all, and Content is only the last.
//
// Content and Values are what arrived, also where the same apply has since
// split or deleted the item. They share the document's memory: treat all
// fields as read-only, and use them only within the view's callback, under its
// document lock.
type InsertedItem struct {
	ID      ID
	Key     string
	Content any
	Type    SharedType
	Values  []any
}

// Inserted returns the items this judged apply integrated directly under
// parent, in integration order. Empty newly inserted types are included; old
// items and items that only parked are not. It costs what InsertedUnder costs,
// and makes its slice anew for each call. It returns nil outside an apply check.
// The returned items and their content are read-only.
func (v *ApplyView) Inserted(parent SharedType) []InsertedItem {
	return slices.Collect(v.InsertedUnder(parent))
}

// InsertedUnder is what Inserted returns, one item at a time. An update can put
// very many items under one parent. The first walk of a check costs the number of
// items the apply integrated, and each later one, for any parent, the number under
// its parent. The sequence can be walked again. It yields nothing outside an apply
// check. A walk that starts after the view's callback has returned panics. One that
// started before must also end before, which nothing checks (iter.Pull).
func (v *ApplyView) InsertedUnder(parent SharedType) iter.Seq[InsertedItem] {
	return func(yield func(InsertedItem) bool) {
		v.reads(parent.baseType())
		if j := v.judging(); j != nil {
			j.inserted.under(parent.baseType())(yield)
		}
	}
}

// EachInserted calls visit for each item this judged apply integrated, under
// every parent and in integration order, until visit returns false. It shows
// what Inserted cannot be asked for: a root that no handle was opened for,
// which ChangedTypes leaves out, is visited as any other parent is.
//
// Items the document already held and items that only parked are not visited.
// Nor is a GC struct, which has no parent and no content.
//
// The check of a drain (Drained) is shown the update's items first, which the
// check of that update was shown before it, and then the drain's. A drain that
// a guarded landing runs is an apply of its own, so its check is shown the
// drain's items alone.
//
// It costs the number of items integrated, not the size of the document. It
// visits nothing outside an apply check, and panics once the view's callback
// has returned.
func (v *ApplyView) EachInserted(visit func(InsertedItem) bool) {
	v.liveDoc()
	j := v.judging()
	if j == nil {
		return
	}
	for at := range j.inserted.entries {
		if !visit(j.inserted.item(at)) {
			return
		}
	}
}

// DeletedItem describes one item, or the deleted part of one, that a judged
// apply deleted. It covers the Len clocks from ID on: a string has one for
// each UTF-16 unit. Key, Content, Type and Values are as InsertedItem has
// them, and hold what the item held before it was deleted. Parent is the type
// it was deleted from, nil for a root that no handle was opened for.
//
// Inserted is whether the same apply also integrated the item. The document
// did not hold its content before the apply, and EachInserted visits it too,
// as part of an item that may start at an earlier clock.
//
// Content and Values share the document's memory: treat all fields as
// read-only, and use them only within the view's callback, under its document
// lock.
type DeletedItem struct {
	ID       ID
	Len      uint64
	Parent   SharedType
	Key      string
	Content  any
	Type     SharedType
	Values   []any
	Inserted bool
}

// EachDeleted calls visit for each item this judged apply deleted, in no
// promised order, until visit returns false. Each clock is visited once, and
// only by the apply that deleted it: an update that deletes it again shows
// nothing of it. One deleted run can be visited as several items.
//
// An item deleted with the type that held it is visited as an item of its own,
// and so is a keyed entry that another entry replaced. Content that arrived
// deleted was never live in the document and is not visited, and nor is a
// deletion that only parked (EachPendingDelete).
//
// The deletions of an update whose structs are guarded (SetGuardedParking)
// apply when it arrives, so the check of that apply is shown them, and the
// check of the landing is not.
//
// The check of a drain (Drained) is shown the update's deletions again beside
// the drain's. A drain that a guarded landing runs is an apply of its own, so
// its check is shown the drain's deletions alone.
//
// A character that this transaction split in two, and both halves of which the
// apply deleted, is visited whole, though the document then held U+FFFD for
// each.
//
// It costs what the apply deleted and a search of each deleted client's items,
// not the size of the document. It visits nothing outside an apply check, and
// panics once the view's callback has returned.
func (v *ApplyView) EachDeleted(visit func(DeletedItem) bool) {
	v.liveDoc()
	if j := v.judging(); j != nil {
		txn := v.state.txn.Load()
		visitDeleted(txn, txn.deleteSet.since(j.start.deleted), j.start.sv, visit)
	}
}

// visitDeleted calls visit for each item of deleted, what txn deleted since some
// point, until visit returns false. An item at or past held is one inserted
// since. It must run before the commit merges or collects anything.
func visitDeleted(txn *Transaction, deleted DeleteSet, held StateVector, visit func(DeletedItem) bool) {
	var bisected bisectedText
	if txn.extras != nil {
		bisected = txn.extras.bisected
	}
	// The transaction's delete set gains each clock once, as its item is
	// deleted. Items are deleted whole and merge only in the commit, so each
	// range starts at an item and ends with one.
	for _, client := range deleted.orderedClients() {
		items, start := txn.doc.store.clients[client], held.Clock(client)
		ranges := deleted.clients[client]
		if len(bisected.chars) > 0 {
			// The halves of a character can be deleted in either order, and
			// only a compacted range is sure to hold both.
			since := DeleteSet{clients: map[ClientID][]DeleteRange{client: slices.Clone(ranges)}}
			since.sortAndCompact(client)
			ranges = since.clients[client]
		}
		for _, r := range ranges {
			end := r.Clock + r.Len
			at := sort.Search(len(items), func(i int) bool { return items[i].ID.Clock >= r.Clock })
			for ; at < len(items) && items[at].ID.Clock < end; at++ {
				item := items[at]
				if _, arrivedDeleted := item.Content.(*ContentDeleted); arrivedDeleted {
					continue
				}
				shown := deletedItem(item, item.ID.Clock >= start)
				at += bisected.rejoin(&shown, items[at+1:], end)
				if !visit(shown) {
					return
				}
			}
		}
	}
}

// EachPendingDelete calls visit for each range of clocks that a deletion the
// document has parked still waits to delete, whichever update carried it, in
// no promised order, until visit returns false. The ranges the judged update
// itself parked are among them.
//
// A drain applies what it can of them after the check of the update, so that
// check may be shown a range whose items the update brought. The check of a
// guarded landing is shown the deletions of what it lands, which the drain
// that follows the landing applies.
//
// It costs the number of parked ranges. It visits nothing outside an apply
// check, and panics once the view's callback has returned.
func (v *ApplyView) EachPendingDelete(visit func(id ID, length uint64) bool) {
	doc := v.liveDoc()
	if v.judging() == nil {
		return
	}
	for client, ranges := range doc.store.pendingDs.clients {
		for _, r := range ranges {
			if !visit(ID{Client: client, Clock: r.Clock}, r.Len) {
				return
			}
		}
	}
}

// judging is the journal of the apply v's check judges, or nil for a view
// that is not an apply check's.
func (v *ApplyView) judging() *applyJournal {
	txn := v.state.txn.Load()
	if !v.state.checking || txn == nil {
		return nil
	}
	return txn.applyJournal()
}

// Deleted reports whether t's containing item is deleted as the apply left
// it. A root type has no containing item and is never deleted.
func (v *ApplyView) Deleted(t SharedType) bool {
	at := t.baseType()
	v.reads(at)
	return at.item != nil && at.item.Deleted
}

// contentHeader is content with a header of its own, since splits and merges
// change an item's content header but not the values it holds.
func contentHeader(content Content) Content {
	if header := copySplitContent(content); header != nil {
		return header
	}
	return content
}

// bisectedText is the supplementary characters a transaction's splits cut in
// two, by the ID of the half on the right. The store holds U+FFFD for each half
// (splitUTF16), from which the character cannot be read back.
type bisectedText struct {
	chars map[ID]string
	order []ID
}

// splice is item.Content.Splice(offset) for a split of item. Where the split
// cuts a character in two it notes item's parent for ChangedTypes. It keeps the
// character where the transaction can still need it: an apply that can be taken
// back, a commit whose note reads its deletions, or a step of deletions that an
// owner's callback reads.
func (txn *Transaction) splice(item *Item, offset uint64) Content {
	left, isText := item.Content.(*ContentString)
	if !isText {
		return item.Content.Splice(offset)
	}
	whole := left.Str
	right := left.Splice(offset)
	if len(left.Str)+len(right.(*ContentString).Str) == len(whole) {
		return right
	}
	if item.Parent != nil {
		x := txn.beginExtras()
		x.cut = append(x.cut, item.Parent)
	}
	if txn.facts() == nil && txn.applyJournal() == nil && txn.doc.deleteOwners == nil {
		return right
	}
	b := &txn.beginExtras().bisected
	if b.chars == nil {
		b.chars = make(map[ID]string)
	}
	id := ID{Client: item.ID.Client, Clock: item.ID.Clock + offset}
	at := len(left.Str) - len(replacementChar)
	// A substring would keep all of whole, once for each character of it.
	b.chars[id] = strings.Clone(whole[at : at+utf8.UTFMax])
	b.order = append(b.order, id)
	txn.doc.tally().wroteAnew(len(whole))
	return right
}

// rejoin adds to shown each item after it, up to clock end, that begins with
// the second half of the character shown ends with, and gives the character
// back. It returns how many items it added.
func (b *bisectedText) rejoin(shown *DeletedItem, after []*Item, end uint64) int {
	var whole strings.Builder
	var last string
	added := 0
	for ; added < len(after) && after[added].ID.Clock < end; added++ {
		char, bisected := b.chars[after[added].ID]
		if !bisected {
			break
		}
		if added == 0 {
			last = shown.Content.(*ContentString).Str
		}
		whole.WriteString(last[:len(last)-len(replacementChar)])
		whole.WriteString(char)
		right := after[added].Content.(*ContentString)
		last = right.Str[len(replacementChar):]
		shown.Len += right.Len()
	}
	if added > 0 {
		whole.WriteString(last)
		shown.Content = NewContentString(whole.String())
	}
	return added
}

// takeBack undoes, in store, the splits past the first kept that cut a
// character of text the store still holds, and records their parents as
// touched. A rollback runs it once nothing is left between the halves. The
// commit's merge pass would join them as U+FFFD twice. tally is the apply's.
func (b *bisectedText) takeBack(store *StructStore, tally *applyTally, kept int, touched map[*abstractType]struct{}) {
	since := b.order[kept:]
	slices.SortFunc(since, func(a, b ID) int {
		return cmp.Or(cmp.Compare(a.Client, b.Client), cmp.Compare(a.Clock, b.Clock))
	})
	for at := 0; at < len(since); {
		client := since[at].Client
		items := store.clients[client]
		n, read := 0, 0 // items[:n] stays, and items[read:] is still to be read
		for at < len(since) && since[at].Client == client {
			id := since[at]
			first := read + sort.Search(len(items)-read, func(i int) bool { return items[read+i].ID.Clock >= id.Clock })
			if first == len(items) || items[first].ID != id {
				at++ // the rollback dropped the text itself
				continue
			}
			if read == 0 {
				n = first
			} else {
				n += copy(items[n:], items[read:first])
			}
			left := items[n-1]
			next := left.Right
			last := left.Content.(*ContentString).Str
			var whole strings.Builder
			parts := structLen(left, 0, false)
			read = first
			for ; at < len(since) && read < len(items) && items[read].ID == since[at]; at, read = at+1, read+1 {
				half := items[read]
				parts += structLen(half, 0, false)
				whole.WriteString(last[:len(last)-len(replacementChar)])
				whole.WriteString(b.chars[since[at]])
				last = half.Content.(*ContentString).Str[len(replacementChar):]
				if half.ParentSub != nil && half.Parent != nil && half.Parent.itemMap[*half.ParentSub] == half {
					half.Parent.itemMap[*half.ParentSub] = left
				}
				next = half.Right
				half.Left, half.Right = nil, nil
			}
			whole.WriteString(last)
			left.Content = NewContentString(whole.String())
			tally.rejoined(left, parts, read-first)
			left.Right = next
			if next != nil {
				next.Left = left
			}
			if left.Parent != nil {
				touched[left.Parent] = struct{}{}
			}
		}
		if read > 0 {
			n += copy(items[n:], items[read:])
			clear(items[n:])
			store.clients[client] = shrunkStructs(items[:n])
		}
	}
	for _, id := range since {
		delete(b.chars, id)
	}
	b.order = b.order[:kept]
}

func deletedItem(item *Item, inserted bool) DeletedItem {
	deleted := DeletedItem{ID: item.ID, Len: item.Content.Len(), Key: parentSubKey(item.ParentSub), Inserted: inserted}
	if _, unopened := item.Parent.owner.(*rawType); !unopened {
		deleted.Parent = item.Parent.owner
	}
	deleted.Content, deleted.Type, deleted.Values = readContent(item.Content, item.ParentSub != nil)
	return deleted
}

// readContent is the Content, Type and Values that InsertedItem has for an item
// that holds held, a keyed entry or not.
func readContent(held Content, keyed bool) (content any, nested SharedType, values []any) {
	if ct, ok := held.(*ContentType); ok && ct.Type != nil {
		nested = ct.Type.owner
	}
	if !keyed {
		return held, nested, nil
	}
	if nested != nil {
		return nested, nested, nil
	}
	if value, plain := lastPlainVal(held); plain {
		values, _ = plainVals(held)
		return value, nil, values
	}
	return held, nil, nil
}

// since is what ds has gained since it was before.
func (ds DeleteSet) since(before DeleteSet) DeleteSet {
	gained := DeleteSet{clients: make(map[ClientID][]DeleteRange, len(ds.clients)), order: ds.order}
	for client, ranges := range ds.clients {
		gained.clients[client] = rangesSince(ranges, before.clients[client])
	}
	return gained
}

// rangesSince is the part of now, one client's ranges in a delete set, that
// before, the same set's ranges at an earlier point, lacks. A set only gains
// ranges, at its end, or clocks at the end of its last range (DeleteSet.add).
func rangesSince(now, before []DeleteRange) []DeleteRange {
	if len(before) == 0 {
		return now
	}
	last := len(before) - 1
	grown := DeleteRange{Clock: before[last].Clock + before[last].Len, Len: now[last].Len - before[last].Len}
	return append([]DeleteRange{grown}, now[len(before):]...)
}
