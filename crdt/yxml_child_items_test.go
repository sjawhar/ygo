package crdt

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// childItemsDoc is a fragment of six paragraphs, "p0" to "p5", the last a blockquote holding
// one paragraph, each paragraph holding one text. It answers the fragment and the items of its
// children in order.
func childItemsDoc(t *testing.T) (*Doc, *YXmlFragment, []ID) {
	t.Helper()
	doc := New(WithClientID(1))
	root := doc.GetXmlFragment("prosemirror")
	doc.Transact(func(txn *Transaction) {
		for i := range 5 {
			p := NewYXmlElement("paragraph")
			root.InsertElement(txn, i, p)
			text := NewYXmlText()
			p.Insert(txn, 0, text)
			text.Insert(txn, 0, "p"+string(rune('0'+i)), nil)
		}
		quote := NewYXmlElement("blockquote")
		root.InsertElement(txn, 5, quote)
		inner := NewYXmlElement("paragraph")
		quote.Insert(txn, 0, inner)
		text := NewYXmlText()
		inner.Insert(txn, 0, text)
		text.Insert(txn, 0, "quoted", nil)
	})
	var items []ID
	root.EachChildItem(func(id ID, deleted bool) bool {
		require.False(t, deleted)
		items = append(items, id)
		return true
	})
	require.Len(t, items, 6)
	return doc, root, items
}

// changedSince is the IDs doc inserted and deleted since the state vector and delete set taken
// before: the update since the vector names the inserts, and the delete set outside the earlier
// one names the deletes.
func changedSince(t *testing.T, doc *Doc, sv StateVector, ds *IDSet) *IDSet {
	t.Helper()
	ids, err := ContentIDsFromUpdateV1(EncodeStateAsUpdateV1(doc, sv))
	require.NoError(t, err)
	return MergeIDSets(ids.Inserts, ExcludeIDSet(DeleteSetFromDoc(doc), ds))
}

// The IDs changed since a state vector and a delete set name the children they change: an
// insert into a kept block, a delete inside one, a whole block deleted, a nested block deleted
// inside a kept one, an attribute set, and a block inserted. A text the deleted nested block
// held is collected with it and cannot be followed; the nested block's own item names its
// child. Unchanged children are named by nothing.
func TestUnit_YXmlFragment_ChildrenHoldingNamesTheChangedChildren(t *testing.T) {
	t.Parallel()
	doc, root, items := childItemsDoc(t)
	sv, ds := doc.StateVector(), DeleteSetFromDoc(doc)
	var inserted *YXmlElement
	doc.Transact(func(txn *Transaction) {
		children := root.Children()
		children[1].(*YXmlElement).Children()[0].(*YXmlText).Insert(txn, 2, " more", nil)
		children[0].(*YXmlElement).SetAttribute(txn, "blockId", "b0")
		children[4].(*YXmlElement).Children()[0].(*YXmlText).Delete(txn, 0, 1)
		children[5].(*YXmlElement).Delete(txn, 0, 1)
		root.Delete(txn, 3, 1)
		inserted = NewYXmlElement("paragraph")
		root.InsertElement(txn, 5, inserted)
	})

	children, untraced := root.ChildrenHolding(changedSince(t, doc, sv, ds))
	var all []ID
	root.EachChildItem(func(id ID, _ bool) bool {
		all = append(all, id)
		return true
	})
	require.Len(t, all, 7, "the six children and the inserted one, the deleted one included")
	insertedID := all[slices.IndexFunc(all, func(id ID) bool { return !slices.Contains(items, id) })]
	want := []ID{items[0], items[1], items[3], items[4], items[5], insertedID}
	assert.ElementsMatch(t, want, children, "the changed children, each once")
	assert.NotContains(t, children, items[2], "the untouched paragraph is named by nothing")
	assert.False(t, untraced.IsEmpty(), "the text collected with the deleted nested paragraph cannot be followed")

	deleted := map[ID]bool{}
	root.EachChildItem(func(id ID, d bool) bool {
		deleted[id] = d
		return true
	})
	assert.True(t, deleted[items[3]], "the deleted block keeps its item in the list, marked deleted")
	assert.False(t, deleted[insertedID])
}

// A doc that holds no item at an ID, and an item of another root, are untraced; an empty set
// names nothing.
func TestUnit_YXmlFragment_ChildrenHoldingLeavesForeignIDsUntraced(t *testing.T) {
	t.Parallel()
	doc, root, _ := childItemsDoc(t)
	other := doc.GetXmlFragment("other")
	doc.Transact(func(txn *Transaction) { other.InsertElement(txn, 0, NewYXmlElement("paragraph")) })
	var otherID ID
	other.EachChildItem(func(id ID, _ bool) bool {
		otherID = id
		return false
	})

	ids := NewIDSet()
	ids.Add(otherID.Client, otherID.Clock, 1)
	ids.Add(7, 0, 3)
	children, untraced := root.ChildrenHolding(ids)
	assert.Empty(t, children)
	assert.True(t, untraced.HasID(otherID))
	assert.True(t, untraced.Has(7, 2))

	children, untraced = root.ChildrenHolding(NewIDSet())
	assert.Empty(t, children)
	assert.True(t, untraced.IsEmpty())
}

func TestUnit_YXmlFragment_ChildrenHoldingLeavesOwnAttributeUntraced(t *testing.T) {
	t.Parallel()
	doc := New(WithClientID(1))
	root := doc.GetXmlFragment("root")
	parent := NewYXmlElement("parent")
	doc.Transact(func(txn *Transaction) { root.InsertElement(txn, 0, parent) })
	sv := doc.StateVector()
	doc.Transact(func(txn *Transaction) { parent.SetAttribute(txn, "name", "value") })
	changes, err := ContentIDsFromUpdateV1(EncodeStateAsUpdateV1(doc, sv))
	require.NoError(t, err)
	require.False(t, changes.Inserts.IsEmpty())
	children, untraced := parent.ChildrenHolding(changes.Inserts)
	assert.Empty(t, children, "an element's attribute is not one of its children")
	assert.True(t, ExcludeIDSet(changes.Inserts, untraced).IsEmpty(), "the attribute's ID is untraced")
}

func TestUnit_YXmlFragment_ChildrenHoldingMergedDeletedChildren(t *testing.T) {
	t.Parallel()
	doc := New(WithClientID(1))
	root := doc.GetXmlFragment("root")
	doc.Transact(func(txn *Transaction) {
		for i := range 4 {
			root.InsertElement(txn, i, NewYXmlElement("paragraph"))
		}
	})
	readItems := func(f *YXmlFragment) ([]ID, []bool) {
		var ids []ID
		var deleted []bool
		f.EachChildItem(func(id ID, gone bool) bool {
			ids, deleted = append(ids, id), append(deleted, gone)
			return true
		})
		return ids, deleted
	}
	before, _ := readItems(root)
	require.Len(t, before, 4)

	doc.Transact(func(txn *Transaction) { root.Delete(txn, 1, 1) })
	sv, ds := doc.StateVector(), DeleteSetFromDoc(doc)
	doc.Transact(func(txn *Transaction) { root.Delete(txn, 1, 1) })
	RunGC(doc)
	tombstone := doc.store.Find(before[1])
	require.NotNil(t, tombstone)
	require.Same(t, tombstone, doc.store.Find(before[2]), "adjacent deletions merged into one item")
	require.IsType(t, &ContentDeleted{}, tombstone.Content)

	changed := changedSince(t, doc, sv, ds)
	loaded := New(WithClientID(2))
	require.NoError(t, ApplyUpdateV1(loaded, EncodeStateAsUpdateV1(doc, nil), nil))
	for _, f := range []*YXmlFragment{root, loaded.GetXmlFragment("root")} {
		ids, deleted := readItems(f)
		assert.Equal(t, before, ids, "each original child retains its ID and position")
		assert.Equal(t, []bool{false, true, true, false}, deleted)
		children, untraced := f.ChildrenHolding(changed)
		assert.Equal(t, []ID{before[2]}, children, "only the second ID of the merged tombstone changed")
		assert.True(t, untraced.IsEmpty())
		both := NewIDSet()
		both.Add(before[1].Client, before[1].Clock, 2)
		children, untraced = f.ChildrenHolding(both)
		assert.Equal(t, before[1:3], children)
		assert.True(t, untraced.IsEmpty())
	}
}
